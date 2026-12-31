use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

use git_rs_core::objects::Result;
use git_rs_core::{
    CapacityBudget, Control, Object, ReadLimits, SnapshotIdentity, SnapshotSession,
    VerifiedObjectProvider,
};
use gix_hash::{ObjectId, oid};
use gix_object::{Header, Kind};

struct Source {
    identity: SnapshotIdentity,
    objects: BTreeMap<ObjectId, (Kind, Vec<u8>)>,
}
impl VerifiedObjectProvider for Source {
    fn identity(&self) -> &SnapshotIdentity {
        &self.identity
    }
    fn header(&self, id: &oid, _: &Control) -> Result<Option<Header>> {
        Ok(self.objects.get(id).map(|(kind, bytes)| Header {
            kind: *kind,
            size: bytes.len() as u64,
        }))
    }
    fn object(
        &self,
        id: &oid,
        control: &Control,
        budget: &CapacityBudget,
        _: ReadLimits,
    ) -> Result<Option<Object>> {
        control.check()?;
        let Some((kind, bytes)) = self.objects.get(id) else {
            return Ok(None);
        };
        let mut data = budget.buffer(bytes.len())?;
        data.resize(bytes.len(), 0)?;
        data.as_mut_slice().copy_from_slice(bytes);
        Ok(Some(Object { kind: *kind, data }))
    }
}
fn source() -> Source {
    Source {
        identity: SnapshotIdentity {
            source: b"synthetic".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        },
        objects: BTreeMap::new(),
    }
}
fn commit(source: &mut Source, parents: &[ObjectId], timestamp: u64, message: &str) -> ObjectId {
    let mut data = "tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n".to_owned();
    for parent in parents {
        data.push_str(&format!("parent {parent}\n"));
    }
    data.push_str(&format!("author A <a@example.invalid> {timestamp} +0000\ncommitter A <a@example.invalid> {timestamp} +0000\n\n{message}\n"));
    let id = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Commit, data.as_bytes()).unwrap();
    source.objects.insert(id, (Kind::Commit, data.into_bytes()));
    id
}
fn open(source: Source, limits: ReadLimits) -> SnapshotSession<Source> {
    let identity = source.identity.clone();
    SnapshotSession::open(
        source,
        &identity,
        Control::new(Instant::now() + Duration::from_secs(10)),
        CapacityBudget::new(64 * 1024),
        limits,
    )
    .unwrap()
}

#[test]
fn all_merge_parents_are_walked_despite_nonmonotonic_timestamps() {
    let mut source = source();
    let root = commit(&mut source, &[], 900, "root");
    let first = commit(&mut source, &[root], 1, "first");
    let second = commit(&mut source, &[root], 1000, "second");
    let side = commit(&mut source, &[], 2, "side");
    let merge = commit(&mut source, &[first, second, side], 3, "octopus");
    let session = open(source, ReadLimits::default());
    assert!(session.is_ancestor(&second, &merge).unwrap());
    assert!(session.is_ancestor(&root, &merge).unwrap());
    assert!(!session.is_ancestor(&side, &first).unwrap());
    let reachable = session
        .reachable_from_refs([(b"refs/heads/\xff".as_slice(), merge)])
        .unwrap();
    assert_eq!(
        reachable.iter().collect::<BTreeSet<_>>(),
        BTreeSet::from([root, first, second, side, merge])
    );
    assert_eq!(
        reachable.iter().collect::<Vec<_>>(),
        vec![merge, side, second, root, first],
        "fixed parent order gives deterministic exhaustive traversal, not timestamp order"
    );
}

#[test]
fn missing_equal_ids_and_missing_merge_parents_are_errors_not_positive_hits() {
    let missing = ObjectId::null(gix_hash::Kind::Sha1);
    let mut source = source();
    let parent = commit(&mut source, &[], 1, "parent");
    let merge = commit(&mut source, &[parent, missing], 2, "broken merge");
    let session = open(source, ReadLimits::default());
    assert!(session.is_ancestor(&missing, &missing).is_err());
    assert!(
        session.is_ancestor(&parent, &merge).is_err(),
        "early positive must not hide corrupt parents"
    );
}

#[test]
fn pending_duplicates_are_edges_not_additional_graph_objects() -> Result<()> {
    let mut objects = source();
    let a = commit(&mut objects, &[], 1, "a");
    let b = commit(&mut objects, &[], 2, "b");
    let tip = commit(&mut objects, &[a, b], 3, "merge");
    let session = open(
        objects,
        ReadLimits {
            max_graph_objects: 3,
            max_graph_edges: 2,
            ..ReadLimits::default()
        },
    );
    let reachable = session.reachable_from_refs([
        (b"refs/heads/a".as_slice(), tip),
        (b"refs/heads/b".as_slice(), tip),
        (b"refs/heads/c".as_slice(), tip),
    ])?;
    assert_eq!(reachable.iter().collect::<Vec<_>>(), [tip, b, a]);

    for edge_limit in [8, 9] {
        let mut objects = source();
        let a = commit(&mut objects, &[], 1, "a");
        let b = commit(&mut objects, &[], 2, "b");
        let c = commit(&mut objects, &[], 3, "c");
        let m1 = commit(&mut objects, &[a, b, c], 4, "m1");
        let m2 = commit(&mut objects, &[a, b, m1], 5, "m2");
        let m3 = commit(&mut objects, &[a, b, m2], 6, "m3");
        let identity = objects.identity.clone();
        let budget = CapacityBudget::new(4 * 1024 * 1024);
        let session = SnapshotSession::open(
            objects,
            &identity,
            Control::new(Instant::now() + Duration::from_secs(10)),
            budget.clone(),
            ReadLimits {
                max_graph_objects: 6,
                max_graph_edges: edge_limit,
                ..ReadLimits::default()
            },
        )?;
        // The single-tip preflight has seven pending entries for six commits.
        let history = session.history(m3, 6);
        if edge_limit == 9 {
            let history = history?;
            assert_eq!(history.len(), 6);
            assert_eq!(history.iter().next(), Some(m3));
        } else {
            let error = history.err().expect("all nine edges must be counted");
            assert!(error.to_string().contains("edge limit exceeded"));
        }
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn graph_fanout_limits_fail_without_returning_partial_reachability() {
    let mut source = source();
    let root = commit(&mut source, &[], 1, "root");
    let child = commit(&mut source, &[root], 1, "child");
    let limits = ReadLimits {
        max_graph_objects: 1,
        ..ReadLimits::default()
    };
    let session = open(source, limits);
    assert!(
        session
            .reachable_from_refs([(b"refs/heads/main".as_slice(), child)])
            .is_err()
    );
}

#[test]
fn annotated_tags_are_peeled_and_direct_blob_refs_do_not_become_commits() {
    let mut source = source();
    let root = commit(&mut source, &[], 1, "root");
    let tag = format!(
        "object {root}\ntype commit\ntag release\ntagger A <a@example.invalid> 1 +0000\n\nrelease\n"
    );
    let tag_id = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, tag.as_bytes()).unwrap();
    source.objects.insert(tag_id, (Kind::Tag, tag.into_bytes()));
    let blob_id = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Blob, b"data").unwrap();
    source
        .objects
        .insert(blob_id, (Kind::Blob, b"data".to_vec()));
    let session = open(
        source,
        ReadLimits {
            max_delta_depth: 1,
            ..ReadLimits::default()
        },
    );
    let reachable = session
        .reachable_from_refs([
            (b"refs/tags/release".as_slice(), tag_id),
            (b"refs/tags/bytes".as_slice(), blob_id),
        ])
        .unwrap();
    assert_eq!(reachable.iter().collect::<Vec<_>>(), vec![root]);
}

#[test]
fn tag_peeling_obeys_graph_limits_without_charging_the_terminal_object() {
    for (graph_limit, tag_count, pack_depth) in
        [(1, 1, 1), (1, 2, 1), (2, 2, 1), (2, 3, 1), (100, 64, 64)]
    {
        let mut source = source();
        let root = commit(&mut source, &[], 1, "root");
        let mut tip = root;
        let mut target_kind = Kind::Commit;
        for n in 0..tag_count {
            let data = format!(
                "object {tip}\ntype {target_kind}\ntag release-{n}\ntagger A <a@example.invalid> 1 +0000\n\nrelease\n"
            );
            let id =
                gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, data.as_bytes()).unwrap();
            source.objects.insert(id, (Kind::Tag, data.into_bytes()));
            tip = id;
            target_kind = Kind::Tag;
        }
        let session = open(
            source,
            ReadLimits {
                max_graph_objects: graph_limit,
                max_delta_depth: pack_depth,
                ..ReadLimits::default()
            },
        );
        let result = session.reachable_from_refs([(b"refs/tags/release".as_slice(), tip)]);
        if tag_count <= graph_limit {
            let reachable = result.unwrap_or_else(|error| panic!("{tag_count} physical tags within graph limit {graph_limit}, pack depth {pack_depth}: {error}"));
            assert_eq!(
                reachable.iter().collect::<Vec<_>>(),
                vec![root],
                "only commits are returned, not tag objects"
            );
        } else {
            let error = result
                .err()
                .expect("an over-limit tag chain must not return partial reachability");
            assert!(
                error.to_string().contains("graph object limit"),
                "tag chain must fail its graph bound, not a pack delta bound: {error}"
            );
        }
    }
}

#[test]
fn growing_the_tip_list_can_evict_a_checked_tag_chain() -> Result<()> {
    let mut objects = source();
    let root = commit(&mut objects, &[], 1, "root");
    let mut target = root;
    let mut kind = Kind::Commit;
    for depth in 0..256 {
        let data = format!("object {target}\ntype {kind}\ntag v{depth}\n\nrelease\n");
        target = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, data.as_bytes())?;
        objects
            .objects
            .insert(target, (Kind::Tag, data.into_bytes()));
        kind = Kind::Tag;
    }
    let session = open(
        objects,
        ReadLimits {
            max_graph_objects: 2048,
            ..ReadLimits::default()
        },
    );
    // The final 1,024 -> 2,048 tip relocation alone needs 60 of 64 KiB.
    let aliases: Vec<_> = (0..1024).map(|n| format!("refs/heads/b{n}")).collect();
    let refs = std::iter::once((b"refs/tags/release".as_slice(), target))
        .chain(aliases.iter().map(|name| (name.as_bytes(), root)));
    assert_eq!(
        session
            .reachable_from_refs(refs)?
            .iter()
            .collect::<Vec<_>>(),
        [root]
    );
    Ok(())
}

#[test]
fn disjoint_full_length_tag_chains_fit_the_per_chain_budget() -> Result<()> {
    let mut objects = source();
    let root = commit(&mut objects, &[], 1, "root");
    let mut refs = Vec::new();
    for branch in 0..64 {
        let mut target = root;
        let mut kind = Kind::Commit;
        for depth in 0..64 {
            let data = format!("object {target}\ntype {kind}\ntag v{branch}-{depth}\n\nrelease\n");
            target = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, data.as_bytes())?;
            objects
                .objects
                .insert(target, (Kind::Tag, data.into_bytes()));
            kind = Kind::Tag;
        }
        refs.push((format!("refs/tags/v{branch}"), target));
    }
    // open() admits 64 KiB, enough for a chain but not a batch-wide index
    // of all 4,096 intermediate tags.
    let session = open(
        objects,
        ReadLimits {
            max_graph_objects: 64,
            ..ReadLimits::default()
        },
    );
    let reachable =
        session.reachable_from_refs(refs.iter().map(|(name, id)| (name.as_bytes(), *id)))?;
    assert_eq!(reachable.iter().collect::<Vec<_>>(), [root]);
    Ok(())
}

#[test]
fn reused_tag_suffix_still_counts_toward_each_chain_and_checks_its_incoming_type() -> Result<()> {
    let mut objects = source();
    let root = commit(&mut objects, &[], 1, "root");
    let mut tag = |target: ObjectId, kind: Kind, name: &str| {
        let data = format!("object {target}\ntype {kind}\ntag {name}\n\n{name}\n");
        let id =
            gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, data.as_bytes()).unwrap();
        objects.objects.insert(id, (Kind::Tag, data.into_bytes()));
        id
    };
    let inner = tag(root, Kind::Commit, "inner");
    let middle = tag(inner, Kind::Tag, "middle");
    let outer = tag(middle, Kind::Tag, "outer");
    let wrong = tag(inner, Kind::Commit, "wrong");
    let other = tag(root, Kind::Commit, "other");
    let other_outer = tag(other, Kind::Tag, "other-outer");
    let session = open(
        objects,
        ReadLimits {
            max_graph_objects: 2,
            ..ReadLimits::default()
        },
    );
    let walk =
        |a, b| session.reachable_from_refs([(b"refs/tags/a".as_slice(), a), (b"refs/tags/b", b)]);
    assert_eq!(
        walk(middle, other_outer)?.iter().collect::<Vec<_>>(),
        [root]
    );
    assert!(walk(middle, outer).is_err());
    let error = walk(inner, wrong).err().unwrap();
    assert!(error.to_string().contains("tag target type mismatch"));
    Ok(())
}

#[test]
fn malformed_parent_is_not_silently_ignored_by_graph_walk() {
    let mut source = source();
    let data = b"tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\nparent broken\nauthor A <a@example.invalid> 1 +0000\ncommitter A <a@example.invalid> 1 +0000\n\ninvalid\n";
    let id = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Commit, data).unwrap();
    source.objects.insert(id, (Kind::Commit, data.to_vec()));
    let session = open(source, ReadLimits::default());
    assert!(
        session
            .reachable_from_refs([(b"refs/heads/main".as_slice(), id)])
            .is_err()
    );
}

#[test]
fn reachability_result_keeps_its_backing_capacity_admitted() {
    let mut source = source();
    let root = commit(&mut source, &[], 1, "root");
    let identity = source.identity.clone();
    let budget = CapacityBudget::new(64 * 1024);
    let session = SnapshotSession::open(
        source,
        &identity,
        Control::new(Instant::now() + Duration::from_secs(10)),
        budget.clone(),
        ReadLimits::default(),
    )
    .unwrap();
    let reachable = session
        .reachable_from_refs([(b"refs/heads/main".as_slice(), root)])
        .unwrap();
    assert_eq!(reachable.len(), 1);
    assert_eq!(reachable.iter().collect::<Vec<_>>(), vec![root]);
    drop(session);
    assert!(
        budget.used() >= 20,
        "a tiny logical result must retain its real backing-capacity charge"
    );
    drop(reachable);
    assert_eq!(budget.used(), 0);
}

#[test]
fn woof_terminal_refs_above_the_object_read_limit_do_not_hide_reachable_commits() {
    let mut source = source();
    let root = commit(&mut source, &[], 1, "root");
    let bytes = vec![b'x'; 1024];
    let blob = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Blob, &bytes).unwrap();
    source.objects.insert(blob, (Kind::Blob, bytes));
    let mut bytes = Vec::new();
    for n in 0..40 {
        bytes.extend_from_slice(format!("100644 file{n:04}\0").as_bytes());
        bytes.extend_from_slice(blob.as_bytes());
    }
    let tree = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tree, &bytes).unwrap();
    source.objects.insert(tree, (Kind::Tree, bytes));
    let mut refs = vec![(b"refs/heads/main".as_slice(), root)];
    for (kind, terminal) in [(Kind::Blob, blob), (Kind::Tree, tree)] {
        let bytes = format!("object {terminal}\ntype {kind}\ntag terminal\n\nTerminal\n");
        let tag =
            gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, bytes.as_bytes()).unwrap();
        source.objects.insert(tag, (Kind::Tag, bytes.into_bytes()));
        refs.push((b"refs/tags/direct", terminal));
        refs.push((b"refs/tags/annotated", tag));
    }
    let wrong_tag = format!("object {blob}\ntype commit\ntag wrong\n\nWrong kind\n");
    let wrong_tag_id =
        gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, wrong_tag.as_bytes()).unwrap();
    source
        .objects
        .insert(wrong_tag_id, (Kind::Tag, wrong_tag.into_bytes()));
    let identity = source.identity.clone();
    let budget = CapacityBudget::new(64 * 1024);
    let control = Control::new(Instant::now() + Duration::from_secs(10));
    let session = SnapshotSession::open(
        source,
        &identity,
        control.clone(),
        budget.clone(),
        ReadLimits {
            max_object_bytes: 512,
            ..ReadLimits::default()
        },
    )
    .unwrap();
    // Actual bytes and matching physical headers, with the same object-size
    // denial as the production reader, scaled down instead of allocating 129 MiB.
    for terminal in [blob, tree] {
        assert!(session.header(&terminal).unwrap().unwrap().size > 512);
        assert!(session.object(&terminal).is_err());
    }
    let reachable = session
        .reachable_from_refs(refs)
        .expect("terminal bodies must not gate commit reachability");
    assert_eq!(reachable.iter().collect::<Vec<_>>(), vec![root]);
    drop(reachable);
    assert_eq!(budget.used(), 0);
    let missing = ObjectId::null(gix_hash::Kind::Sha1);
    assert!(
        session
            .reachable_from_refs([(b"refs/tags/missing".as_slice(), missing)])
            .is_err()
    );
    let error = session
        .reachable_from_refs([
            (b"refs/heads/main".as_slice(), root),
            (b"refs/tags/wrong".as_slice(), wrong_tag_id),
        ])
        .err()
        .expect("a valid commit ref must not hide a tag target kind mismatch");
    assert!(error.to_string().contains("tag target type mismatch"));
    control.cancel();
    let error = session
        .reachable_from_refs([(b"refs/tags/bytes".as_slice(), blob)])
        .err()
        .unwrap();
    assert_eq!(
        error.downcast_ref::<git_rs_core::StopReason>(),
        Some(&git_rs_core::StopReason::Cancelled)
    );
    assert_eq!(budget.used(), 0);
}

#[test]
fn large_metadata_tag_messages_peel_with_bounded_headers_and_physical_kind_checks() {
    for header_bytes in [57_345, 65_535, 65_536, 65_537] {
        let mut source = source();
        let root = commit(&mut source, &[], 1, &"message".repeat(10_000));
        let mut bytes = format!("object {root}\ntype commit\ntag ").into_bytes();
        bytes.resize(header_bytes - 2, b't');
        bytes.extend_from_slice(b"\n\n");
        bytes.extend_from_slice(&vec![b'm'; 70_000]);
        bytes.extend_from_slice(b"\n-----BEGIN PGP SIGNATURE-----\nopaque\n");
        let tag = gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, &bytes).unwrap();
        source.objects.insert(tag, (Kind::Tag, bytes));
        let broken = format!(
            "object {root}\ntype tree\ntag wrong\n\n{}",
            "message".repeat(10_000)
        );
        let wrong =
            gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, broken.as_bytes()).unwrap();
        source
            .objects
            .insert(wrong, (Kind::Tag, broken.into_bytes()));
        let malformed = format!(
            "object {root}\ntype commit\ntag malformed\n continuation\n\n{}",
            "message".repeat(10_000)
        );
        let malformed_id =
            gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Tag, malformed.as_bytes())
                .unwrap();
        source
            .objects
            .insert(malformed_id, (Kind::Tag, malformed.into_bytes()));
        let identity = source.identity.clone();
        let budget = CapacityBudget::new(4 * 1024 * 1024);
        let ctl = Control::new(Instant::now() + Duration::from_secs(10));
        let session = SnapshotSession::open(
            source,
            &identity,
            ctl.clone(),
            budget.clone(),
            ReadLimits {
                max_metadata_bytes: 64 * 1024,
                ..ReadLimits::default()
            },
        )
        .unwrap();
        let result = session.reachable_from_refs([(b"refs/tags/large".as_slice(), tag)]);
        if header_bytes <= 65_536 {
            let visible =
                result.expect("large tag and commit messages must not consume header allowance");
            assert_eq!(visible.iter().collect::<Vec<_>>(), vec![root]);
        } else {
            assert!(result.is_err(), "the complete tag header must fit 64 KiB");
        }
        assert_eq!(budget.used(), 0);
        let error = session
            .reachable_from_refs([(b"refs/tags/wrong".as_slice(), wrong)])
            .err()
            .unwrap();
        assert!(error.to_string().contains("tag target type mismatch"));
        assert!(
            session
                .reachable_from_refs([(b"refs/tags/malformed".as_slice(), malformed_id)])
                .is_err()
        );
        ctl.cancel();
        let error = session
            .reachable_from_refs([(b"refs/tags/large".as_slice(), tag)])
            .err()
            .unwrap();
        assert_eq!(
            error.downcast_ref::<git_rs_core::StopReason>(),
            Some(&git_rs_core::StopReason::Cancelled)
        );
        assert_eq!(budget.used(), 0);
    }
}
