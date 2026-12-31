use std::{
    collections::BTreeMap,
    io::{self, Cursor, Write},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use gix_hash::{ObjectId, oid};
use gix_object::{Header, Kind};

use git_rs_core::{
    CapacityBudget, Control, Object, ReadLimits, SnapshotIdentity, SnapshotSession,
    VerifiedObjectProvider,
    objects::Result,
    upload::{UploadSession, Version},
};

// The same bounded, in-memory VerifiedObjectProvider pattern as the graph
// and history integration fixtures. All objects are real hashed Git objects;
// neither fixture creation nor the upload server invokes native Git.
struct Source {
    identity: SnapshotIdentity,
    objects: BTreeMap<ObjectId, (Kind, Vec<u8>)>,
    headers: Arc<AtomicUsize>,
    reads: Arc<AtomicUsize>,
    dropped: Arc<AtomicBool>,
}

fn source() -> Source {
    Source {
        identity: SnapshotIdentity {
            source: b"upload-depth-round".to_vec(),
            generation: b"one".to_vec(),
            object_hash: gix_hash::Kind::Sha1,
        },
        objects: BTreeMap::new(),
        headers: Arc::default(),
        reads: Arc::default(),
        dropped: Arc::default(),
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::Release);
    }
}

impl VerifiedObjectProvider for Source {
    fn identity(&self) -> &SnapshotIdentity {
        &self.identity
    }

    fn header(&self, id: &oid, control: &Control) -> Result<Option<Header>> {
        control.check()?;
        self.headers.fetch_add(1, Ordering::Relaxed);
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
        self.reads.fetch_add(1, Ordering::Relaxed);
        let mut data = budget.buffer(bytes.len())?;
        data.resize(bytes.len(), 0)?;
        data.as_mut_slice().copy_from_slice(bytes);
        Ok(Some(Object { kind: *kind, data }))
    }
}

fn object(source: &mut Source, kind: Kind, bytes: Vec<u8>) -> ObjectId {
    let id = gix_object::compute_hash(gix_hash::Kind::Sha1, kind, &bytes).unwrap();
    source.objects.insert(id, (kind, bytes));
    id
}

struct Fixture {
    upload: UploadSession<'static, Source>,
    root: ObjectId,
    middle: ObjectId,
    tip: ObjectId,
    budget: CapacityBudget,
    dropped: Arc<AtomicBool>,
}

impl Fixture {
    fn new(version: Version) -> Self {
        Self::graph(version, false)
    }

    fn graph(version: Version, merge: bool) -> Self {
        let mut source = source();
        let identity = source.identity.clone();
        let dropped = source.dropped.clone();
        let tree = object(&mut source, Kind::Tree, Vec::new());
        let side = object(&mut source, Kind::Commit, format!(
            "tree {tree}\nauthor A <a@example.invalid> 1 +0000\ncommitter A <a@example.invalid> 1 +0000\n\nside\n"
        ).into_bytes());
        let mut parent = None;
        let mut commits = Vec::new();
        for time in 2_147_483_646i64..=2_147_483_648 {
            let mut bytes = format!("tree {tree}\n");
            if let Some(parent) = parent {
                bytes.push_str(&format!("parent {parent}\n"));
            }
            if merge && commits.len() == 2 {
                bytes.push_str(&format!("parent {side}\n"));
            }
            bytes.push_str(&format!(
                "author A <a@example.invalid> {time} +0000\ncommitter A <a@example.invalid> {time} +0000\n\nsynthetic {time}\n"
            ));
            let id = object(&mut source, Kind::Commit, bytes.into_bytes());
            parent = Some(id);
            commits.push(id);
        }
        let budget = CapacityBudget::new(4 * 1024 * 1024);
        let snapshot = SnapshotSession::open(
            source,
            &identity,
            Control::new(Instant::now() + Duration::from_secs(10)),
            budget.clone(),
            ReadLimits::default(),
        )
        .unwrap();
        let mut refs = vec![(b"refs/heads/main".as_slice(), commits[2])];
        if merge {
            refs.push((b"refs/heads/side", side));
        }
        let upload = UploadSession::new(snapshot, refs, b"refs/heads/main", version).unwrap();
        Self {
            upload,
            root: commits[0],
            middle: commits[1],
            tip: commits[2],
            budget,
            dropped,
        }
    }

    fn request(&self, capabilities: &str, arguments: &[String]) -> Vec<u8> {
        let mut bytes = packet(&format!("want {} {capabilities}\n", self.tip));
        for argument in arguments {
            bytes.extend(packet(argument));
        }
        bytes.extend_from_slice(b"0000");
        bytes
    }

    fn assert_released(self) {
        assert!(!self.dropped.load(Ordering::Acquire));
        drop(self.upload);
        assert!(self.dropped.load(Ordering::Acquire));
        assert_eq!(self.budget.used(), 0, "no session or round capacity leaked");
    }
}

fn packet(line: &str) -> Vec<u8> {
    format!("{:04x}{line}", line.len() + 4).into_bytes()
}

fn snapshot(objects: Source) -> Result<SnapshotSession<Source>> {
    let identity = objects.identity.clone();
    SnapshotSession::open(
        objects,
        &identity,
        Control::new(Instant::now() + Duration::from_secs(10)),
        CapacityBudget::new(4 << 20),
        ReadLimits::default(),
    )
}

fn history(objects: &mut Source, count: usize) -> Vec<ObjectId> {
    history_at(objects, 1..=count)
}

fn history_at(objects: &mut Source, times: impl IntoIterator<Item = usize>) -> Vec<ObjectId> {
    let tree = object(objects, Kind::Tree, Vec::new());
    let mut ids = Vec::new();
    for time in times {
        let mut bytes = format!("tree {tree}\n");
        if let Some(parent) = ids.last() {
            bytes.push_str(&format!("parent {parent}\n"));
        }
        bytes.push_str(&format!(
            "author A <a@example.invalid> {time} +0000\ncommitter A <a@example.invalid> {time} +0000\n\ncommit {time}\n"
        ));
        ids.push(object(objects, Kind::Commit, bytes.into_bytes()));
    }
    ids
}

fn tag(objects: &mut Source, target: ObjectId, kind: Kind) -> ObjectId {
    object(
        objects,
        Kind::Tag,
        format!("object {target}\ntype {kind}\ntag release\n\nrelease\n").into_bytes(),
    )
}

#[test]
fn deepen_not_walks_overlapping_histories_once_without_merging_ambiguous_names() -> Result<()> {
    let mut objects = source();
    let commits = history(&mut objects, 33);
    let release = tag(&mut objects, commits[31], Kind::Commit);
    let blob = object(&mut objects, Kind::Blob, b"contents".to_vec());
    let reads = objects.reads.clone();
    let headers = objects.headers.clone();
    let mut upload = UploadSession::new(
        snapshot(objects)?,
        [
            (b"refs/heads/alias".as_slice(), commits[31]),
            (b"refs/heads/base", commits[31]),
            (b"refs/heads/main", commits[32]),
            (b"refs/heads/older", commits[20]),
            (b"refs/tags/base", commits[31]),
            (b"refs/tags/blob", blob),
            (b"refs/tags/release", release),
        ],
        b"refs/heads/base",
        Version::V1,
    )?;
    let request = |names: &[&str]| {
        let mut wire = packet(&format!("want {} shallow\n", commits[32]));
        for name in names {
            wire.extend(packet(&format!("deepen-not {name}\n")));
        }
        wire.extend(b"0000");
        Cursor::new(wire)
    };
    for name in ["base", "unknown", "blob"] {
        let mut output = Vec::new();
        assert!(
            upload
                .run(&mut request(&[name]), &mut output, true)
                .is_err()
        );
        assert!(output.is_empty());
    }
    reads.store(0, Ordering::Relaxed);
    headers.store(0, Ordering::Relaxed);
    let names = ["alias", "HEAD", "refs/heads/base", "release", "older"].repeat(32);
    let mut output = Vec::new();
    upload.run(&mut request(&names), &mut output, true)?;
    assert_eq!(
        output,
        [
            packet(&format!("shallow {}\n", commits[32])),
            b"0000".to_vec()
        ]
        .concat()
    );
    // Two distinct exclusions share 21 ancestors. Only the tip needs both
    // inclusion and boundary checks outside their union.
    assert_eq!(headers.load(Ordering::Relaxed), 2);
    assert_eq!(reads.load(Ordering::Relaxed), 32 + 2);
    Ok(())
}

#[test]
fn deepen_not_edge_limit_is_per_distinct_exclusion() -> Result<()> {
    for edges in [1, 2] {
        let mut objects = source();
        let a = history_at(&mut objects, 1..=3)[2];
        let b = history_at(&mut objects, 4..=6)[2];
        let wanted = history_at(&mut objects, [7])[0];
        let identity = objects.identity.clone();
        let snapshot = SnapshotSession::open(
            objects,
            &identity,
            Control::new(Instant::now() + Duration::from_secs(10)),
            CapacityBudget::new(4 << 20),
            ReadLimits {
                max_graph_objects: 7,
                max_graph_edges: edges,
                ..ReadLimits::default()
            },
        )?;
        let mut upload = UploadSession::new(
            snapshot,
            [
                (b"refs/heads/a".as_slice(), a),
                (b"refs/heads/b", b),
                (b"refs/heads/main", wanted),
            ],
            b"refs/heads/main",
            Version::V0,
        )?;
        let mut request = packet(&format!("want {wanted} shallow\n"));
        request.extend(packet("deepen-not a\n"));
        request.extend(packet("deepen-not b\n"));
        request.extend(b"0000");
        let mut output = Vec::new();
        let result = upload.run(&mut Cursor::new(request), &mut output, true);
        if edges == 2 {
            result?;
            assert_eq!(output, b"0000");
        } else {
            assert!(result.unwrap_err().to_string().contains("edge limit"));
            assert!(output.is_empty());
        }
    }
    Ok(())
}

#[test]
fn nested_aliases_reuse_checked_tag_suffixes_but_never_authorize_an_inner_tag() -> Result<()> {
    let mut objects = source();
    let commit = history(&mut objects, 1)[0];
    let mut tags = vec![tag(&mut objects, commit, Kind::Commit)];
    for n in 1..64 {
        tags.push(tag(&mut objects, tags[n - 1], Kind::Tag));
    }
    let reads = objects.reads.clone();
    let names: Vec<_> = (1..tags.len())
        .map(|n| format!("refs/tags/v{n:02}"))
        .collect();
    let mut upload = UploadSession::new(
        snapshot(objects)?,
        names
            .iter()
            .zip(&tags[1..])
            .map(|(name, id)| (name.as_bytes(), *id)),
        b"refs/heads/main",
        Version::V2,
    )?;
    let mut ls = packet("command=ls-refs\n");
    ls.extend(b"0001");
    ls.extend(packet("peel\n"));
    ls.extend(b"0000");
    let mut output = Vec::new();
    upload.run(&mut Cursor::new(ls), &mut output, true)?;
    let mut expected = Vec::new();
    for (name, id) in names.iter().zip(&tags[1..]) {
        expected.extend(packet(&format!("{id} {name} peeled:{commit}\n")));
    }
    expected.extend(b"0000");
    assert_eq!(output, expected);

    let mut fetch = packet("command=fetch\n");
    fetch.extend(b"0001");
    fetch.extend(packet("wait-for-done\n"));
    fetch.extend(packet(&format!("have {}\n", tags[63])));
    fetch.extend(packet(&format!("have {commit}\n")));
    fetch.extend(b"0000");
    output.clear();
    upload.run(&mut Cursor::new(fetch), &mut output, true)?;
    assert_eq!(
        output,
        [
            packet("acknowledgments\n"),
            packet(&format!("ACK {commit}\n")),
            b"0000".to_vec(),
        ]
        .concat()
    );
    assert_eq!(reads.load(Ordering::Relaxed), tags.len() + 1);

    let mut hidden = packet("command=fetch\n");
    hidden.extend(b"0001");
    hidden.extend(packet(&format!("want {}\n", tags[0])));
    hidden.extend(packet("done\n"));
    hidden.extend(b"0000");
    output.clear();
    assert!(
        upload
            .run(&mut Cursor::new(hidden), &mut output, true)
            .is_err()
    );
    assert!(output.is_empty());
    Ok(())
}

#[test]
fn advertised_have_cannot_skip_a_corrupt_second_parent() -> Result<()> {
    let mut objects = source();
    let first = history(&mut objects, 1)[0];
    let tree = object(&mut objects, Kind::Tree, Vec::new());
    let missing = ObjectId::from([1; 20]);
    let merge = object(
        &mut objects,
        Kind::Commit,
        format!(
            "tree {tree}\nparent {first}\nparent {missing}\nauthor A <a@example.invalid> 2 +0000\ncommitter A <a@example.invalid> 2 +0000\n\nmerge\n"
        )
        .into_bytes(),
    );
    let mut upload = UploadSession::new(
        snapshot(objects)?,
        [(b"refs/heads/main".as_slice(), merge)],
        b"refs/heads/main",
        Version::V2,
    )?;
    let mut request = packet("command=fetch\n");
    request.extend(b"0001");
    request.extend(packet("wait-for-done\n"));
    request.extend(packet(&format!("have {merge}\n")));
    request.extend(b"0000");
    let mut output = Vec::new();
    let error = upload
        .run(&mut Cursor::new(request), &mut output, true)
        .unwrap_err();
    assert!(error.to_string().contains("missing physical object"));
    assert!(output.is_empty());
    Ok(())
}

#[test]
fn ls_refs_merges_unsorted_nested_prefixes_across_head_and_long_ref_names() -> Result<()> {
    let mut objects = source();
    let tip = history(&mut objects, 1)[0];
    let stem = format!("refs/heads/{}/", "x".repeat(900));
    let names = ["a", "ab", "b", "c"].map(|suffix| format!("{stem}{suffix}"));
    let mut upload = UploadSession::new(
        snapshot(objects)?,
        names.iter().map(|name| (name.as_bytes(), tip)),
        names[0].as_bytes(),
        Version::V2,
    )?;
    let mut input = packet("command=ls-refs\n");
    input.extend(b"0001");
    input.extend(packet("symrefs\n"));
    for prefix in ["c", "ab", "a", "a"] {
        input.extend(packet(&format!("ref-prefix {stem}{prefix}\n")));
    }
    for n in (0..1024).rev() {
        input.extend(packet(&format!("ref-prefix {stem}b{n}\n")));
    }
    input.extend(packet("ref-prefix HE\n"));
    input.extend(b"0000");
    let mut output = Vec::new();
    upload.run(&mut Cursor::new(input), &mut output, true)?;
    let mut expected = packet(&format!("{tip} HEAD symref-target:{}\n", names[0]));
    for index in [0, 1, 3] {
        expected.extend(packet(&format!("{tip} {}\n", names[index])));
    }
    expected.extend(b"0000");
    assert_eq!(output, expected);
    Ok(())
}

#[test]
fn unrelated_tag_aliases_do_not_need_a_second_catalog_during_fetch() -> Result<()> {
    let mut objects = source();
    let wanted = object(&mut objects, Kind::Blob, b"wanted".to_vec());
    let other = object(&mut objects, Kind::Blob, b"other".to_vec());
    let release = tag(&mut objects, other, Kind::Blob);
    let identity = objects.identity.clone();
    let budget = CapacityBudget::new(4 << 20);
    let snapshot = SnapshotSession::open(
        objects,
        &identity,
        Control::new(Instant::now() + Duration::from_secs(10)),
        budget.clone(),
        ReadLimits::default(),
    )?;
    let names: Vec<_> = (0..8192).map(|n| format!("refs/tags/a{n:04}")).collect();
    let refs = names
        .iter()
        .map(|name| (name.as_bytes(), release))
        .chain([(b"refs/tags/wanted".as_slice(), wanted)]);
    let mut upload = UploadSession::new(snapshot, refs, b"refs/heads/main", Version::V0)?;
    // Keep 256 KiB free for negotiation and selection. End the competing
    // reservation at the first pack bytes, before compressor admission.
    struct Response {
        pressure: Option<git_rs_core::CapacityReservation>,
        bytes: Vec<u8>,
    }
    impl Write for Response {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.bytes.extend_from_slice(data);
            if self.bytes.starts_with(b"0008NAK\nPACK") {
                self.pressure.take();
            }
            Ok(data.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut response = Response {
        pressure: Some(budget.reservation((4 << 20) - budget.used() - (256 << 10))?),
        bytes: Vec::new(),
    };
    let mut wire = packet(&format!("want {wanted} include-tag\n"));
    wire.extend(b"0000");
    wire.extend(packet("done\n"));
    upload.run(&mut Cursor::new(wire), &mut response, true)?;
    assert!(
        response
            .bytes
            .starts_with(b"0008NAK\nPACK\0\0\0\x02\0\0\0\x01")
    );
    assert!(response.pressure.is_none());
    Ok(())
}

#[test]
fn unrelated_include_tag_does_not_require_retaining_a_wide_tree_graph() -> Result<()> {
    let mut objects = source();
    let shared = object(&mut objects, Kind::Blob, b"shared".to_vec());
    let mut root = Vec::new();
    for dir in 0..129 {
        let mut tree = Vec::new();
        for entry in 0..1024 {
            tree.extend(format!("100644 f{dir:03}-{entry:04}\0").as_bytes());
            tree.extend(shared.as_bytes());
        }
        let subtree = object(&mut objects, Kind::Tree, tree);
        root.extend(format!("40000 dir{dir:03}\0").as_bytes());
        root.extend(subtree.as_bytes());
    }
    let tree = object(&mut objects, Kind::Tree, root);
    let unrelated = object(&mut objects, Kind::Blob, b"unrelated".to_vec());
    let release = tag(&mut objects, unrelated, Kind::Blob);
    // snapshot() has a 4 MiB budget. Retaining all 132k edges would
    // exhaust it, even though only 131 objects are transferred.
    let mut upload = UploadSession::new(
        snapshot(objects)?,
        [
            (b"refs/tags/release".as_slice(), release),
            (b"refs/tags/tree", tree),
        ],
        b"refs/heads/main",
        Version::V0,
    )?;
    let mut output = Vec::new();
    for capability in ["", " include-tag"] {
        let mut wire = packet(&format!("want {tree}{capability}\n"));
        wire.extend(b"0000");
        wire.extend(packet("done\n"));
        let mut response = Vec::new();
        upload.run(&mut Cursor::new(wire), &mut response, true)?;
        if capability.is_empty() {
            assert!(response.starts_with(b"0008NAK\nPACK\0\0\0\x02\0\0\0\x83"));
            output = response;
        } else {
            assert_eq!(response, output);
        }
    }
    Ok(())
}

#[test]
fn incremental_include_tag_preserves_pack_order_without_reselecting_history() -> Result<()> {
    let mut objects = source();
    let commits = history(&mut objects, 34);
    let common = commits[31];
    let tip = commits[33];
    let old = tag(&mut objects, common, Kind::Commit);
    let last = tag(&mut objects, tip, Kind::Commit);
    let inner = tag(&mut objects, commits[32], Kind::Commit);
    let outer = tag(&mut objects, inner, Kind::Tag);
    let reads = objects.reads.clone();
    let snapshot = snapshot(objects)?;
    // The full typed traversal is the order oracle: the outer tag must move
    // its ancestor before the tip, not just append tags after both commits.
    let excluded = snapshot.select_objects([common], None, &[])?;
    let selected =
        snapshot.select_objects([tip, last, inner, outer, outer], Some(&excluded), &[])?;
    assert_eq!(
        selected.iter().collect::<Vec<_>>(),
        [outer, inner, commits[32], last, tip]
    );
    let mut expected = packet(&format!("ACK {common}\n"));
    snapshot.write_pack(&selected, &mut expected, Default::default())?;
    let mut upload = UploadSession::new(
        snapshot,
        [
            (b"refs/heads/main".as_slice(), tip),
            (b"refs/tags/a", old),
            (b"refs/tags/b", last),
            (b"refs/tags/c", inner),
            (b"refs/tags/d", outer),
            (b"refs/tags/e", outer),
        ],
        b"refs/heads/main",
        Version::V0,
    )?;
    reads.store(0, Ordering::Relaxed);
    let mut wire = packet(&format!("want {tip} include-tag\n"));
    wire.extend(b"0000");
    wire.extend(packet(&format!("have {common}\n")));
    wire.extend(packet("done\n"));
    let mut output = Vec::new();
    upload.run(&mut Cursor::new(wire), &mut output, true)?;
    assert_eq!(output, expected);
    // Visibility, complete common closure (including the shared empty tree),
    // then one selection and one encoding of the five transmitted objects.
    assert!(reads.load(Ordering::Relaxed) <= commits.len() + 33 + 2 * selected.len());
    Ok(())
}

#[test]
fn selection_probes_shared_objects_once_but_checks_every_edge() -> Result<()> {
    let mut source = source();
    let a = object(&mut source, Kind::Blob, b"a".to_vec());
    let b = object(&mut source, Kind::Blob, b"b".to_vec());
    let trees = ["a", "b", "c", "d"].map(|name| {
        let mut bytes = format!("100644 {name}\0").into_bytes();
        bytes.extend_from_slice(a.as_bytes());
        bytes.extend_from_slice(b"100644 z\0");
        bytes.extend_from_slice(b.as_bytes());
        object(&mut source, Kind::Tree, bytes)
    });
    let mut bytes = b"40000 dir\0".to_vec();
    bytes.extend_from_slice(a.as_bytes());
    let broken = object(&mut source, Kind::Tree, bytes);
    let extra = object(&mut source, Kind::Blob, b"extra".to_vec());
    let identity = source.identity.clone();
    let headers = source.headers.clone();
    let budget = CapacityBudget::new(64 * 1024);
    let session = SnapshotSession::open(
        source,
        &identity,
        Control::new(Instant::now() + Duration::from_secs(10)),
        budget.clone(),
        ReadLimits {
            max_graph_objects: 6,
            max_graph_edges: 8,
            ..ReadLimits::default()
        },
    )?;
    let common = session.select_objects([a], None, &[])?;
    for excluded in [None, Some(&common)] {
        headers.store(0, Ordering::Relaxed);
        let selected = session.select_objects(trees, excluded, &[])?;
        assert_eq!(headers.load(Ordering::Relaxed), 6);
        assert_eq!(selected.contains(&a), excluded.is_none());
        assert!(selected.contains(&b) && trees.iter().all(|id| selected.contains(id)));

        // LIFO visits the valid tree first, then a directory naming its blob.
        headers.store(0, Ordering::Relaxed);
        let error = session
            .select_objects([broken, trees[0]], excluded, &[])
            .err()
            .unwrap();
        assert_eq!(error.to_string(), "selected graph edge type mismatch");
        assert_eq!(headers.load(Ordering::Relaxed), 4);
    }
    // Omitted and included objects must still share a single object limit.
    headers.store(0, Ordering::Relaxed);
    assert!(
        session
            .select_objects(trees.into_iter().chain([extra]), Some(&common), &[])
            .is_err()
    );
    assert_eq!(headers.load(Ordering::Relaxed), 6);
    drop(common);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn v2_negotiation_only_acknowledges_visible_haves_without_authorizing_a_pack() -> Result<()> {
    let mut f = Fixture::new(Version::V2);
    let hidden = "a".repeat(40);
    let round = |arguments: &[&str]| {
        let mut input = packet("command=fetch\n");
        input.extend(b"0001");
        for line in arguments {
            input.extend(packet(&format!("{line}\n")));
        }
        input.extend(b"0000");
        Cursor::new(input)
    };
    let known = format!("have {}", f.middle);
    let unknown = format!("have {hidden}");
    for (have, ack) in [
        (&known, format!("ACK {}\n", f.middle)),
        (&unknown, "NAK\n".into()),
    ] {
        let mut input = round(&["wait-for-done", &unknown, have]);
        let mut out = Vec::new();
        f.upload.run(&mut input, &mut out, true)?;
        assert_eq!(
            out,
            [packet("acknowledgments\n"), packet(&ack), b"0000".to_vec()].concat()
        );
    }
    for mut input in [
        round(&[&known]),
        round(&["wait-for-done", &known, "done"]),
        round(&["wait-for-done", &known, &format!("want {hidden}")]),
    ] {
        let mut out = Vec::new();
        assert!(f.upload.run(&mut input, &mut out, true).is_err());
        assert!(out.is_empty());
    }
    f.assert_released();
    Ok(())
}

#[test]
fn unshallow_sends_the_missing_parent_even_when_the_wanted_merge_is_shallow() -> Result<()> {
    for version in [Version::V0, Version::V1, Version::V2] {
        let mut f = Fixture::graph(version, true);
        let mut request = Vec::new();
        if version == Version::V2 {
            request.extend(packet("command=fetch\n"));
            request.extend(b"0001");
            request.extend(packet("include-tag\n"));
            request.extend(packet(&format!("want {}\n", f.tip)));
        } else {
            request.extend(packet(&format!("want {} include-tag\n", f.tip)));
        }
        request.extend(packet(&format!("shallow {}\n", f.middle)));
        request.extend(packet("deepen-not side\n"));
        if version != Version::V2 {
            request.extend(b"0000");
        }
        request.extend(packet(&format!("have {}\n", f.middle)));
        request.extend(packet("done\n"));
        if version == Version::V2 {
            request.extend(b"0000");
        }
        let mut output = Vec::new();
        f.upload.run(&mut Cursor::new(request), &mut output, true)?;
        let mut response = output.as_slice();
        if version == Version::V2 {
            response = response
                .strip_prefix(packet("shallow-info\n").as_slice())
                .unwrap();
        }
        for line in [
            format!("shallow {}\n", f.tip),
            format!("unshallow {}\n", f.middle),
        ] {
            response = response.strip_prefix(packet(&line).as_slice()).unwrap();
        }
        let mut pack = Vec::new();
        if version == Version::V2 {
            response = response
                .strip_prefix(b"0001")
                .unwrap()
                .strip_prefix(packet("packfile\n").as_slice())
                .unwrap();
            while response != b"0000" {
                let size = usize::from_str_radix(std::str::from_utf8(&response[..4])?, 16)?;
                assert_eq!(response[4], 1);
                pack.extend_from_slice(&response[5..size]);
                response = &response[size..];
            }
        } else {
            let ack = packet(&format!("ACK {}\n", f.middle));
            pack.extend_from_slice(
                response
                    .strip_prefix(b"0000")
                    .unwrap()
                    .strip_prefix(ack.as_slice())
                    .unwrap(),
            );
        }
        // The common middle commit already owns the shared empty tree. Only
        // the merge and the previously missing root should cross the wire.
        assert_eq!(&pack[..12], b"PACK\0\0\0\x02\0\0\0\x02");
        let mut offset = 12;
        let mut commits = Vec::new();
        for _ in 0..2 {
            let entry = gix_pack::data::Entry::from_bytes(
                &pack[offset..],
                offset as u64,
                gix_hash::Kind::Sha1,
            )?;
            assert_eq!(entry.header, gix_pack::data::entry::Header::Commit);
            let mut decoder = gix_zlib::Decompress::default();
            let mut bytes = [0; 1024];
            decoder.decompress(&pack[entry.data_offset as usize..], &mut bytes)?;
            assert_eq!(decoder.total_out(), entry.decompressed_size);
            commits.push(gix_object::compute_hash(
                gix_hash::Kind::Sha1,
                Kind::Commit,
                &bytes[..decoder.total_out() as usize],
            )?);
            offset = (entry.data_offset + decoder.total_in()) as usize;
        }
        assert_eq!(offset + 20, pack.len());
        assert!(commits.contains(&f.tip) && commits.contains(&f.root));
        f.assert_released();
    }
    Ok(())
}

#[test]
fn a_foreign_shallow_boundary_does_not_prevent_fetching_a_new_history() -> Result<()> {
    let foreign = "a".repeat(40);
    for version in [Version::V0, Version::V1, Version::V2] {
        let mut f = Fixture::new(version);
        let mut request = if version == Version::V2 {
            [
                packet("command=fetch\n"),
                b"0001".to_vec(),
                packet(&format!("want {}\n", f.tip)),
                packet(&format!("shallow {foreign}\n")),
            ]
            .concat()
        } else {
            f.request("shallow", &[format!("shallow {foreign}\n")])
        };
        request.extend(packet(&format!("have {foreign}\n")));
        request.extend(packet("done\n"));
        if version == Version::V2 {
            request.extend(b"0000");
        }
        let mut output = Vec::new();
        f.upload.run(&mut Cursor::new(request), &mut output, true)?;
        assert!(output.windows(4).any(|w| w == b"PACK"));
        assert!(!output.windows(40).any(|w| w == foreign.as_bytes()));
        f.assert_released();
    }
    Ok(())
}

#[test]
fn relative_deepen_without_a_visible_frontier_keeps_complete_history() -> Result<()> {
    for version in [Version::V0, Version::V1, Version::V2] {
        for foreign in [false, true] {
            let mut f = Fixture::new(version);
            let mut args = Vec::new();
            if foreign {
                args.push(format!("shallow {}\n", "a".repeat(40)));
            }
            args.push("deepen 1\n".to_owned());
            let mut request = if version == Version::V2 {
                let mut wire = packet("command=fetch\n");
                wire.extend(b"0001");
                wire.extend(packet(&format!("want {}\n", f.tip)));
                wire.extend(packet("deepen-relative\n"));
                for arg in &args {
                    wire.extend(packet(arg));
                }
                wire
            } else {
                f.request("shallow deepen-relative", &args)
            };
            request.extend(packet(&format!("have {}\n", f.middle)));
            request.extend(packet("done\n"));
            if version == Version::V2 {
                request.extend(b"0000");
            }
            let mut output = Vec::new();
            f.upload.run(&mut Cursor::new(request), &mut output, true)?;
            let start = output.windows(4).position(|w| w == b"PACK").unwrap();
            // The common parent already includes the root and shared tree.
            assert!(!output[..start].windows(8).any(|w| w == b"shallow "));
            assert_eq!(&output[start + 8..start + 12], &1u32.to_be_bytes());
            f.assert_released();
        }
    }
    Ok(())
}

#[test]
fn deepen_since_accepts_post_2038_times_but_depth_stays_bounded() {
    let mut f = Fixture::new(Version::V1);
    for (argument, ok) in [
        ("deepen-since 2147483648", true),
        ("deepen 2147483648", false),
        ("deepen-since 9223372036854775808", false),
    ] {
        let mut output = Vec::new();
        let request = f.request("deepen-since", &[format!("{argument}\n")]);
        assert_eq!(
            f.upload
                .run(&mut Cursor::new(request), &mut output, true)
                .is_ok(),
            ok
        );
        if ok {
            assert_eq!(output, format!("0035shallow {}\n0000", f.tip).as_bytes());
        }
    }
    f.assert_released();
}

#[test]
fn want_list_requires_a_terminal_flush() {
    for version in [Version::V0, Version::V1] {
        for stateless in [true, false] {
            let mut f = Fixture::new(version);
            for arguments in [vec![], vec!["deepen 1\n".into()]] {
                let mut request = f.request("shallow", &arguments);
                request.truncate(request.len() - 4);
                let mut output = Vec::new();
                assert!(
                    f.upload
                        .run(&mut Cursor::new(request), &mut output, stateless)
                        .is_err()
                );
                assert!(output.is_empty());
            }
            f.assert_released();
        }
    }
}

struct Output {
    bytes: Vec<u8>,
    dropped: Arc<AtomicBool>,
    limit: usize,
}

impl Output {
    fn new(fixture: &Fixture, limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            dropped: fixture.dropped.clone(),
            limit,
        }
    }
}

impl Write for Output {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        assert!(
            !self.dropped.load(Ordering::Acquire),
            "source must outlive writes"
        );
        let count = bytes.len().min(self.limit - self.bytes.len());
        if count == 0 {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "test output closed",
            ));
        }
        self.bytes.extend_from_slice(&bytes[..count]);
        Ok(count)
    }

    fn flush(&mut self) -> io::Result<()> {
        assert!(
            !self.dropped.load(Ordering::Acquire),
            "source must outlive flush"
        );
        Ok(())
    }
}

// gitprotocol-pack(5), "Packfile Negotiation": upload-request ends in
// flush-pkt and a positive depth request receives shallow-update, itself
// ending in flush-pkt, before haves. gitprotocol-http(5), "Session State":
// HTTP RPCs are stateless. This first RPC is not the final pack exchange.
#[test]
fn stateless_depth_info_only_clone_round_succeeds() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let request = f.request("multi_ack_detailed", &["deepen 1\n".into()]);
        let expected = format!("0035shallow {}\n0000", f.tip).into_bytes();
        let mut output = Output::new(&f, usize::MAX);
        let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
        assert_eq!(
            output.bytes, expected,
            "{version:?}: shallow-info only, no NAK/pack"
        );
        assert!(
            result.is_ok(),
            "{version:?}: complete first RPC must succeed: {result:?}"
        );
        f.assert_released();
    }
}

#[test]
fn stateless_depth_info_only_relative_deepen_round_succeeds() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let request = f.request(
            "multi_ack_detailed deepen-relative",
            &[format!("shallow {}\n", f.tip), "deepen 1\n".into()],
        );
        let expected =
            format!("0035shallow {}\n0037unshallow {}\n0000", f.middle, f.tip).into_bytes();
        let mut output = Output::new(&f, usize::MAX);
        let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
        assert_eq!(
            output.bytes, expected,
            "{version:?}: move exactly one parent edge"
        );
        assert!(
            result.is_ok(),
            "{version:?}: complete first RPC must succeed: {result:?}"
        );
        f.assert_released();
    }
}

#[test]
fn stateless_depth_info_only_unshallow_round_succeeds() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let request = f.request(
            "multi_ack_detailed",
            &[format!("shallow {}\n", f.tip), "deepen 2147483647\n".into()],
        );
        let expected = format!("0037unshallow {}\n0000", f.tip).into_bytes();
        let mut output = Output::new(&f, usize::MAX);
        let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
        assert_eq!(
            output.bytes, expected,
            "{version:?}: remove the client's boundary"
        );
        assert!(
            result.is_ok(),
            "{version:?}: complete first RPC must succeed: {result:?}"
        );
        f.assert_released();
    }
}

#[test]
fn stateless_depth_info_only_unchanged_boundaries_still_complete_the_round() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let request = f.request("multi_ack_detailed", &["deepen 4\n".into()]);
        let mut output = Output::new(&f, usize::MAX);
        let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
        assert_eq!(
            output.bytes, b"0000",
            "{version:?}: empty shallow-update, not a pack"
        );
        assert!(
            result.is_ok(),
            "{version:?}: complete first RPC must succeed: {result:?}"
        );
        f.assert_released();
    }
}

#[test]
fn depth_info_eof_exception_does_not_accept_other_negotiation_eof() {
    for version in [Version::V0, Version::V1] {
        for (stateless, deepening, have) in [
            (true, false, false),
            (false, true, false),
            (true, true, true),
        ] {
            let mut f = Fixture::new(version);
            let arguments = if deepening {
                vec!["deepen 1\n".into()]
            } else {
                vec![]
            };
            let mut request = f.request("multi_ack_detailed", &arguments);
            if have {
                request.extend(packet(&format!("have {}\n", f.tip)));
            }
            let mut output = Output::new(&f, usize::MAX);
            let result = f
                .upload
                .run(&mut Cursor::new(request), &mut output, stateless);
            assert!(
                result.is_err(),
                "{version:?}: stateless={stateless}, deepening={deepening}, have={have}"
            );
            assert!(!output.bytes.windows(4).any(|bytes| bytes == b"PACK"));
            drop(result);
            f.assert_released();
        }
    }
}

#[test]
fn depth_info_round_still_consumes_a_complete_have_round() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let mut request = f.request("multi_ack_detailed", &["deepen 1\n".into()]);
        request.extend(packet(&format!("have {}\n", f.tip)));
        request.extend_from_slice(b"0000");
        let expected = format!(
            "0035shallow {}\n00000038ACK {} common\n0008NAK\n",
            f.tip, f.tip,
        )
        .into_bytes();
        let mut output = Output::new(&f, usize::MAX);
        let mut input = Cursor::new(request);
        let result = f.upload.run(&mut input, &mut output, true);
        assert!(
            result.is_ok(),
            "{version:?}: complete negotiation round: {result:?}"
        );
        assert_eq!(input.position() as usize, input.get_ref().len());
        assert_eq!(
            output.bytes, expected,
            "{version:?}: do not ignore a following have"
        );
        f.assert_released();
    }
}

#[test]
fn depth_info_round_rejects_partial_packets_and_malformed_negotiation() {
    for version in [Version::V0, Version::V1] {
        for suffix in [
            b"0".to_vec(),
            b"000".to_vec(),
            b"0009don".to_vec(),
            b"zzzz".to_vec(),
            b"0001".to_vec(),
            b"0002".to_vec(),
            packet("unexpected\n"),
            packet("have invalid\n"),
        ] {
            let mut f = Fixture::new(version);
            let mut request = f.request("multi_ack_detailed", &["deepen 1\n".into()]);
            request.extend_from_slice(&suffix);
            let mut output = Output::new(&f, usize::MAX);
            let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
            assert!(
                result.is_err(),
                "{version:?}: must reject suffix {suffix:?}"
            );
            assert!(!output.bytes.windows(4).any(|bytes| bytes == b"PACK"));
            drop(result);
            f.assert_released();
        }
    }
}

#[test]
fn depth_info_round_does_not_hide_failure_writing_its_terminal_flush() {
    for version in [Version::V0, Version::V1] {
        let mut f = Fixture::new(version);
        let request = f.request("multi_ack_detailed", &["deepen 1\n".into()]);
        let expected = format!("0035shallow {}\n0000", f.tip).into_bytes();
        let mut output = Output::new(&f, expected.len() - 1);
        let result = f.upload.run(&mut Cursor::new(request), &mut output, true);
        assert!(
            result.is_err(),
            "{version:?}: incomplete response is not success"
        );
        assert_eq!(output.bytes, expected[..expected.len() - 1]);
        drop(result);
        f.assert_released();
    }
}
