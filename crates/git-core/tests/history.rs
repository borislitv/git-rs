use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use git_rs_core::{
    CapacityBudget, Control, Object, ReadLimits, SnapshotIdentity, SnapshotSession,
    VerifiedObjectProvider, objects::Result,
};
use gix_hash::{ObjectId, oid};
use gix_object::{Header, Kind};

struct Source {
    identity: SnapshotIdentity,
    objects: BTreeMap<ObjectId, (Kind, Vec<u8>)>,
    reads: Arc<AtomicUsize>,
}

impl Source {
    fn new() -> Self {
        Self {
            identity: SnapshotIdentity {
                source: b"history-contract".to_vec(),
                generation: b"one".to_vec(),
                object_hash: gix_hash::Kind::Sha1,
            },
            objects: BTreeMap::from([(
                ObjectId::empty_tree(gix_hash::Kind::Sha1),
                (Kind::Tree, vec![]),
            )]),
            reads: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn commit(&mut self, parents: &[ObjectId], timestamp: u64) -> ObjectId {
        let mut bytes = "tree 4b825dc642cb6eb9a060e54bf8d69288fbee4904\n".to_owned();
        for parent in parents {
            bytes.push_str(&format!("parent {parent}\n"));
        }
        bytes.push_str(&format!("author A <a@example.invalid> {timestamp} +0000\ncommitter A <a@example.invalid> {timestamp} +0000\n\nsynthetic\n"));
        let id =
            gix_object::compute_hash(gix_hash::Kind::Sha1, Kind::Commit, bytes.as_bytes()).unwrap();
        self.objects.insert(id, (Kind::Commit, bytes.into_bytes()));
        id
    }

    fn open(self, budget: CapacityBudget) -> SnapshotSession<Self> {
        let identity = self.identity.clone();
        SnapshotSession::open(
            self,
            &identity,
            Control::new(Instant::now() + Duration::from_secs(10)),
            budget,
            ReadLimits::default(),
        )
        .unwrap()
    }
}

impl VerifiedObjectProvider for Source {
    fn identity(&self) -> &SnapshotIdentity {
        &self.identity
    }

    fn header(&self, id: &oid, control: &Control) -> Result<Option<Header>> {
        control.check()?;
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
        self.reads.fetch_add(1, Ordering::Relaxed);
        let Some((kind, bytes)) = self.objects.get(id) else {
            return Ok(None);
        };
        let mut data = budget.buffer(bytes.len())?;
        data.resize(bytes.len(), 0)?;
        data.as_mut_slice().copy_from_slice(bytes);
        Ok(Some(Object { kind: *kind, data }))
    }
}

#[test]
fn rewrite_rejects_collapsed_vertices_only_within_the_same_branch() -> Result<()> {
    let budget = CapacityBudget::new(4 * 1024 * 1024);
    for shared_branch in [true, false] {
        let mut source = Source::new();
        let p = source.commit(&[], 1);
        let q = source.commit(&[], 2);
        let a = source.commit(&[p, q], 3);
        let b = source.commit(&[q, p], 3);
        assert_ne!(a, b);
        let tip = source.commit(&[a, b], 4);
        let session = source.open(budget.clone());
        if shared_branch {
            // Both p and q follow both children in any topological order.
            let error = session
                .rewrite_history([(b"refs/heads/main".as_slice(), tip)], 3, b"rewrite")
                .err()
                .expect("two retained parents would become one root");
            assert!(error.to_string().contains("merge retained commits"));
        } else {
            let result = session.rewrite_history(
                [
                    (b"refs/heads/a".as_slice(), a),
                    (b"refs/heads/b".as_slice(), b),
                ],
                1,
                b"rewrite",
            )?;
            let tips: Vec<_> = result.refs().map(|(_, id)| id).collect();
            assert_eq!(tips.len(), 2);
            assert_eq!(tips[0], tips[1]);
            assert_eq!(result.snapshot().history(tips[0], 3)?.len(), 1);
        }
        assert_eq!(budget.used(), 0);
    }
    Ok(())
}

#[test]
fn rewriting_aliases_validates_each_name_but_reads_the_same_history_once() -> Result<()> {
    let budget = CapacityBudget::new(4 << 20);
    let rewrite = |names: &[&[u8]]| -> Result<_> {
        let mut source = Source::new();
        let root = source.commit(&[], 1);
        let tip = source.commit(&[root], 2);
        let reads = source.reads.clone();
        let result = source.open(budget.clone()).rewrite_history(
            names.iter().map(|name| (*name, tip)),
            1,
            b"rewrite",
        )?;
        let refs: Vec<_> = result
            .refs()
            .map(|(name, id)| (name.to_vec(), id))
            .collect();
        Ok((reads.load(Ordering::Relaxed), refs))
    };
    let names: &[&[u8]] = &[b"refs/heads/main", b"refs/heads/alias", b"refs/heads/other"];
    let (one, single) = rewrite(&names[..1])?;
    let (many, aliases) = rewrite(names)?;
    assert_eq!(many, one);
    assert_eq!(
        aliases,
        names
            .iter()
            .map(|name| (name.to_vec(), single[0].1))
            .collect::<Vec<_>>()
    );
    assert!(rewrite(&[names[0], b"refs/heads/bad..name"]).is_err());
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn history_reads_each_physical_commit_once_and_retains_only_completed_ids() -> Result<()> {
    let mut source = Source::new();
    let root = source.commit(&[], 900);
    let left = source.commit(&[root], 1);
    let right = source.commit(&[root], 1000);
    let tip = source.commit(&[left, right], 2);
    let reads = source.reads.clone();
    let budget = CapacityBudget::new(4 * 1024 * 1024);
    let session = source.open(budget.clone());
    let history = session.history(tip, 100)?;
    assert_eq!(
        history.iter().collect::<Vec<_>>(),
        vec![tip, right, left, root]
    );
    assert_eq!(
        reads.load(Ordering::Relaxed),
        4,
        "topology must reuse this invocation's already verified commit headers"
    );
    let prefix = session.history(tip, 1)?;
    assert_eq!(prefix.iter().collect::<Vec<_>>(), vec![tip]);
    assert_eq!(
        reads.load(Ordering::Relaxed),
        8,
        "a new invocation revalidates its complete physical inventory even for a prefix"
    );
    drop(prefix);
    assert!(session.path_history(tip, 1, b"absent")?.is_empty());
    assert_eq!(
        reads.load(Ordering::Relaxed),
        8 + 4 + 1,
        "four fresh commits but only one physical tree read, including for a miss"
    );
    drop(session);
    assert!(
        budget.used() > 0,
        "completed history keeps its output admitted"
    );
    drop(history);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn short_history_still_rejects_a_missing_later_merge_parent_and_releases_scratch() {
    let mut source = Source::new();
    let root = source.commit(&[], 900);
    let absent = ObjectId::from_hex(b"1111111111111111111111111111111111111111").unwrap();
    let tip = source.commit(&[root, absent], 1);
    let budget = CapacityBudget::new(4 * 1024 * 1024);
    let session = source.open(budget.clone());
    assert!(
        session.history(tip, 1).is_err(),
        "output truncation cannot hide an unverified parent"
    );
    assert!(session.path_history(tip, 1, b"absent").is_err());
    drop(session);
    assert_eq!(budget.used(), 0);
}
