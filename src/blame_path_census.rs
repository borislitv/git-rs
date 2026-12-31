//! Census of exact byte paths. Gitoxide compares trees without fetching blobs.
use crate::{Result, invalid};
use git_rs_core::{Control, SnapshotSession, VerifiedObjectProvider, objects::VerifiedObject};
use gix_diff::tree;
use gix_hash::ObjectId;
use gix_object::{Kind, TreeRefIter, bstr::BStr, commit::ref_iter::Token};
use std::collections::{BTreeMap, BTreeSet};

// Separate limits for two physical Git tree buffers, the breadth-first diff
// queue and retained paths. Breaching one fails the pass, never takes a top N.
const TREE_BYTES: usize = 128 << 20;
const DIFF_BYTES: usize = 256 << 20;
pub(super) const PATH_BYTES: usize = 256 << 20;

pub(super) fn state() -> tree::State {
    let mut state = tree::State::default();
    state.buf1.reserve_exact(TREE_BYTES);
    state.buf2.reserve_exact(TREE_BYTES);
    state
}

fn object<P: VerifiedObjectProvider>(
    s: &SnapshotSession<P>,
    id: &ObjectId,
    kind: Kind,
) -> Result<VerifiedObject> {
    s.verified_object(id)?
        .filter(|obj| obj.header().kind == kind)
        .ok_or_else(|| invalid("missing or invalid object in repository census"))
}

pub(super) fn commit<P: VerifiedObjectProvider>(
    s: &SnapshotSession<P>,
    id: ObjectId,
) -> Result<(ObjectId, Vec<ObjectId>)> {
    let data = object(s, &id, Kind::Commit)?;
    let mut iter = gix_object::CommitRefIter::from_bytes(data.as_slice(), id.kind());
    let Some(Ok(Token::Tree { id: root })) = iter.next() else {
        return Err(invalid("missing commit tree"));
    };
    let mut parents = Vec::new();
    for token in iter {
        match token? {
            Token::Parent { id } => parents.push(id),
            Token::Author { .. } => break,
            _ => return Err(invalid("invalid commit parent header")),
        }
    }
    Ok((root, parents))
}

// Siblings normally arrive in Git byte order. Keep the next hot key across
// misses and consecutive hits, but seek over whole subtrees or backwards
// entries rather than walking unrelated candidates or assuming sorted input.
fn sibling_probe<'a>(
    hot: &'a BTreeMap<Vec<u8>, u32>,
    prefix: &[u8],
) -> impl FnMut(&mut Vec<u8>, &[u8], bool) -> bool + use<'a> {
    use std::ops::Bound::{Included, Unbounded};
    let seek = move |key: &[u8]| hot.range::<[u8], _>((Included(key), Unbounded));
    let mut candidates = seek(prefix);
    let mut next = candidates.next();
    let base = prefix.len();
    move |path, name, directory| {
        // Comparing without the new slash can only cause an extra seek.
        let rewind = name < &path[base..];
        path.truncate(base);
        path.extend_from_slice(name);
        if directory {
            path.push(b'/');
        }
        let key = path.as_slice();
        if !rewind && next.is_some_and(|(p, _)| p.as_slice() < key) {
            next = candidates.next();
        }
        if rewind || next.is_some_and(|(p, _)| p.as_slice() < key) {
            candidates = seek(key);
            next = candidates.next();
        }
        next.is_some_and(|(p, _)| {
            if directory {
                p.starts_with(key)
            } else {
                p.as_slice() == key
            }
        })
    }
}

/// Visit each directory on a candidate path once. A Git tree is a flat byte
/// stream: parse the siblings, but never expand unrelated subtrees or read a
/// leaf object. Include the slash in prefix probes ("dir" vs "directory").
pub(super) fn select<P: VerifiedObjectProvider>(
    s: &SnapshotSession<P>,
    root: ObjectId,
    hot: &BTreeMap<Vec<u8>, u32>,
    control: &Control,
    trees: &mut usize,
) -> Result<BTreeSet<Vec<u8>>> {
    let mut selected = BTreeSet::new();
    let mut pending = vec![(root, Vec::new())];
    let mut queued = 96;
    let mut path = Vec::with_capacity(4096);
    while let Some((tree, prefix)) = pending.pop() {
        queued -= prefix.len() + 96;
        control.check()?;
        let data = object(s, &tree, Kind::Tree)?;
        *trees += 1;
        path.clear();
        path.extend_from_slice(&prefix);
        let mut probe = sibling_probe(hot, &prefix);
        for entry in TreeRefIter::from_bytes(data.as_slice(), tree.kind()) {
            control.check()?;
            let entry = entry?;
            if prefix.len() + entry.filename.len() > 4096 {
                continue;
            }
            let directory = entry.mode.is_tree();
            if !(directory || entry.mode.is_blob() || entry.mode.is_link())
                || !probe(&mut path, entry.filename, directory)
            {
                continue;
            }
            if directory {
                queued += path.len() + 96;
                if queued > PATH_BYTES {
                    return Err(invalid("warm candidate directory capacity exceeded"));
                }
                pending.push((entry.oid.to_owned(), path.clone()));
            } else {
                selected.insert(path.clone());
            }
        }
    }
    Ok(selected)
}

pub(super) struct Changes {
    pub files: BTreeSet<Vec<u8>>,
    // Gitoxide visits changed directories (including empty ones) and gitlinks
    // too. They are relevant for history, but not eligible for file warming.
    pub other: Option<BTreeSet<Vec<u8>>>,
}

impl Default for Changes {
    fn default() -> Self {
        Self {
            files: BTreeSet::new(),
            other: Some(BTreeSet::new()),
        }
    }
}

struct Paths<'a> {
    tracker: tree::Recorder,
    changes: Changes,
    bytes: usize,
    other_bytes: usize,
    control: &'a Control,
}

impl Paths<'_> {
    fn visit_file(&mut self) -> tree::visit::Action {
        let path: &[u8] = self.tracker.path().as_ref();
        self.bytes = self.bytes.saturating_add(path.len() + 96);
        if self.bytes > DIFF_BYTES || self.control.check().is_err() {
            return std::ops::ControlFlow::Break(());
        }
        if path.len() > 4096 {
            // Ineligible for selection. Keep visiting siblings, but never
            // answer a negative history query from an incomplete row.
            self.changes.other = None;
        } else {
            self.changes.files.insert(path.to_vec());
        }
        std::ops::ControlFlow::Continue(())
    }
}

impl tree::Visit for Paths<'_> {
    fn check(&mut self) -> std::result::Result<(), tree::Error> {
        if self.control.check().is_err() || self.bytes > DIFF_BYTES {
            return Err(tree::Error::Cancelled);
        }
        Ok(())
    }
    fn admit(&mut self, bytes: usize) -> std::result::Result<(), tree::Error> {
        if bytes > DIFF_BYTES {
            return Err(tree::Error::Cancelled);
        }
        self.check()
    }
    fn pop_front_tracked_path_and_set_current(&mut self) {
        self.tracker.pop_front_tracked_path_and_set_current();
    }
    fn push_back_tracked_path_component(&mut self, component: &BStr) {
        self.bytes = self
            .bytes
            .saturating_add(self.tracker.path().len() + component.len() + 64);
        self.tracker.push_back_tracked_path_component(component);
    }
    fn push_path_component(&mut self, component: &BStr) {
        self.tracker.push_path_component(component);
    }
    fn pop_path_component(&mut self) {
        self.tracker.pop_path_component();
    }
    fn visit(&mut self, change: tree::visit::Change) -> tree::visit::Action {
        let is_file = |mode: gix_object::tree::EntryMode| mode.is_blob() || mode.is_link();
        if is_file(change.entry_mode())
            || matches!(change, tree::visit::Change::Modification { previous_entry_mode, .. } if is_file(previous_entry_mode))
        {
            return self.visit_file();
        }
        if let Some(other) = &mut self.changes.other {
            let path: &[u8] = self.tracker.path().as_ref();
            self.other_bytes += path.len() + 96;
            if self.other_bytes > 256 << 10 || path.len() > 4096 {
                // Incomplete structural information cannot give negative hints.
                self.changes.other = None;
            } else {
                other.insert(path.to_vec());
            }
        }
        std::ops::ControlFlow::Continue(())
    }
}

pub(super) fn changed<P: VerifiedObjectProvider>(
    s: &SnapshotSession<P>,
    before: Option<ObjectId>,
    after: ObjectId,
    state: &mut tree::State,
    control: &Control,
) -> Result<Changes> {
    if before == Some(after) {
        return Ok(Changes::default());
    }
    let before = before.map(|id| object(s, &id, Kind::Tree)).transpose()?;
    let after = object(s, &after, Kind::Tree)?;
    let mut visit = Paths {
        tracker: tree::Recorder::default(),
        changes: Changes::default(),
        bytes: 0,
        other_bytes: 0,
        control,
    };
    gix_diff::tree(
        TreeRefIter::from_bytes(
            before.as_ref().map_or(&[], |o| o.as_slice()),
            after.id().kind(),
        ),
        TreeRefIter::from_bytes(after.as_slice(), after.id().kind()),
        state,
        s,
        &mut visit,
    )?;
    control.check()?;
    Ok(visit.changes)
}

#[test]
fn sibling_probes_skip_subtrees_without_losing_aliases_or_backwards_entries() {
    let hot = BTreeMap::from([
        (b"p/d.x".to_vec(), 1),
        (b"p/d/a".to_vec(), 1),
        (b"p/d/b".to_vec(), 1),
        (b"p/d/c".to_vec(), 1),
        (b"p/directory".to_vec(), 1),
        (b"p/z\xff".to_vec(), 1),
    ]);
    let mut path = b"p/".to_vec();
    let mut probe = sibling_probe(&hot, &path);
    for (name, dir, expected) in [
        (b"a".as_slice(), false, false),
        (b"d.x", false, true),
        (b"d", true, true),
        (b"di", true, false),
        (b"directory", false, true),
        (b"z\xff", false, true),
        (b"\xff", false, false),
        (b"d", false, false),
        (b"d", true, true),
        (b"d.x", false, true),
    ] {
        assert_eq!(probe(&mut path, name, dir), expected, "{path:?}");
    }
}

#[test]
fn long_file_keeps_eligible_siblings_and_disables_negative_hints() {
    use std::time::{Duration, Instant};
    use tree::Visit;

    let control = Control::new(Instant::now() + Duration::from_secs(5));
    let mut visit = Paths {
        tracker: tree::Recorder::default(),
        changes: Changes::default(),
        bytes: 0,
        other_bytes: 0,
        control: &control,
    };
    let mut expected = Vec::new();
    for _ in 0..20 {
        visit.push_path_component(BStr::new(&[b'd'; 196]));
        expected.extend_from_slice(&[b'd'; 196]);
        expected.push(b'/');
    }
    visit.push_path_component(BStr::new(&[b'a'; 200]));
    assert!(visit.visit_file().is_continue());
    visit.pop_path_component();
    visit.push_path_component(BStr::new(b"z"));
    expected.push(b'z');
    assert!(visit.visit_file().is_continue());
    assert_eq!(visit.changes.files, BTreeSet::from([expected]));
    assert!(visit.changes.other.is_none());
    visit.bytes = DIFF_BYTES;
    assert!(visit.visit_file().is_break());
    visit.bytes = 0;
    control.cancel();
    assert!(visit.visit_file().is_break());
}
