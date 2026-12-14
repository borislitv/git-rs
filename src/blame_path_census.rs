//! Census of exact byte paths. Gitoxide compares trees without fetching blobs.
use crate::{Result, invalid};
use git_rs_core::{Control, SnapshotSession, VerifiedObjectProvider, objects::VerifiedObject};
use gix::{
    ObjectId,
    bstr::BStr,
    diff::tree,
    objs::{Kind, TreeRefIter, commit::ref_iter::Token},
};
use std::collections::BTreeSet;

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
    let mut iter = gix::objs::CommitRefIter::from_bytes(data.as_slice(), id.kind());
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
        let is_file = |mode: gix::objs::tree::EntryMode| mode.is_blob() || mode.is_link();
        if is_file(change.entry_mode())
            || matches!(change, tree::visit::Change::Modification { previous_entry_mode, .. } if is_file(previous_entry_mode))
        {
            let path: &[u8] = self.tracker.path().as_ref();
            if path.len() > 4096 {
                return std::ops::ControlFlow::Break(());
            }
            self.bytes = self.bytes.saturating_add(path.len() + 96);
            if self.bytes > DIFF_BYTES || self.control.check().is_err() {
                return std::ops::ControlFlow::Break(());
            }
            self.changes.files.insert(path.to_vec());
        } else if let Some(other) = &mut self.changes.other {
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
    gix::diff::tree(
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
