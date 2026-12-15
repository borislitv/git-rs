//! Reader-local, immutable group projections. Neither the source operation nor
//! a borrowed PG payload survives the fill. The owning signer scopes this LRU.
use crate::derived_cache::{ArtifactKey, Reservation};
use git_rs_core::porcelain::GroupTable;
use std::sync::{Arc, Mutex};

const SLOTS: usize = 16;

struct Entry {
    key: ArtifactKey,
    generation: u64,
    table: GroupTable,
    digest: [u8; 32],
    size: usize,
    _charge: Reservation,
}

pub(super) struct Selection(Arc<Entry>, (u32, u32));
impl Selection {
    pub fn parts(&self) -> (&[u8], [u8; 32]) {
        (self.0.table.select(self.1), self.0.digest)
    }
}

#[derive(Default)]
pub(super) struct Cache(Mutex<[Option<Arc<Entry>>; SLOTS]>);

impl Cache {
    pub fn get(&self, key: &ArtifactKey, generation: u64, lines: (u32, u32)) -> Option<Selection> {
        let mut entries = self.0.lock().ok()?;
        let index = entries.iter().position(|v| {
            v.as_ref()
                .is_some_and(|e| e.generation == generation && e.key == *key)
        })?;
        entries[..=index].rotate_right(1);
        Some(Selection(entries[0].as_ref()?.clone(), lines))
    }

    pub fn insert(
        &self,
        key: ArtifactKey,
        generation: u64,
        table: GroupTable,
        digest: [u8; 32],
        used: usize,
        (limit, mut workspace): (usize, Reservation),
    ) {
        let size = used
            + key.canonical.capacity()
            + std::mem::size_of::<Entry>()
            + 2 * std::mem::size_of::<usize>();
        let Ok(charge) = workspace.take(size) else {
            return;
        };
        let new = Arc::new(Entry {
            key,
            generation,
            table,
            digest,
            size,
            _charge: charge,
        });
        let mut retired = [const { None }; SLOTS];
        let Ok(mut entries) = self.0.lock() else {
            return;
        };
        if entries
            .iter()
            .flatten()
            .any(|e| e.key == new.key && e.generation == generation)
        {
            return;
        }
        let mut total = entries.iter().flatten().map(|e| e.size).sum::<usize>() + size;
        for (i, slot) in entries.iter_mut().enumerate().rev() {
            if total <= limit && i != SLOTS - 1 {
                break;
            }
            if let Some(e) = slot.take() {
                total -= e.size;
                retired[i] = Some(e);
            }
        }
        entries.rotate_right(1);
        entries[0] = Some(new);
        drop(entries);
        // Existing response pins own their charges until the final send.
        drop(retired);
    }
}
