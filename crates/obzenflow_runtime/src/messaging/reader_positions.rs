// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::{JournalId, StageId};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[derive(Debug, Default)]
pub(crate) struct ReaderCell {
    taken: AtomicU64,
    ended: AtomicBool,
}

impl ReaderCell {
    pub(crate) fn take(&self, position: u64) {
        self.taken.store(position, Ordering::Relaxed);
    }

    pub(crate) fn end(&self) {
        self.ended.store(true, Ordering::Release);
    }
}

/// `ReaderState` is the progress of one subscription reader in its journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReaderState {
    /// The reader took this number of records from the start of the journal.
    Taken(u64),
    /// The reader received the end of its input from the journal.
    Ended,
}

/// `ReaderSample` holds one reader in a sample of [`ReaderPositions`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReaderSample {
    pub journal_id: JournalId,
    pub reader: StageId,
    pub state: ReaderState,
}

type ReaderCells = BTreeMap<(JournalId, StageId), Arc<ReaderCell>>;

/// `ReaderPositions` holds the positions of the subscription readers of one
/// flow. A reader changes its position after each record that it takes, with no
/// lock. A sample reads all positions.
#[derive(Debug, Clone, Default)]
pub struct ReaderPositions {
    readers: Arc<Mutex<ReaderCells>>,
}

impl ReaderPositions {
    /// `ReaderPositions::new` makes a set of reader positions with no readers.
    pub fn new() -> Self {
        Self::default()
    }

    pub(crate) fn register(
        &self,
        journal_id: JournalId,
        reader: StageId,
        position: u64,
    ) -> Arc<ReaderCell> {
        let cell = self
            .readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry((journal_id, reader))
            .or_default()
            .clone();
        cell.take(position);
        cell.ended.store(false, Ordering::Release);
        cell
    }

    /// `ReaderPositions::sample` gives the progress of each reader, sorted by
    /// journal and then by reader.
    pub fn sample(&self) -> Vec<ReaderSample> {
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .iter()
            .map(|(&(journal_id, reader), cell)| ReaderSample {
                journal_id,
                reader,
                state: if cell.ended.load(Ordering::Acquire) {
                    ReaderState::Ended
                } else {
                    ReaderState::Taken(cell.taken.load(Ordering::Relaxed))
                },
            })
            .collect()
    }
}
