// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::journal_error::JournalError;
use super::journal_owner::JournalOwner;
use super::reader::JournalReader;
use super::{AppendOptions, JournalConfig, ObservabilityPolicy};
use crate::event::journal_record::JournalRecord;
use crate::event::types::EventId;
use crate::event::vector_clock::CausalOrderingService;
use crate::event::JournalEvent;
use crate::id::JournalId;

use async_trait::async_trait;

/// Core journal trait - defines what a journal must do
///
/// Infrastructure implements [`super::JournalStorage`] with actual storage;
/// core supplies this facade and admits evidence only after successful operations.
/// Generic over T which is the event type (ChainEvent or SystemEvent)
#[async_trait]
pub trait Journal<T>: Send + Sync
where
    T: JournalEvent,
{
    /// Get the ID of this journal
    fn id(&self) -> &JournalId;

    /// Get the owner of this journal (if any)
    fn owner(&self) -> Option<&JournalOwner>;

    /// Count of the committed append prefix at this journal. Capture only after
    /// the relevant producers have settled; this is not a cross-journal cut.
    async fn committed_position(&self) -> Result<u64, JournalError> {
        Ok(self.read_last_n(1).await?.first().map_or(0, |record| {
            record
                .envelope
                .provenance
                .journal
                .vector_clock
                .get(&crate::event::CausalCoordinate::new((*self.id()).into()))
        }))
    }

    fn observation_reader(&self) -> Option<&dyn super::JournalObservationReader> {
        None
    }

    /// `Journal::write_health` gives the committed contents of the journal and
    /// the appends that settled after its writer opened, from one sample. The
    /// read does no I/O and does not wait for the write lock. `None` means that
    /// the provider does not measure its appends.
    fn write_health(&self) -> Option<crate::metrics::JournalWriteHealth> {
        None
    }

    /// Current committed carriers, newest first, for reporting keys and
    /// independently stamped observation families. Cost is proportional to
    /// retained keys and their carrier frames, never the journal's history.
    /// Implementations must not scan, rebuild an index, or write checkpoints
    /// here. An unavailable live index returns no values; callers retain their
    /// previous buffer. This does not certify physical journal coverage.
    async fn read_metrics_tail(&self) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        Ok(Vec::new())
    }

    /// Configure this journal before publication starts. All handles of one journal use
    /// the same policy and allowance. Other journals are independent.
    fn configure(&self, config: JournalConfig) -> Result<(), JournalError> {
        match config.observability {
            ObservabilityPolicy::EveryRecord => Ok(()),
            ObservabilityPolicy::Periodic { .. } => Err(JournalError::Implementation {
                message: "This journal does not support sparse observability".into(),
                source: "unsupported observability policy".into(),
            }),
        }
    }

    /// Append an event to the journal
    ///
    /// The implementation MUST:
    /// 1. Merge the preceding physical journal commit and the admitted frontier,
    ///    then increment only this journal incarnation's clock component.
    /// 2. Ensure atomic append operation
    /// 3. Return the complete JournalRecord with causal information
    /// 4. Apply journal policy to inherited and deferred optional attachments.
    ///    Invoke deferred capture only after admission, and preserve historical
    ///    attachments exactly. Payload and provenance are never sampled.
    /// 5. Retain an initiated physical commit through storage bookkeeping if
    ///    the caller stops waiting. Cancellation is not rollback.
    /// 6. Enforce [`super::limits`] before commitment so readers have finite
    ///    record and atomic-group materialization bounds.
    ///
    /// An error certifies non-commit, except `JournalError::CommitIndeterminate`.
    /// That result means storage may have committed and must not be retried.
    async fn append(
        &self,
        event: T,
        options: AppendOptions<T>,
    ) -> Result<JournalRecord<T::Payload>, JournalError>;

    /// Atomically append a logical group of events.
    ///
    /// Implementations must make the complete group visible together or leave
    /// every member invisible, including after recovery from an interrupted
    /// physical write. `group_id` is a deterministic, policy-neutral identity
    /// used by durable implementations for framing and recovery diagnostics.
    /// The single-append cancellation and indeterminate-error contract applies
    /// to the complete group.
    ///
    /// The default rejects multi-event groups. Lightweight journals can rely
    /// on this default until they support atomic groups.
    async fn append_group(
        &self,
        group_id: &str,
        events: Vec<T>,
        options: AppendOptions<T>,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        match events.len() {
            0 => Ok(Vec::new()),
            1 => Ok(vec![
                self.append(events.into_iter().next().expect("one event"), options)
                    .await?,
            ]),
            count => Err(JournalError::AtomicAppendUnsupported {
                group_id: group_id.to_string(),
                member_count: count,
            }),
        }
    }

    /// Read every event in raw append/storage order, without causal sorting.
    ///
    /// The single raw-enumeration primitive the causal reads derive from. Disk
    /// reads through its full-scan framed reader; memory clones its in-memory
    /// vector.
    async fn read_all_unordered(&self) -> Result<Vec<JournalRecord<T::Payload>>, JournalError>;

    /// Read all events and return them in causal order.
    ///
    /// If A happened-before B then A appears before B; concurrent events are
    /// broken by `EventId` ordering, not wall-clock time. Derived from
    /// `read_all_unordered`.
    async fn read_causally_ordered(&self) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        CausalOrderingService::order_envelopes_by_event_id(self.read_all_unordered().await?)
    }

    /// Read events causally after the given event, in causal order. Empty if the
    /// event is absent. Derived from `read_causally_ordered`.
    async fn read_causally_after(
        &self,
        after_event_id: &EventId,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        let all = self.read_causally_ordered().await?;
        Ok(match all.iter().position(|e| e.id() == after_event_id) {
            Some(pos) => all.into_iter().skip(pos + 1).collect(),
            None => Vec::new(),
        })
    }

    /// Read a specific event by ID
    ///
    /// Returns None if the event doesn't exist
    async fn read_event(
        &self,
        event_id: &EventId,
    ) -> Result<Option<JournalRecord<T::Payload>>, JournalError>;

    /// Create a reader that starts from the beginning. Multiple readers can be
    /// created for the same journal. Derived from `reader_from(0)`.
    async fn reader(&self) -> Result<Box<dyn JournalReader<T>>, JournalError> {
        self.reader_from(0).await
    }

    /// Create a reader that starts from a specific position.
    ///
    /// The position is the portable append index (`0, 1, 2, ...`), the count of
    /// committed records before the reader's first event. A reader created at
    /// position N is equivalent to a reader advanced past N records. Useful for
    /// resuming from a checkpoint.
    async fn reader_from(&self, position: u64) -> Result<Box<dyn JournalReader<T>>, JournalError>;

    /// `Journal::read_range` returns the committed records from `position`, oldest first.
    /// It returns at most `count` records, and an error if one of them is damaged.
    async fn read_range(
        &self,
        position: u64,
        count: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
        read_forward(self.reader_from(position).await?, count).await
    }

    /// Read the last N events from the journal by scanning backwards from EOF.
    ///
    /// This is useful for efficiently getting recent events without loading the entire journal.
    /// Events are returned in reverse order (most recent first).
    ///
    /// Returns an empty vec if the journal is empty.
    /// This method should be O(n) where n is the requested count,
    /// not O(total_events) in the journal.
    async fn read_last_n(
        &self,
        count: usize,
    ) -> Result<Vec<JournalRecord<T::Payload>>, JournalError>;
}

pub(super) async fn read_forward<T: JournalEvent>(
    mut reader: Box<dyn JournalReader<T>>,
    count: usize,
) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
    let mut records = Vec::new();
    while records.len() < count {
        let Some(record) = reader.next().await? else {
            break;
        };
        records.push(record);
    }
    Ok(records)
}
