// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Execution of replay through the Core archive and journal contracts.

use obzenflow_core::event::chain_event::ReplayDisposition;
use obzenflow_core::event::payloads::flow_control_payload::EofKind;
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::ChainPayload;
use obzenflow_core::journal::archive::ReplayError;
use obzenflow_core::journal::JournalReader;
use obzenflow_core::{ChainEvent, StageId};
use std::path::PathBuf;

#[derive(Debug, Clone)]
pub struct ReplayContextTemplate {
    pub original_flow_id: String,
    pub original_stage_id: StageId,
}

pub struct ReplayedEvent {
    pub event: ChainEvent,
    pub origin: obzenflow_core::event::CausalFrontier,
}

impl ReplayedEvent {
    pub(crate) fn admit(self) -> Result<ChainEvent, obzenflow_core::journal::JournalError> {
        crate::supervised_base::publication::incorporate(&self.origin)?;
        Ok(self.event)
    }
}

/// One archive's journal of a replayed source.
pub struct ReplayMember {
    pub reader: Box<dyn JournalReader<ChainEvent>>,
    pub journal_path: PathBuf,
    pub replay_context: ReplayContextTemplate,
}

struct MemberCursor {
    member: ReplayMember,
    head: Option<ReplayableRecord>,
    eof_kind: Option<EofKind>,
    exhausted: bool,
}

/// A record a replay re-admits or preserves, as its member committed it.
struct ReplayableRecord {
    envelope: obzenflow_core::event::JournalRecord<ChainPayload>,
    authored: ChainEvent,
}

impl MemberCursor {
    fn corrupted(&self, message: String) -> ReplayError {
        ReplayError::CorruptedArchive {
            path: self.member.journal_path.clone(),
            record_position: self.member.reader.position(),
            message,
        }
    }

    /// Skips re-authored records, capturing the member's committed EOF kind.
    async fn next_replayable(
        &mut self,
        skipped_events: &mut u64,
    ) -> Result<Option<ReplayableRecord>, ReplayError> {
        loop {
            // FLOWIP-120q: the reader applies the archive's status-derived
            // torn-tail policy, so `None` is always a clean end and corruption
            // arrives as an `Err`.
            let next = self
                .member
                .reader
                .next()
                .await
                .map_err(|error| self.corrupted(error.to_string()))?;
            let Some(envelope) = next else {
                return Ok(None);
            };
            let authored = envelope.authored();
            if authored.replay_disposition() == ReplayDisposition::ReAuthor {
                if let ChainPayload::FlowControl(control) = &authored.payload {
                    if let Some(kind) = control.eof_kind() {
                        crate::supervised_base::publication::observe_record(&envelope)
                            .map_err(|error| self.corrupted(error.to_string()))?;
                        self.eof_kind = Some(kind);
                    }
                }
                *skipped_events = skipped_events.saturating_add(1);
                continue;
            }
            return Ok(Some(ReplayableRecord { envelope, authored }));
        }
    }
}

pub struct ReplayDriver {
    /// The replayed archive's journal first, then the ancestors a resume
    /// merges with, nearest first (FLOWIP-134i B6).
    members: Vec<MemberCursor>,
    ending: Vec<usize>,
    replayed_events: u64,
    skipped_events: u64,
    archived_eof_kind: Option<EofKind>,
}

impl ReplayDriver {
    pub fn new(
        archive_reader: Box<dyn JournalReader<ChainEvent>>,
        journal_path: PathBuf,
        replay_context: ReplayContextTemplate,
    ) -> Self {
        Self::merged(
            ReplayMember {
                reader: archive_reader,
                journal_path,
                replay_context,
            },
            Vec::new(),
        )
    }

    /// Splice a source's records across a merged lineage (FLOWIP-134i B6).
    /// Every member's records must open the longest member's by recorded
    /// event id. The newest member still holding records supplies each copy;
    /// the members ending the merged sequence supply the EOF, the oldest on a
    /// tie, so a torn descendant's own EOF is dropped.
    pub fn merged(head: ReplayMember, ancestors: Vec<ReplayMember>) -> Self {
        Self {
            members: std::iter::once(head)
                .chain(ancestors)
                .map(|member| MemberCursor {
                    member,
                    head: None,
                    eof_kind: None,
                    exhausted: false,
                })
                .collect(),
            ending: Vec::new(),
            replayed_events: 0,
            skipped_events: 0,
            archived_eof_kind: None,
        }
    }

    pub fn replayed_events(&self) -> u64 {
        self.replayed_events
    }

    pub fn skipped_events(&self) -> u64 {
        self.skipped_events
    }

    /// The archive's recorded completion kind, captured while skipping the
    /// archived EOF (FLOWIP-095k). `None`: the archive committed no EOF.
    pub fn archived_eof_kind(&self) -> Option<EofKind> {
        self.archived_eof_kind
    }

    /// `ReplayDriver::next_replayed_event` returns the next record that the members agree on. When
    /// its future drops before it returns, the next call returns the same record.
    pub async fn next_replayed_event(
        &mut self,
        flow_context: FlowContext,
    ) -> Result<Option<ReplayedEvent>, ReplayError> {
        for (index, cursor) in self.members.iter_mut().enumerate() {
            if cursor.exhausted || cursor.head.is_some() {
                continue;
            }
            cursor.head = cursor.next_replayable(&mut self.skipped_events).await?;
            if cursor.head.is_none() {
                cursor.exhausted = true;
                self.ending.push(index);
            }
        }

        let copies: Vec<_> = self
            .members
            .iter_mut()
            .enumerate()
            .filter_map(|(index, cursor)| Some((index, cursor.head.take()?)))
            .collect();
        let mut copies = copies.into_iter();
        let Some((newest, record)) = copies.next() else {
            if let Some(oldest) = self.ending.iter().max() {
                self.archived_eof_kind = self.members[*oldest].eof_kind;
            }
            return Ok(None);
        };
        self.ending.clear();
        for (index, copy) in copies {
            if copy.authored.id != record.authored.id {
                return Err(self.members[index].corrupted(format!(
                    "its source records disagree with {} by recorded event id",
                    self.members[newest].member.journal_path.display()
                )));
            }
        }

        let ReplayableRecord { envelope, authored } = record;
        let disposition = authored.replay_disposition();
        let original_event_id = authored.id;
        let template = &self.members[newest].member.replay_context;
        let mut new_event = authored;
        new_event.flow_context = flow_context;
        new_event.replay_context = Some(obzenflow_core::event::provenance::ReplayContext {
            original_event_id,
            original_flow_id: template.original_flow_id.clone(),
            original_stage_id: template.original_stage_id,
        });

        // A preserved pin is copied without counting as delivered input.
        if disposition == ReplayDisposition::ReAdmit {
            self.replayed_events = self.replayed_events.saturating_add(1);
        }
        let origin = obzenflow_core::event::CausalFrontier::from_record(&envelope)
            .map_err(|error| self.members[newest].corrupted(error.to_string()))?;
        Ok(Some(ReplayedEvent {
            event: new_event,
            origin,
        }))
    }
}
