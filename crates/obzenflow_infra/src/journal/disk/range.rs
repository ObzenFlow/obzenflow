// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::codec::{self, frame, Decoder};
use super::identity::{CommitmentAdmission, JournalIdentity};
use super::scanner::{classify_frame, ParseOutcome};
use obzenflow_core::event::{JournalEvent, JournalRecord};
use obzenflow_core::journal::JournalError;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::ops::Range;
use std::path::Path;

const ROUTE_PREFIX_BYTES: usize = 512;

type Problem = Box<dyn std::error::Error + Send + Sync>;

pub(super) struct CommittedPrefix {
    pub(super) bytes: u64,
    pub(super) records: u64,
}

pub(super) fn read_range<T: JournalEvent>(
    path: &Path,
    identity: JournalIdentity,
    committed: CommittedPrefix,
    position: u64,
    count: usize,
    decoder: &mut Decoder,
) -> Result<Vec<JournalRecord<T::Payload>>, JournalError> {
    let end = position.saturating_add(count as u64).min(committed.records);
    if position >= end {
        return Ok(Vec::new());
    }
    read_positions::<T>(path, identity, committed, position..end, decoder).map_err(|source| {
        JournalError::Implementation {
            message: format!(
                "The journal cannot give the records from position {position} to position {} of {}",
                end - 1,
                path.display()
            ),
            source,
        }
    })
}

fn read_positions<T: JournalEvent>(
    path: &Path,
    identity: JournalIdentity,
    committed: CommittedPrefix,
    positions: Range<u64>,
    decoder: &mut Decoder,
) -> Result<Vec<JournalRecord<T::Payload>>, Problem> {
    let mut walk = Walk {
        file: File::open(path)?,
        committed,
        positions: positions.clone(),
        damage: None,
    };
    let sequences = positions.start + 1..positions.end + 1;
    let mut records = Vec::new();
    for extent in walk.frames()? {
        let bytes = walk.read(extent.start, length(&extent) as usize)?;
        match classify_frame::<T>(&bytes, decoder, extent.start) {
            ParseOutcome::Complete(frame) => records.extend(
                frame
                    .into_records()
                    .into_iter()
                    .filter(|record| sequences.contains(&record.local_sequence())),
            ),
            ParseOutcome::Incomplete(problem)
            | ParseOutcome::Damaged(problem)
            | ParseOutcome::Corrupt(problem) => return Err(damaged(extent.start, problem)),
        }
    }
    let first = records.first().filter(|record| {
        record.local_sequence() == sequences.start && records.len() as u64 == length(&positions)
    });
    let Some(first) = first else {
        return Err(walk
            .damage
            .unwrap_or_else(|| "a record of the range is missing".into()));
    };
    let mut admission =
        CommitmentAdmission::after(identity, first.envelope.provenance.journal.previous);
    for record in &records {
        admission.admit(record)?;
    }
    Ok(records)
}

fn length(range: &Range<u64>) -> u64 {
    range.end - range.start
}

fn overlap(left: &Range<u64>, right: &Range<u64>) -> bool {
    left.start < right.end && right.start < left.end
}

fn damaged(offset: u64, problem: impl std::fmt::Display) -> Problem {
    format!("the frame at offset {offset} is damaged: {problem}").into()
}

#[derive(Clone, Copy)]
enum WalkFrom {
    Start,
    End,
}

impl WalkFrom {
    fn near(self, range: &Range<u64>) -> u64 {
        match self {
            Self::Start => range.start,
            Self::End => range.end,
        }
    }

    fn far(self, range: &Range<u64>) -> u64 {
        match self {
            Self::Start => range.end,
            Self::End => range.start,
        }
    }
}

struct FrameHead {
    extent: Range<u64>,
    route: Vec<u8>,
}

struct Walk {
    file: File,
    committed: CommittedPrefix,
    positions: Range<u64>,
    damage: Option<Problem>,
}

impl Walk {
    fn frames(&mut self) -> Result<Vec<Range<u64>>, Problem> {
        let before = self.positions.start;
        let after = self.committed.records - self.positions.end;
        let (nearer, other) = if before <= after {
            (WalkFrom::Start, WalkFrom::End)
        } else {
            (WalkFrom::End, WalkFrom::Start)
        };
        self.frames_from(nearer)
            .or_else(|blocked| self.frames_from(other).map_err(|_| blocked))
    }

    fn frames_from(&mut self, from: WalkFrom) -> Result<Vec<Range<u64>>, Problem> {
        let whole_file = 0..self.committed.bytes;
        let whole_journal = 0..self.committed.records;
        let mut edge = from.near(&whole_file);
        let mut joined = Some(from.near(&whole_journal));
        let mut frames = Vec::new();
        while edge != from.far(&whole_file) {
            let head = self.next_head(from, edge)?;
            edge = from.far(&head.extent);
            match self.frame_positions(&head, from, joined) {
                Ok(positions) => {
                    if overlap(&positions, &self.positions) {
                        frames.push(head.extent);
                    }
                    let passed = match from {
                        WalkFrom::Start => positions.end >= self.positions.end,
                        WalkFrom::End => positions.start <= self.positions.start,
                    };
                    if passed {
                        break;
                    }
                    joined = Some(from.far(&positions));
                }
                Err(problem) => {
                    self.damage
                        .get_or_insert_with(|| damaged(head.extent.start, problem));
                    joined = None;
                }
            }
        }
        if matches!(from, WalkFrom::End) {
            frames.reverse();
        }
        Ok(frames)
    }

    fn next_head(&mut self, from: WalkFrom, edge: u64) -> Result<FrameHead, Problem> {
        let start = match from {
            WalkFrom::Start => edge,
            WalkFrom::End => self.start_before(edge)?,
        };
        let available = self.committed.bytes - start;
        let prefix = (frame::HEADER_LEN + ROUTE_PREFIX_BYTES) as u64;
        let mut route = self.read(start, prefix.min(available) as usize)?;
        let frame_length =
            frame::frame_length(&route).map_err(|problem| damaged(start, problem))? as u64;
        let fits = match from {
            WalkFrom::Start => frame_length <= available,
            WalkFrom::End => frame_length == edge - start,
        };
        if !fits {
            return Err(damaged(start, "its length is wrong"));
        }
        let extent = start..start + frame_length;
        route.drain(..frame::HEADER_LEN);
        route.truncate(body_length(&extent));
        Ok(FrameHead { extent, route })
    }

    fn start_before(&mut self, edge: u64) -> Result<u64, Problem> {
        let invalid = || format!("the frame before offset {edge} has an invalid commit trailer");
        let trailer_start = edge
            .checked_sub(frame::TRAILER_LEN as u64)
            .ok_or_else(invalid)?;
        let mut trailer = [0; frame::TRAILER_LEN];
        self.file.seek(SeekFrom::Start(trailer_start))?;
        self.file.read_exact(&mut trailer)?;
        frame::trailer_length(&trailer)
            .and_then(|length| edge.checked_sub(length))
            .ok_or_else(|| invalid().into())
    }

    fn frame_positions(
        &mut self,
        head: &FrameHead,
        from: WalkFrom,
        joined: Option<u64>,
    ) -> Result<Range<u64>, Problem> {
        let claimed = codec::claimed_positions(&head.route).ok();
        if let Some(positions) = &claimed {
            if joined == Some(from.near(positions)) && !overlap(positions, &self.positions) {
                return Ok(positions.clone());
            }
        }
        self.file.seek(SeekFrom::Start(head.extent.start))?;
        if !frame::checksum_matches(&mut self.file, length(&head.extent))? {
            return Err("frame checksum mismatch".into());
        }
        if let Some(positions) = claimed {
            return Ok(positions);
        }
        let route_length = codec::routing_end(&head.route)?.min(body_length(&head.extent));
        let route = self.read(head.extent.start + frame::HEADER_LEN as u64, route_length)?;
        Ok(codec::claimed_positions(&route)?)
    }

    fn read(&mut self, offset: u64, length: usize) -> io::Result<Vec<u8>> {
        let mut bytes = vec![0; length];
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.read_exact(&mut bytes)?;
        Ok(bytes)
    }
}

fn body_length(extent: &Range<u64>) -> usize {
    length(extent) as usize - frame::HEADER_LEN - frame::TRAILER_LEN
}

#[cfg(test)]
mod tests;
