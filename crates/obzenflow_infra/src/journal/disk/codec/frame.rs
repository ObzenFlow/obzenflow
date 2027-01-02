// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::journal::JOURNAL_SCHEMA_VERSION;
use std::io::{self, Read};

// The complete schema version is part of every frame. No independent format
// epoch can drift from the manifest, including on a minor schema bump.
pub(crate) const MAGIC: [u8; 3 + JOURNAL_SCHEMA_VERSION.len()] = {
    let mut marker = [0; 3 + JOURNAL_SCHEMA_VERSION.len()];
    marker[0] = b'O';
    marker[1] = b'J';
    marker[2] = b'F';
    let mut i = 0;
    while i < JOURNAL_SCHEMA_VERSION.len() {
        marker[3 + i] = JOURNAL_SCHEMA_VERSION.as_bytes()[i];
        i += 1;
    }
    marker
};
pub(crate) const COMMIT_MAGIC: [u8; MAGIC.len()] = {
    let mut marker = MAGIC;
    let mut i = 0;
    while i < MAGIC.len() {
        marker[i] = MAGIC[MAGIC.len() - 1 - i];
        i += 1;
    }
    marker
};
pub(crate) const HEADER_LEN: usize = MAGIC.len() + 12;
pub(crate) const TRAILER_LEN: usize = COMMIT_MAGIC.len() + 12;
const CHECKSUM_CHUNK_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FrameProblem {
    Incomplete(String),
    SchemaMismatch,
    Corrupt(String),
}

impl std::fmt::Display for FrameProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Incomplete(message) | Self::Corrupt(message) => f.write_str(message),
            Self::SchemaMismatch => write!(
                f,
                "journal schema marker mismatch (supported: {JOURNAL_SCHEMA_VERSION})"
            ),
        }
    }
}

pub(crate) fn encode(body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_LEN + body.len() + TRAILER_LEN);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&(body.len() as u64).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&out).to_le_bytes());
    out.extend_from_slice(body);
    let crc = crc32fast::hash(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&((HEADER_LEN + body.len() + TRAILER_LEN) as u64).to_le_bytes());
    out.extend_from_slice(&COMMIT_MAGIC);
    out
}

/// Validate a header before its untrusted length controls any read/allocation.
pub(crate) fn frame_length(header: &[u8]) -> Result<usize, FrameProblem> {
    if let Some(index) = header
        .iter()
        .zip(MAGIC)
        .position(|(actual, expected)| *actual != expected)
    {
        let version_start = MAGIC.len() - JOURNAL_SCHEMA_VERSION.len();
        let another_version =
            index >= version_start && (header[index].is_ascii_digit() || header[index] == b'.');
        return Err(if another_version {
            FrameProblem::SchemaMismatch
        } else {
            FrameProblem::Corrupt("invalid frame marker".into())
        });
    }
    if header.len() < HEADER_LEN {
        return Err(FrameProblem::Incomplete(
            "incomplete journal frame header".into(),
        ));
    }
    let checksum_offset = MAGIC.len() + 8;
    let expected = u32::from_le_bytes(header[checksum_offset..HEADER_LEN].try_into().unwrap());
    if crc32fast::hash(&header[..checksum_offset]) != expected {
        return Err(FrameProblem::Corrupt(
            "frame header checksum mismatch".into(),
        ));
    }
    let body_length = u64::from_le_bytes(header[MAGIC.len()..checksum_offset].try_into().unwrap());
    if body_length > obzenflow_core::journal::limits::MAX_FRAME_BODY_BYTES as u64 {
        return Err(FrameProblem::Corrupt("frame byte budget exceeded".into()));
    }
    usize::try_from(body_length)
        .ok()
        .and_then(|length| length.checked_add(HEADER_LEN + TRAILER_LEN))
        .ok_or_else(|| FrameProblem::Corrupt("frame length overflow".into()))
}

pub(crate) fn trailer_length(trailer: &[u8; TRAILER_LEN]) -> Option<u64> {
    let length = u64::from_le_bytes(trailer[4..12].try_into().unwrap());
    (trailer[12..] == COMMIT_MAGIC && length >= (HEADER_LEN + TRAILER_LEN) as u64).then_some(length)
}

pub(crate) fn checksum_matches(input: &mut impl Read, length: u64) -> io::Result<bool> {
    let mut covered = input.by_ref().take(length - TRAILER_LEN as u64);
    let mut hasher = crc32fast::Hasher::new();
    let mut chunk = vec![0; CHECKSUM_CHUNK_BYTES];
    loop {
        match covered.read(&mut chunk) {
            Ok(0) => break,
            Ok(read) => hasher.update(&chunk[..read]),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    let mut trailer = [0; TRAILER_LEN];
    input.read_exact(&mut trailer)?;
    let checksum = u32::from_le_bytes(trailer[..4].try_into().unwrap());
    Ok(trailer_length(&trailer) == Some(length) && hasher.finalize() == checksum)
}

pub(crate) fn validate(bytes: &[u8]) -> Result<&[u8], FrameProblem> {
    let length = frame_length(bytes)?;
    if bytes.len() < length {
        return Err(FrameProblem::Incomplete(format!(
            "incomplete frame: expected {length} bytes, found {}",
            bytes.len()
        )));
    }
    if bytes.len() != length {
        return Err(FrameProblem::Corrupt("trailing bytes after frame".into()));
    }
    let trailer = length - TRAILER_LEN;
    if bytes[length - COMMIT_MAGIC.len()..] != COMMIT_MAGIC {
        return Err(FrameProblem::Corrupt("invalid commit trailer".into()));
    }
    if u64::from_le_bytes(bytes[trailer + 4..trailer + 12].try_into().unwrap()) != length as u64 {
        return Err(FrameProblem::Corrupt(
            "commit trailer length mismatch".into(),
        ));
    }
    if crc32fast::hash(&bytes[..trailer])
        != u32::from_le_bytes(bytes[trailer..trailer + 4].try_into().unwrap())
    {
        return Err(FrameProblem::Corrupt("frame body checksum mismatch".into()));
    }
    Ok(&bytes[HEADER_LEN..trailer])
}

#[cfg(any(test, feature = "test-support"))]
pub(crate) fn io_error(problem: FrameProblem) -> io::Error {
    match problem {
        FrameProblem::SchemaMismatch => io::Error::new(io::ErrorKind::InvalidData, format!("journal schema marker mismatch (supported: {JOURNAL_SCHEMA_VERSION}); re-record the archive")),
        FrameProblem::Incomplete(message) => io::Error::new(io::ErrorKind::UnexpectedEof, message),
        FrameProblem::Corrupt(message) => io::Error::new(io::ErrorKind::InvalidData, message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn previous_format_is_rejected_even_as_an_incomplete_tail() {
        assert_eq!(&MAGIC[3..], JOURNAL_SCHEMA_VERSION.as_bytes());
        assert!(matches!(
            frame_length(b"OJF4"),
            Err(FrameProblem::SchemaMismatch)
        ));
    }

    #[test]
    fn frame_length_damaged_marker_returns_corrupt() {
        let other = [b"OJF".as_slice(), b"21.0"].concat();
        assert!(matches!(
            frame_length(&other),
            Err(FrameProblem::SchemaMismatch)
        ));
        for damaged in [
            vec![0; HEADER_LEN],
            b"XJF".to_vec(),
            [&MAGIC[..4], &[0; 3]].concat(),
        ] {
            assert!(
                matches!(frame_length(&damaged), Err(FrameProblem::Corrupt(_))),
                "{damaged:?}"
            );
        }
        for cut in 0..MAGIC.len() {
            assert!(matches!(
                frame_length(&MAGIC[..cut]),
                Err(FrameProblem::Incomplete(_))
            ));
        }
    }

    #[test]
    fn every_truncation_remains_uncommitted_and_every_byte_is_checked() {
        let frame = encode(b"absolute values\0\n\xff");
        for end in 0..frame.len() {
            assert!(matches!(
                validate(&frame[..end]),
                Err(FrameProblem::Incomplete(_))
            ));
        }
        assert_eq!(validate(&frame).unwrap(), b"absolute values\0\n\xff");
        for index in 0..frame.len() {
            let mut corrupt = frame.clone();
            corrupt[index] ^= 1;
            assert!(
                matches!(
                    validate(&corrupt),
                    Err(FrameProblem::Corrupt(_) | FrameProblem::SchemaMismatch)
                ),
                "byte {index}"
            );
        }
    }
}
