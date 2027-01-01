// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::JournalId;

#[test]
fn journal_id_without_prefix_parses() {
    let id = JournalId::new();

    assert_eq!(id.as_ulid().to_string().parse(), Ok(id));
    assert_eq!(id.to_string().parse(), Ok(id));
}
