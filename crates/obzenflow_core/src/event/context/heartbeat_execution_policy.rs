// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use serde::{Deserialize, Serialize};

/// `HeartbeatExecutionPolicy` is the policy of the heartbeat of a stage in a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HeartbeatExecutionPolicy {
    /// `Active` is the policy in which the heartbeat publishes at each tick.
    Active,
    /// `Suppressed` is the policy of a replay and a rebuild, in which the stage runs no heartbeat.
    Suppressed,
    /// `DormantUntilLive` is the policy in which the heartbeat publishes nothing until the stage
    /// crosses to live in a resume.
    DormantUntilLive,
}

impl HeartbeatExecutionPolicy {
    /// `HeartbeatExecutionPolicy::label` returns the value of the `policy` label on `/metrics`.
    pub fn label(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Suppressed => "suppressed",
            Self::DormantUntilLive => "dormant_until_live",
        }
    }
}
