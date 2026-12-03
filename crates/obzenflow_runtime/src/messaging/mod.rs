// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Event flow and routing components

mod delivered_record;
pub mod reader_positions;
pub mod subscription_poller;
pub mod system_subscription;
pub mod upstream_subscription;
pub mod upstream_subscription_policy;

// Re-export commonly used types
pub(crate) use delivered_record::record_descriptor;
pub use delivered_record::DeliveredRecord;
pub use reader_positions::{ReaderPositions, ReaderSample, ReaderState};
pub use subscription_poller::{PollResult, SubscriptionPoller};
pub use system_subscription::SystemSubscription;
pub use upstream_subscription::UpstreamSubscription;
