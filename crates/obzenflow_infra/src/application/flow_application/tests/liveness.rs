// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use obzenflow_core::event::observability::{StageActivity, StageActivitySeconds};
use obzenflow_core::event::types::SeqNo;
use obzenflow_core::event::{EdgeLivenessState, StageLivenessState};
use obzenflow_core::metrics::{ControlSurface, ControlUnit, UnitActivity};
use obzenflow_core::{FlowId, StageId, StageKey};
use obzenflow_runtime::execution::{RuntimeExecution, RuntimeMode};
use obzenflow_runtime::metrics::instrumentation::StageInstrumentation;
use obzenflow_runtime::pipeline::{RunClock, RunJournals};
use obzenflow_runtime::stages::common::StageLivenessSnapshot;
use obzenflow_runtime::stages::{new_liveness_snapshots, HeartbeatConfig};
use obzenflow_runtime::testing::{spawn_heartbeat, HeartbeatState};
use std::collections::HashMap;
use std::time::Duration;

fn no_journals() -> JournalHealthSampler {
    JournalHealthSampler::new(
        RunJournals {
            flow_id: FlowId::new(),
            stage_journals: Vec::new(),
            system_journals: Vec::new(),
        },
        None,
    )
}

#[test]
fn infra_snapshot_live_stage_copies_liveness() {
    let stage = StageId::new();
    let snapshots = new_liveness_snapshots();
    snapshots.upsert(
        stage,
        StageLivenessSnapshot {
            stage_id: stage,
            stage_name: "live_tx".to_string(),
            heartbeat_seq: SeqNo(20),
            activity: StageActivity::Polling,
            activity_seconds: StageActivitySeconds::default(),
            handler_blocked_ms: None,
            liveness_state: StageLivenessState::Suspect,
            unit_activity: HashMap::new(),
            edges: Vec::new(),
        },
    );

    let snapshot = FlowApplication::build_infra_snapshot(
        Some(&snapshots),
        &no_journals(),
        &RunClock::default(),
    );

    assert_eq!(
        snapshot.liveness_metrics.stage_liveness_state.get(&stage),
        Some(&StageLivenessState::Suspect)
    );
    assert_eq!(
        snapshot.liveness_metrics.stage_heartbeats.get(&stage),
        Some(&20)
    );
}

fn member_snapshot(
    stage: StageId,
    name: &str,
    unit: &ControlUnit,
    activity: UnitActivity,
    open: bool,
) -> StageLivenessSnapshot {
    StageLivenessSnapshot {
        stage_id: stage,
        stage_name: name.to_string(),
        heartbeat_seq: SeqNo(4),
        activity: StageActivity::Polling,
        activity_seconds: StageActivitySeconds::default(),
        handler_blocked_ms: None,
        liveness_state: StageLivenessState::Healthy,
        unit_activity: HashMap::from([((unit.clone(), activity), open)]),
        edges: Vec::new(),
    }
}

fn merged_members(activity: UnitActivity) -> (StageId, StageId, Option<HashMap<StageId, bool>>) {
    let (map, reduce) = (StageId::new(), StageId::new());
    let unit = ControlUnit::of_fact(
        map,
        Some("digest__map"),
        &StageKey::from("digest"),
        &ControlSurface::SourcePoll,
    );
    let snapshots = new_liveness_snapshots();
    snapshots.upsert(
        map,
        member_snapshot(map, "digest__map", &unit, activity, true),
    );
    snapshots.upsert(
        reduce,
        member_snapshot(reduce, "digest__reduce", &unit, activity, false),
    );

    let snapshot = FlowApplication::build_infra_snapshot(
        Some(&snapshots),
        &no_journals(),
        &RunClock::default(),
    );
    let merged = snapshot
        .liveness_metrics
        .unit_activity
        .get(&(unit, activity))
        .cloned();
    (map, reduce, merged)
}

#[test]
fn composite_unit_member_wait_returns_one() {
    let (map, reduce, merged) = merged_members(UnitActivity::WaitingForLimiter);

    assert_eq!(merged, Some(HashMap::from([(map, true), (reduce, false)])));
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn infra_snapshot_reader_edge_exports_state() {
    let (upstream, reader) = (StageId::new(), StageId::new());
    let snapshots = new_liveness_snapshots();
    let heartbeat = spawn_heartbeat(
        reader,
        "reader".to_string(),
        Arc::new(StageInstrumentation::new()),
        snapshots.clone(),
        HeartbeatState::new(vec![upstream]),
        HeartbeatConfig {
            interval: Duration::from_secs(1),
            idle_threshold: Duration::from_secs(6),
            ..HeartbeatConfig::default()
        },
        RuntimeExecution::new(RuntimeMode::Live, None),
    );
    tokio::task::yield_now().await;
    for _ in 0..7 {
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }

    let snapshot = FlowApplication::build_infra_snapshot(
        Some(&snapshots),
        &no_journals(),
        &RunClock::default(),
    );
    drop(heartbeat);

    assert_eq!(
        snapshot
            .liveness_metrics
            .edge_liveness_state
            .get(&(upstream, reader)),
        Some(&EdgeLivenessState::Idle)
    );
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn infra_snapshot_ended_stage_exports_count() {
    let stage = StageId::new();
    let snapshots = new_liveness_snapshots();
    let heartbeat = spawn_heartbeat(
        stage,
        "authorize_payment".to_string(),
        Arc::new(StageInstrumentation::new()),
        snapshots.clone(),
        HeartbeatState::new(Vec::new()),
        HeartbeatConfig {
            interval: Duration::from_secs(1),
            ..HeartbeatConfig::default()
        },
        RuntimeExecution::new(RuntimeMode::Live, None),
    );
    tokio::task::yield_now().await;
    for _ in 0..3 {
        tokio::time::advance(Duration::from_secs(1)).await;
        tokio::task::yield_now().await;
    }
    drop(heartbeat);
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }

    let snapshot = FlowApplication::build_infra_snapshot(
        Some(&snapshots),
        &no_journals(),
        &RunClock::default(),
    );

    assert!(!snapshot
        .liveness_metrics
        .stage_liveness_state
        .contains_key(&stage));
    assert_eq!(
        snapshot.liveness_metrics.stage_heartbeats.get(&stage),
        Some(&3)
    );
}
