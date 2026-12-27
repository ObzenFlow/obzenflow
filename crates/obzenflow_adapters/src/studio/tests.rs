// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use obzenflow_core::event::journal_record::{
    ChainJournalRecord, JournalRecord, SystemJournalRecord,
};
use obzenflow_core::event::payloads::effect_payload::EffectCursor;
use obzenflow_core::event::payloads::execution_payload::{
    CircuitBreakerFact, CircuitBreakerOpenTrigger, CircuitState, ExecutionPayload, RateLimiterFact,
    RateLimiterMode, RecoveryFact, RetryStopReason, StageLifecycleFact,
};
use obzenflow_core::event::provenance::ExecutionAccounting;
use obzenflow_core::event::provenance::FlowContext;
use obzenflow_core::event::types::WriterId;
use obzenflow_core::event::{ChainEvent, ChainEventFactory, JournalEvent, SystemEvent};
use obzenflow_core::metrics::ControlSurface;
use obzenflow_core::FlowId;
use obzenflow_core::{
    id::{JournalId, SystemId},
    JournalWriterId, StageId,
};
use serde_json::{json, Value};

#[test]
fn throughput_sse_matches_prometheus_retained_value() {
    use crate::monitoring::{projections::PrometheusProjection, MetricsReadModel};
    use obzenflow_core::event::context::StageType;
    use obzenflow_core::event::observability::{
        CaptureReason, CaptureScope, CaptureSeq, CaptureStamp,
    };
    use obzenflow_core::metrics::{
        AppMetricsSnapshot, MetricsSnapshotExporter, StageMetadata, ThroughputMeasurement,
    };
    let stage = StageId::new();
    let other = StageId::new();
    let flow = FlowId::new();
    let measurement = |seq, rate| ThroughputMeasurement {
        capture: CaptureStamp {
            capture_scope: CaptureScope {
                flow_id: flow,
                resume_generation: Default::default(),
            },
            observer: SystemId::new().into(),
            capture_seq: CaptureSeq(seq),
            capture_reason: CaptureReason::Periodic,
            observed_at_ms: 1000,
        },
        event_delta: 21,
        elapsed: obzenflow_core::time::MetricsDuration::from_millis(500),
        events_per_second: rate,
    };
    let model = Arc::new(MetricsReadModel::default());
    let mut snapshot = AppMetricsSnapshot::default();
    for stage in [stage, other] {
        snapshot.stage_metadata.insert(
            stage,
            StageMetadata {
                name: stage.to_string(),
                stage_type: StageType::Transform,
                reference_mode: None,
                flow_name: "rates".into(),
                flow_id: Some(flow),
            },
        );
    }
    snapshot.observation_export_interval = Some(std::time::Duration::from_millis(250));
    model.publish_app_snapshot(snapshot.clone());
    assert!(!PrometheusProjection::new()
        .render(&model.snapshot())
        .unwrap()
        .contains("obzenflow_throughput_events_per_second"));
    let retained = measurement(7, 42.0);
    snapshot.throughput.stages.insert(stage, retained.clone());
    snapshot
        .throughput
        .stages
        .insert(other, measurement(8, 18.0));
    snapshot.throughput.flow_input = Some(retained.clone());
    model.publish_app_snapshot(snapshot.clone());
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap()
    .with_throughput(model.clone());
    let frames = projection.current_measurements();
    assert_eq!(frames.len(), 1);
    let frame = &frames[0];
    assert_eq!(frame.event.as_deref(), Some("throughput_update"));
    assert!(frame.id.is_none());
    let value: Value = serde_json::from_str(&frame.data).unwrap();
    assert!(value.get("capture").is_none() && value.get("revision").is_none());
    assert_eq!(
        value["flow_input"],
        serde_json::to_value(&retained).unwrap()
    );
    assert_eq!(value["flow_input"]["elapsed"], 500_000_000);
    assert!(projection.current_measurements().is_empty());
    let prometheus = PrometheusProjection::new()
        .render(&model.snapshot())
        .unwrap();
    assert!(prometheus.lines().any(|line| line
        .starts_with("obzenflow_throughput_events_per_second{")
        && line.contains("scope=\"stage\"")
        && line.contains(&stage.to_string())
        && line.ends_with(" 42")));
    assert!(prometheus.lines().any(|line| line
        .starts_with("obzenflow_throughput_events_per_second{")
        && line.contains("scope=\"flow_input\"")
        && line.ends_with(" 42")));
    assert!(prometheus.lines().any(|line| line
        .starts_with("obzenflow_observation_export_interval_seconds{")
        && line.contains(&flow.to_string())
        && line.ends_with(" 0.25")));
    assert!(!prometheus.contains("capture_seq=") && !prometheus.contains("observed_at_ms="));
    snapshot
        .throughput
        .stages
        .insert(other, measurement(9, 0.0));
    model.publish_app_snapshot(snapshot);
    let frame = projection.current_measurements().pop().unwrap();
    let value: Value = serde_json::from_str(&frame.data).unwrap();
    let retained_stage = value["stages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["stage_id"] == stage.to_string())
        .unwrap();
    assert_eq!(
        retained_stage["measurement"],
        serde_json::to_value(retained).unwrap()
    );
    let mut reconnect = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap()
    .with_throughput(model);
    assert_eq!(reconnect.current_measurements(), vec![frame]);
}

// Projection tests start after an archive reader has admitted the record.
fn stored_record<T: JournalEvent>(writer: JournalWriterId, event: T) -> JournalRecord<T::Payload> {
    use obzenflow_core::journal::{JournalError, JournalReader, JournalStorageReader};

    struct Stored<T: JournalEvent>(Option<JournalRecord<T::Payload>>);
    #[async_trait::async_trait]
    impl<T: JournalEvent> JournalStorageReader<T> for Stored<T> {
        async fn storage_next(
            &mut self,
        ) -> Result<Option<JournalRecord<T::Payload>>, JournalError> {
            Ok(self.0.take())
        }
        fn storage_position(&self) -> u64 {
            u64::from(self.0.is_none())
        }
    }
    let mut reader = Stored::<T>(Some(JournalRecord::new(writer, event)));
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(reader.next())
        .unwrap()
        .unwrap()
}

fn fact(event: SystemPayload) -> SystemJournalRecord {
    stored_record(
        JournalWriterId::from(JournalId::new()),
        SystemEvent::new(WriterId::from(SystemId::new()), event),
    )
}

fn execution(stage: StageId, payload: ExecutionPayload) -> ChainJournalRecord {
    stored_record(
        JournalWriterId::from(JournalId::new()),
        ChainEventFactory::execution_event(stage.into(), payload).with_flow_context(FlowContext {
            flow_name: "demo".into(),
            flow_id: "flow".into(),
            ..FlowContext::new("worker", stage)
        }),
    )
}

fn middleware_fact(stage: StageId, revision: u64, payload: ExecutionPayload) -> ChainJournalRecord {
    let mut record = execution(stage, payload);
    let coordinate = record.causal_coordinate();
    record
        .envelope
        .provenance
        .journal
        .vector_clock
        .clocks
        .insert(coordinate, revision);
    record.envelope.provenance.journal.previous = Some(obzenflow_core::event::JournalCommitRef {
        run_id: record.envelope.provenance.journal.run_id,
        journal_writer_id: record.envelope.provenance.journal.journal_writer_id,
        sequence: revision - 1,
        event_id: EventId::new(),
    });
    // This fixture starts after archive admission; restore the capability using
    // the ordinary reader, exactly as stored_record does.
    admit_record(record)
}

fn admit_record(record: ChainJournalRecord) -> ChainJournalRecord {
    use obzenflow_core::journal::{JournalError, JournalReader, JournalStorageReader};
    struct Stored(Option<ChainJournalRecord>);
    #[async_trait::async_trait]
    impl JournalStorageReader<ChainEvent> for Stored {
        async fn storage_next(&mut self) -> Result<Option<ChainJournalRecord>, JournalError> {
            Ok(self.0.take())
        }
        fn storage_position(&self) -> u64 {
            u64::from(self.0.is_none())
        }
    }
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(Stored(Some(record)).next())
        .unwrap()
        .unwrap()
}

#[test]
fn middleware_rebuild_and_live_projection_use_supplied_time_and_preserve_revisions() {
    let stage = StageId::new();
    let envelope = middleware_fact(
        stage,
        7,
        ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
            unit: "worker".into(),
            surface: ControlSurface::SourcePoll,
            mode_from: RateLimiterMode::Normal,
            mode_to: RateLimiterMode::Limiting,
            limit_rate: 10.0,
        }),
    );
    let mut rebuilt = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    let mut live = rebuilt.clone();
    rebuilt.rebuild(&envelope.clone().into());
    let frames = live.project(&envelope.clone().into(), 123);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("middleware_lifecycle"));
    assert_eq!(
        frames[0].id.as_deref(),
        Some(envelope.envelope.provenance.event.id.to_string().as_str())
    );
    let snapshot = rebuilt.middleware_snapshot(456).unwrap();
    assert_eq!(snapshot, live.middleware_snapshot(456).unwrap());
    assert!(snapshot.id.is_none());
    assert_eq!(
        serde_json::from_str::<Value>(&snapshot.data).unwrap(),
        json!({
            "timestamp_ms": 456, "flow_id": "flow", "flow_name": "demo", "vector_clock": envelope.envelope.provenance.journal.vector_clock,
            "middleware": [{"stage_id": stage.to_string(), "stage_name": "worker", "unit": "worker", "surface": "source_poll", "effect_type": "", "rate_limiter": {"mode": "limiting", "revision": 7, "state_updated_at_ms": envelope.envelope.provenance.event.processing.event_time}}]
        })
    );
    let running = fact(SystemPayload::PipelineLifecycle(
        PipelineLifecycleEvent::Running {
            stage_count: Some(1),
        },
    ));
    let frames = live.project(&running.clone().into(), 789);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0].event.as_deref(), Some("flow_lifecycle"));
    assert_eq!(
        frames[1].event.as_deref(),
        Some("middleware_state_snapshot")
    );
    assert!(frames[1].id.is_none());
    assert_eq!(
        serde_json::from_str::<Value>(&frames[1].data).unwrap()["timestamp_ms"],
        789
    );
}

#[derive(Debug, Default)]
struct CountedObservations(std::sync::atomic::AtomicUsize);

impl ObservationSource for CountedObservations {
    fn active_scope(&self) -> Option<obzenflow_core::event::observability::CaptureScope> {
        None
    }

    fn snapshot(&self) -> Vec<ObservabilityContext> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Vec::new()
    }
}

#[test]
fn live_observations_read_once_per_snapshot() {
    let stage = StageId::new();
    let source = Arc::new(CountedObservations::default());
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap()
    .with_observations(source.clone());
    projection.rebuild_deferred(
        &middleware_fact(
            stage,
            7,
            ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                mode_from: RateLimiterMode::Normal,
                mode_to: RateLimiterMode::Limiting,
                limit_rate: 10.0,
            }),
        )
        .into(),
    );
    assert!(projection.current_measurements().is_empty());
    projection.project_deferred(
        &fact(SystemPayload::PipelineLifecycle(
            PipelineLifecycleEvent::Running {
                stage_count: Some(1),
            },
        ))
        .into(),
    );
    assert_eq!(
        projection.current_measurements()[0].event.as_deref(),
        Some("middleware_state_snapshot")
    );
    assert!(projection.current_measurements().is_empty());

    assert_eq!(source.0.load(std::sync::atomic::Ordering::Relaxed), 1);
}

#[test]
fn stage_bootstrap_retains_terminal_accounting_after_an_empty_duplicate() {
    let stage = StageId::new();
    let metrics = serde_json::to_value(ExecutionAccounting {
        events_processed_total: 100,
        events_emitted_total: 99,
        errors_total: 1,
        ..Default::default()
    })
    .unwrap();
    let enriched = execution(
        stage,
        ExecutionPayload::StageLifecycle(StageLifecycleFact::Completed {
            stage_id: stage,
            accounting: Some(serde_json::from_value(metrics.clone()).unwrap()),
        }),
    );
    let duplicate = execution(
        stage,
        ExecutionPayload::StageLifecycle(StageLifecycleFact::Completed {
            stage_id: stage,
            accounting: None,
        }),
    );
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    projection.rebuild(&enriched.clone().into());
    projection.rebuild(&duplicate.clone().into());
    let snapshots = projection.snapshots();
    assert_eq!(snapshots.len(), 1);
    assert!(snapshots[0].id.is_none());
    let payload: Value = serde_json::from_str(&snapshots[0].data).unwrap();
    assert_eq!(
        payload["timestamp_ms"],
        enriched.envelope.provenance.event.processing.event_time
    );
    assert_eq!(payload["accounting"], metrics);
}

fn payload(frame: &SseFrame) -> Value {
    serde_json::from_str(&frame.data).unwrap()
}

#[test]
fn composite_breaker_facts_from_two_members_are_one_row() {
    let (map, reduce) = (StageId::new(), StageId::new());
    let member_record = |stage: StageId, name: &str, event_time: u64, payload: ExecutionPayload| {
        let mut event = ChainEventFactory::execution_event(stage.into(), payload)
            .with_flow_context(FlowContext {
                flow_name: "demo".into(),
                flow_id: "flow".into(),
                ..FlowContext::new(name, stage)
            });
        event.processing.event_time = event_time;
        stored_record(JournalWriterId::from(JournalId::new()), event)
    };
    let running = |stage: StageId, name: &str| {
        member_record(
            stage,
            name,
            1,
            ExecutionPayload::StageLifecycle(StageLifecycleFact::Running { stage_id: stage }),
        )
    };
    let chat = ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Transform,
        &"obzenflow.ai.chat_completion".into(),
    );
    let opened = member_record(
        map,
        "digest__map",
        10,
        ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Opened {
            unit: "digest".into(),
            surface: chat.clone(),
            cooldown_ms: 5_000,
            error_rate: 1.0,
            failure_count: 1,
            trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
            observed_calls: 1,
            slow_call_rate: None,
            slow_call_count: None,
            last_error: None,
        }),
    );
    let closed = member_record(
        reduce,
        "digest__reduce",
        20,
        ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Closed {
            unit: "digest".into(),
            surface: chat.clone(),
            success_count: 1,
            recovery_duration_ms: 10,
        }),
    );
    let mut live = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        [ControlUnit::new(
            obzenflow_core::metrics::ControlUnitOwner::Composite("digest".into()),
            chat.clone(),
        )]
        .into(),
    )
    .unwrap();

    live.project(&running(map, "digest__map").into(), 1);
    live.project(&running(reduce, "digest__reduce").into(), 1);
    let frames = live.project(&opened.into(), 100);
    let opening = payload(&frames[0]);
    assert_eq!(opening["unit"], "digest");
    assert_eq!(opening["surface"], "effect");
    assert_eq!(opening["effect_type"], "obzenflow.ai.chat_completion");
    assert_eq!(opening["stage_id"], map.to_string());
    assert_eq!(opening["state_to"], "open");

    let frames = live.project(&closed.into(), 200);
    let closing = payload(&frames[0]);
    assert_eq!(closing["unit"], "digest");
    assert_eq!(closing["stage_id"], reduce.to_string());
    assert_eq!(
        closing["state_from"], "open",
        "the reduce member continues the state the map member left"
    );

    let snapshot = payload(&live.middleware_snapshot(300).unwrap());
    let rows = snapshot["middleware"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "one row per policy, whichever member wrote");
    assert_eq!(rows[0]["unit"], "digest");
    assert_eq!(rows[0]["stage_id"], reduce.to_string());
    assert_eq!(rows[0]["stage_name"], "digest__reduce");
    assert_eq!(rows[0]["surface"], "effect");
    assert_eq!(rows[0]["effect_type"], "obzenflow.ai.chat_completion");
    assert_eq!(rows[0]["circuit_breaker"]["state"], "closed");
    assert!(rows[0]["circuit_breaker"]
        .get("requests_processed")
        .is_none());
}

#[test]
fn state_row_clock_stepped_back_replaces() {
    let stage = StageId::new();
    let surface = ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Transform,
        &"payment.authorize".into(),
    );
    let fact_at = |revision: u64, event_time: u64, payload: CircuitBreakerFact| {
        let mut record =
            middleware_fact(stage, revision, ExecutionPayload::CircuitBreaker(payload));
        record.envelope.provenance.event.processing.event_time = event_time;
        record
    };
    let opened = fact_at(
        10,
        1_000_500,
        CircuitBreakerFact::Opened {
            unit: "worker".into(),
            surface: surface.clone(),
            cooldown_ms: 5_000,
            error_rate: 1.0,
            failure_count: 1,
            trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
            observed_calls: 1,
            slow_call_rate: None,
            slow_call_count: None,
            last_error: None,
        },
    );
    let closed = fact_at(
        11,
        998_500,
        CircuitBreakerFact::Closed {
            unit: "worker".into(),
            surface,
            success_count: 1,
            recovery_duration_ms: 10,
        },
    );
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    projection.project(&opened.into(), 1);
    projection.project(&closed.into(), 2);

    let snapshot = payload(&projection.middleware_snapshot(3).unwrap());
    assert_eq!(
        snapshot["middleware"][0]["circuit_breaker"],
        json!({"state": "closed", "revision": 11, "state_updated_at_ms": 998_500})
    );
}

#[test]
fn every_stage_message_has_the_same_payload_live_and_in_a_snapshot() {
    let stage = StageId::new();
    let cases = [
        (
            StageLifecycleFact::Running { stage_id: stage },
            json!({"event_type": "stage_running"}),
        ),
        (
            StageLifecycleFact::Draining {
                stage_id: stage,
                reason: None,
                accounting: None,
            },
            json!({"event_type": "stage_draining"}),
        ),
        (
            StageLifecycleFact::Drained {
                stage_id: stage,
                events_processed: None,
            },
            json!({"event_type": "stage_drained"}),
        ),
        (
            StageLifecycleFact::Completed {
                stage_id: stage,
                accounting: None,
            },
            json!({"event_type": "stage_completed"}),
        ),
        (
            StageLifecycleFact::Cancelled {
                stage_id: stage,
                reason: "requested".into(),
                accounting: None,
            },
            json!({"event_type": "stage_cancelled", "reason": "requested"}),
        ),
        (
            StageLifecycleFact::Failed {
                stage_id: stage,
                error: "failed".into(),
                recoverable: Some(false),
                accounting: None,
                causal_event_id: Some(EventId::new()),
            },
            json!({"event_type": "stage_failed", "error": "failed", "recoverable": false}),
        ),
    ];
    for (event, mut expected) in cases {
        let envelope = execution(stage, ExecutionPayload::StageLifecycle(event));
        let mut projection = StudioProjection::new(
            vec![],
            ContractBoundaryAliases::default(),
            Default::default(),
        )
        .unwrap();
        let live = projection.project(&envelope.clone().into(), 123).remove(0);
        expected["system_event_type"] = json!("stage_lifecycle");
        expected["stage_id"] = json!(stage.to_string());
        expected["timestamp_ms"] = json!(envelope.envelope.provenance.event.processing.event_time);
        expected["vector_clock"] = json!(envelope.envelope.provenance.journal.vector_clock);
        expected["commitment"] = json!(
            obzenflow_core::event::JournalClock::from_record(&envelope)
                .unwrap()
                .reference
        );
        assert_eq!(payload(&live), expected);
        assert_eq!(live.event.as_deref(), Some("stage_lifecycle"));
        assert_eq!(
            live.id,
            Some(envelope.envelope.provenance.event.id.to_string())
        );

        let mut rebuilt = StudioProjection::new(
            vec![],
            ContractBoundaryAliases::default(),
            Default::default(),
        )
        .unwrap();
        rebuilt.rebuild(&envelope.clone().into());
        let snapshot = rebuilt.snapshots().remove(0);
        assert_eq!(payload(&snapshot), expected);
        assert_eq!(snapshot.event, live.event);
        assert!(snapshot.id.is_none());
    }
}

#[test]
fn snapshot_completed_run_returns_pipeline_facts() {
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    for event in [
        json!({"pipeline_event": "ready_for_run"}),
        json!({"pipeline_event": "starting"}),
        json!({"pipeline_event": "running", "stage_count": 2}),
        json!({"pipeline_event": "completed", "duration_ms": 50_000, "metrics": {"events_in_total": 3, "events_out_total": 2, "errors_total": 0}}),
        json!({"pipeline_event": "drained"}),
    ] {
        let record = fact(SystemPayload::PipelineLifecycle(
            serde_json::from_value(event).unwrap(),
        ));
        projection.rebuild(&record.into());
    }
    let flow: Vec<Value> = projection
        .snapshots()
        .iter()
        .map(payload)
        .filter(|payload| payload["system_event_type"] == "pipeline_lifecycle")
        .collect();
    let events: Vec<&str> = flow
        .iter()
        .filter_map(|payload| payload["event_type"].as_str())
        .collect();
    assert_eq!(
        events,
        [
            "flow_ready_for_run",
            "flow_starting",
            "flow_running",
            "flow_completed",
            "flow_drained"
        ]
    );
    assert_eq!(flow[3]["duration_ms"], 50_000);
}

#[test]
fn flow_replay_and_metrics_messages_preserve_the_studio_wire_vocabulary() {
    // Each pair is a journal event followed by the JSON Studio should receive.
    let flow_cases = [
        (
            json!({"pipeline_event": "starting"}),
            json!({"event_type": "flow_starting"}),
        ),
        (
            json!({"pipeline_event": "ready_for_run"}),
            json!({"event_type": "flow_ready_for_run"}),
        ),
        (
            json!({"pipeline_event": "running", "stage_count": 2}),
            json!({"event_type": "flow_running", "stage_count": 2}),
        ),
        (
            json!({"pipeline_event": "stop_admitted", "admission": {"mode": "graceful", "timeout_ms": 500}}),
            json!({"event_type": "flow_stop_admitted", "admission": {"mode": "graceful", "timeout_ms": 500}}),
        ),
        (
            json!({"pipeline_event": "not_started"}),
            json!({"event_type": "flow_not_started"}),
        ),
        (
            json!({"pipeline_event": "draining", "metrics": {"events_in_total": 3, "events_out_total": 2, "errors_total": 1}}),
            json!({"event_type": "flow_draining", "metrics": {"events_in_total": 3, "events_out_total": 2, "errors_total": 1}}),
        ),
        (
            json!({"pipeline_event": "all_stages_completed"}),
            json!({"event_type": "flow_stages_completed"}),
        ),
        (
            json!({"pipeline_event": "drained"}),
            json!({"event_type": "flow_drained"}),
        ),
        (
            json!({"pipeline_event": "completed", "duration_ms": 10, "metrics": {"events_in_total": 3, "events_out_total": 2, "errors_total": 1}}),
            json!({"event_type": "flow_completed", "duration_ms": 10, "metrics": {"events_in_total": 3, "events_out_total": 2, "errors_total": 1}}),
        ),
        (
            json!({"pipeline_event": "failed", "reason": "missing input", "duration_ms": 10, "failure_cause": {"violation_type": "other", "details": "missing"}}),
            json!({"event_type": "flow_failed", "reason": "missing input", "duration_ms": 10, "failure_cause": {"violation_type": "other", "details": "missing"}}),
        ),
        (
            json!({"pipeline_event": "cancelled", "reason": "requested", "duration_ms": 10}),
            json!({"event_type": "flow_cancelled", "reason": "requested", "duration_ms": 10}),
        ),
    ];
    for (journal, expected) in flow_cases {
        assert_fact_payload(
            fact(SystemPayload::PipelineLifecycle(
                serde_json::from_value(journal).unwrap(),
            )),
            "flow_lifecycle",
            Some("pipeline_lifecycle"),
            expected,
        );
    }

    let replay_cases = [
        (
            json!({"replay_event": "started", "archive_path": "/archive", "archive_flow_id": "archived", "archive_status": "completed", "archive_status_derivation": {"terminal_events_found": 1, "chosen": "completed"}, "allow_incomplete": false, "source_stages": ["input"]}),
            json!({"event_type": "replay_started", "archive_path": "/archive", "archive_flow_id": "archived", "archive_status": "completed", "archive_status_derivation": {"terminal_events_found": 1, "chosen": "completed"}, "allow_incomplete": false, "source_stages": ["input"]}),
        ),
        (
            json!({"replay_event": "completed", "replayed_count": 3, "skipped_count": 0, "duration_ms": 10}),
            json!({"event_type": "replay_completed", "replayed_count": 3, "skipped_count": 0, "duration_ms": 10}),
        ),
        (
            json!({"replay_event": "resumed_live", "archive_flow_id": "archived", "replayed_count": 3, "generation": 1}),
            json!({"event_type": "resumed_live", "archive_flow_id": "archived", "replayed_count": 3, "generation": 1}),
        ),
    ];
    for (journal, mut expected) in replay_cases {
        let stage = StageId::new();
        let envelope = execution(
            stage,
            ExecutionPayload::ReplayLifecycle(serde_json::from_value(journal).unwrap()),
        );
        expected["stage_id"] = json!(stage.to_string());
        assert_fact_payload(
            envelope,
            "replay_lifecycle",
            Some("replay_lifecycle"),
            expected,
        );
    }

    use obzenflow_core::event::MetricsCoordinationEvent;
    for (event, name) in [
        (MetricsCoordinationEvent::Ready, "metrics_ready"),
        (
            MetricsCoordinationEvent::DrainRequested,
            "metrics_drain_requested",
        ),
        (MetricsCoordinationEvent::Drained, "metrics_drained"),
        (MetricsCoordinationEvent::Shutdown, "metrics_shutdown"),
    ] {
        assert_fact_payload(
            fact(SystemPayload::MetricsCoordination(event)),
            "metrics_coordination",
            Some("metrics_coordination"),
            json!({"event_type": name}),
        );
    }
    let watermark = obzenflow_core::event::vector_clock::VectorClock::new();
    let envelope = fact(SystemPayload::MetricsCoordination(
        MetricsCoordinationEvent::Exported {
            watermark: watermark.clone(),
        },
    ));
    let expected = json!({"export_id": envelope.envelope.provenance.event.id.to_string(), "watermark": watermark});
    assert_fact_payload(envelope, "metrics_watermark", None, expected);
}

fn assert_fact_payload(
    envelope: impl Into<RunRecordData>,
    name: &str,
    family: Option<&str>,
    mut expected: Value,
) {
    let envelope = envelope.into();
    let (timestamp, clock, commitment, id) = match &envelope {
        RunRecordData::Chain(record) => (
            record.envelope.provenance.event.processing.event_time,
            &record.envelope.provenance.journal.vector_clock,
            obzenflow_core::event::JournalClock::from_record(record)
                .unwrap()
                .reference,
            *record.id(),
        ),
        RunRecordData::System(record) => (
            record.envelope.provenance.event.timestamp,
            &record.envelope.provenance.journal.vector_clock,
            obzenflow_core::event::JournalClock::from_record(record)
                .unwrap()
                .reference,
            *record.id(),
        ),
    };
    if let Some(family) = family {
        expected["system_event_type"] = json!(family);
    }
    expected["timestamp_ms"] = json!(timestamp);
    expected["vector_clock"] = json!(clock);
    expected["commitment"] = json!(commitment);
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    let frames = projection.project(&envelope, 123);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some(name));
    assert_eq!(frames[0].id, Some(id.to_string()));
    assert_eq!(payload(&frames[0]), expected);
}

#[test]
fn discarded_commands_remain_visible_as_journal_backed_studio_facts() {
    use obzenflow_core::event::CommandDiscardDisposition;
    for (command, disposition, error, label) in [
        (
            "Ready",
            CommandDiscardDisposition::ObsoleteControl,
            None,
            "obsolete_control",
        ),
        (
            "Error",
            CommandDiscardDisposition::UnexpectedError,
            Some("late failure"),
            "unexpected_error",
        ),
    ] {
        let stage_id = StageId::new();
        let envelope = stored_record(
            JournalWriterId::from(JournalId::new()),
            ChainEventFactory::execution_event(
                WriterId::from(stage_id),
                ExecutionPayload::SupervisorCommandDiscarded {
                    supervisor: "transform_orders".into(),
                    terminal_state: "Drained".into(),
                    command: command.into(),
                    disposition,
                    error: error.map(str::to_owned),
                },
            )
            .with_flow_context(FlowContext::new("transform_orders", stage_id)),
        );
        let mut expected = json!({
            "stage_id": stage_id.to_string(),
            "supervisor": "transform_orders",
            "terminal_state": "Drained",
            "command": command,
            "disposition": label,
        });
        if let Some(error) = error {
            expected["error"] = json!(error);
        }
        assert_fact_payload(
            envelope,
            "supervisor_command_discarded",
            Some("supervisor_command_discarded"),
            expected,
        );
    }
}

#[test]
fn supervisor_registration_preserves_writer_identity_in_studio() {
    use obzenflow_core::event::payloads::supervisor_descriptor::{
        SupervisionMode, SupervisorDescriptor, SupervisorKind,
    };
    let writer = WriterId::from(obzenflow_core::SystemId::new());
    let descriptor = SupervisorDescriptor {
        name: "metrics_aggregator".into(),
        kind: SupervisorKind::MetricsAggregator,
        supervision: SupervisionMode::SelfSupervised,
    };
    let expected = json!({"writer_id": writer, "descriptor": descriptor});
    let envelope = stored_record(
        JournalWriterId::from(JournalId::new()),
        SystemEvent::new(writer, SystemPayload::SupervisorRegistered { descriptor }),
    );
    assert_fact_payload(
        envelope,
        "supervisor_registered",
        Some("supervisor_registered"),
        expected,
    );
}

#[test]
fn middleware_transitions_and_snapshots_survive_every_replay_to_live_boundary() {
    use obzenflow_core::event::observability::*;
    let stage = StageId::new();
    let capture_scope = CaptureScope {
        flow_id: FlowId::new(),
        resume_generation: Default::default(),
    };
    let factual = |revision, middleware| middleware_fact(stage, revision, middleware);
    let summary = |requests_processed| ObservationRecord::CircuitBreakerSummary {
        unit: "worker".into(),
        surface: ControlSurface::SourcePoll,
        window_duration_s: 5,
        requests_processed,
        requests_rejected: 2,
        observed_state: CircuitState::Closed,
        rejection_rate: 0.1,
    };
    let tape = vec![
        factual(
            7,
            ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Opened {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                cooldown_ms: 5_000,
                error_rate: 0.5,
                failure_count: 2,
                trigger: CircuitBreakerOpenTrigger::FailureRate,
                observed_calls: 4,
                slow_call_rate: Some(0.25),
                slow_call_count: Some(1),
                last_error: Some("timeout".into()),
            }),
        ),
        factual(
            8,
            ExecutionPayload::CircuitBreaker(CircuitBreakerFact::HalfOpen {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                test_request_count: 1,
            }),
        ),
        factual(
            9,
            ExecutionPayload::CircuitBreaker(CircuitBreakerFact::Closed {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                success_count: 1,
                recovery_duration_ms: 250,
            }),
        ),
        factual(
            7,
            ExecutionPayload::RateLimiter(RateLimiterFact::ModeChange {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                mode_from: RateLimiterMode::Normal,
                mode_to: RateLimiterMode::Limiting,
                limit_rate: 10.0,
            }),
        ),
        factual(
            8,
            ExecutionPayload::RateLimiter(RateLimiterFact::ConfigChanged {
                unit: "worker".into(),
                surface: ControlSurface::SourcePoll,
                old_rate: 10.0,
                new_rate: 20.0,
            }),
        ),
    ];
    let empty = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    let apply = |view: &mut StudioProjection, record: &ChainJournalRecord| {
        view.project(&record.clone().into(), 123)
    };
    let mut live = empty.clone();
    let mut frames = Vec::new();
    let mut snapshots = Vec::new();
    for record in &tape {
        frames.push(apply(&mut live, record));
        snapshots.push(live.middleware_snapshot(456));
    }
    assert!(payload(&frames[0][0]).get("state_from").is_none());
    assert_eq!(payload(&frames[0][0])["state_to"], "open");
    assert_eq!(payload(&frames[0][0])["context"]["cooldown_ms"], 5_000);
    assert_eq!(
        payload(snapshots[0].as_ref().unwrap())["middleware"][0]["circuit_breaker"]["state"],
        "open"
    );
    assert_eq!(payload(&frames[1][0])["state_from"], "open");
    assert_eq!(payload(&frames[2][0])["state_from"], "half_open");
    let final_snapshot = payload(snapshots.last().unwrap().as_ref().unwrap());
    let cb = &final_snapshot["middleware"][0]["circuit_breaker"];
    assert_eq!(cb["state"], "closed");
    assert_eq!(cb["revision"], 9);
    assert!(cb.get("totals_observed_at_ms").is_none());
    let rl = &final_snapshot["middleware"][0]["rate_limiter"];
    assert_eq!(rl["mode"], "limiting");
    assert_eq!(rl["revision"], 7);
    assert!(rl.get("utilization_pct").is_none() && rl.get("window_observed_at_ms").is_none());
    assert_eq!(final_snapshot["middleware"][0]["surface"], "source_poll");
    assert_eq!(final_snapshot["middleware"][0]["effect_type"], "");
    for boundary in 0..=tape.len() {
        let mut resumed = empty.clone();
        for (index, record) in tape.iter().enumerate() {
            if index < boundary {
                resumed.rebuild(&record.clone().into());
            } else {
                assert_eq!(
                    apply(&mut resumed, record),
                    frames[index],
                    "boundary {boundary}, update {index}"
                );
            }
            assert_eq!(
                resumed.middleware_snapshot(456),
                snapshots[index],
                "boundary {boundary}, update {index}"
            );
        }
    }
    assert_eq!(
        payload(live.middleware_snapshot(456).as_ref().unwrap()),
        final_snapshot
    );
    let mut carrier = factual(
        10,
        ExecutionPayload::CircuitBreaker(CircuitBreakerFact::HalfOpen {
            unit: "worker".into(),
            surface: ControlSurface::SourcePoll,
            test_request_count: 1,
        }),
    );
    let mut stale = ObservabilityContext::new(CaptureStamp {
        capture_scope,
        observer: stage.into(),
        capture_seq: CaptureSeq(1),
        capture_reason: CaptureReason::Periodic,
        observed_at_ms: 1,
    });
    stale.records.push(summary(999));
    carrier.envelope.observability = Some(stale);
    let carrier = Box::new(admit_record(carrier));
    let frames = live.project(&(*carrier).clone().into(), 789);
    assert_eq!(
        frames.len(),
        1,
        "stale attachment does not suppress its carrier fact"
    );
    assert_eq!(payload(&frames[0])["revision"], 10);
    assert_eq!(frames[0].id, Some(carrier.id().to_string()));
    let snapshot = payload(live.middleware_snapshot(789).as_ref().unwrap());
    let cb = &snapshot["middleware"][0]["circuit_breaker"];
    assert_eq!(cb["state"], "half_open");
    assert_eq!(cb["revision"], 10);
    assert!(cb.get("requests_processed").is_none());
}

#[test]
fn delayed_fact_projected_emits_wait_started() {
    let stage = StageId::new();
    let envelope = middleware_fact(
        stage,
        3,
        ExecutionPayload::RateLimiter(RateLimiterFact::Delayed {
            unit: "worker".into(),
            surface: ControlSurface::of_call(
                obzenflow_core::event::context::StageType::Transform,
                &"payment.authorize".into(),
            ),
            delay_ms: 830,
            current_rate: 1.2,
            limit_rate: 1.0,
        }),
    );
    let mut projection = StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap();
    let frames = projection.project(&envelope.clone().into(), 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("middleware_lifecycle"));
    assert_eq!(
        frames[0].id.as_deref(),
        Some(envelope.envelope.provenance.event.id.to_string().as_str())
    );
    let body = payload(&frames[0]);
    assert_eq!(body["middleware"], "rate_limiter");
    assert_eq!(body["event_type"], "wait_started");
    assert_eq!(body["unit"], "worker");
    assert_eq!(body["surface"], "effect");
    assert_eq!(body["effect_type"], "payment.authorize");
    assert_eq!(body["delay_ms"], 830);
    assert_eq!(body["limit_rate"], 1.0);
}

fn empty_projection() -> StudioProjection {
    StudioProjection::new(
        vec![],
        ContractBoundaryAliases::default(),
        Default::default(),
    )
    .unwrap()
}

fn stage_record(stage: StageId, event: ChainEvent) -> ChainJournalRecord {
    stored_record(
        JournalWriterId::from(JournalId::new()),
        event.with_flow_context(FlowContext {
            flow_name: "demo".into(),
            flow_id: "flow".into(),
            ..FlowContext::new("worker", stage)
        }),
    )
}

fn transition(
    from_state: obzenflow_core::event::payloads::supervisor_transition::SupervisorStateName,
    event: obzenflow_core::event::payloads::supervisor_transition::SupervisorEventName,
    to_state: obzenflow_core::event::payloads::supervisor_transition::SupervisorStateName,
) -> ExecutionPayload {
    ExecutionPayload::SupervisorTransition(
        obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact {
            from_state,
            event,
            to_state,
        },
    )
}

fn retry_scheduled(stage: StageId) -> ChainJournalRecord {
    recovery(
        stage,
        RecoveryFact::RetryScheduled {
            cursor: EffectCursor::new("flow", "worker", 1, 0),
            next_attempt: 2,
            delay_ms: 250,
        },
    )
}

fn recovery(stage: StageId, fact: RecoveryFact) -> ChainJournalRecord {
    let mut event =
        ChainEventFactory::execution_event(stage.into(), ExecutionPayload::Recovery(fact));
    event.recovery_unit = Some(ControlSurface::of_call(
        obzenflow_core::event::context::StageType::Transform,
        &"payment.authorize".into(),
    ));
    stage_record(stage, event)
}

#[test]
fn phase_fact_projected_emits_stage_phase() {
    use obzenflow_core::event::payloads::execution_payload::JoinPhaseFact;
    let stage = StageId::new();
    let envelope = execution(
        stage,
        ExecutionPayload::JoinPhase(JoinPhaseFact::LiveEntered {
            generation: 1,
            ended_by: vec!["customers".into()],
        }),
    );
    let frames = empty_projection().project(&envelope.into(), 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("stage_phase"));
    let body = payload(&frames[0]);
    assert_eq!(body["stage_id"], stage.to_string());
    assert_eq!(body["phase"], "live_entered");
    assert_eq!(body["generation"], 1);
    assert_eq!(body["ended_by"], json!(["customers"]));
}

#[test]
fn catch_up_marker_projected_emits_stage_phase() {
    let stage = StageId::new();
    let envelope = stage_record(
        stage,
        ChainEventFactory::catch_up_complete_event(
            stage.into(),
            obzenflow_core::ReaderGeneration(2),
            "worker".into(),
        ),
    );
    let frames = empty_projection().project(&envelope.into(), 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("stage_phase"));
    let body = payload(&frames[0]);
    assert_eq!(body["stage_id"], stage.to_string());
    assert_eq!(body["phase"], "catch_up_completed");
}

#[test]
fn transition_fact_projected_copies_typed_fields() {
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName, SupervisorStateName,
    };
    let stage = StageId::new();
    let envelope = execution(
        stage,
        transition(
            SupervisorStateName::Accumulating,
            SupervisorEventName::ShouldEmit,
            SupervisorStateName::Emitting,
        ),
    );
    let frames = empty_projection().project(&envelope.clone().into(), 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("supervisor_transition"));
    let body = payload(&frames[0]);
    assert_eq!(body["stage_id"], stage.to_string());
    assert_eq!(
        body["event_type"],
        envelope.envelope.provenance.event.event_type
    );
    assert_eq!(body["from_state"], "accumulating");
    assert_eq!(body["event"], "should_emit");
    assert_eq!(body["to_state"], "emitting");
}

#[test]
fn live_transition_frame_omits_context() {
    use obzenflow_core::event::observability::{
        CaptureReason, CaptureScope, CaptureSeq, CaptureStamp, ObservabilityContext,
    };
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName, SupervisorStateName,
    };
    let stage = StageId::new();
    let context = ObservabilityContext::new(CaptureStamp {
        capture_scope: CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: Default::default(),
        },
        observer: SystemId::new().into(),
        capture_seq: CaptureSeq(4),
        capture_reason: CaptureReason::Periodic,
        observed_at_ms: 1000,
    });
    let mut envelope = execution(
        stage,
        transition(
            SupervisorStateName::Accumulating,
            SupervisorEventName::ShouldEmit,
            SupervisorStateName::Emitting,
        ),
    );
    envelope.envelope.observability = Some(context);
    let envelope = admit_record(envelope);
    assert!(envelope.envelope.observability.is_some());
    let frames = empty_projection().project(&envelope.into(), 1);
    let body = payload(&frames[0]);
    let keys: std::collections::BTreeSet<&str> = body
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(
        keys,
        [
            "commitment",
            "event",
            "event_type",
            "from_state",
            "stage_id",
            "system_event_type",
            "timestamp_ms",
            "to_state",
            "vector_clock",
        ]
        .into()
    );
}

#[test]
fn connect_snapshot_running_stage_sends_transition() {
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName, SupervisorStateName,
    };
    let stage = StageId::new();
    let latest = execution(
        stage,
        transition(
            SupervisorStateName::Accumulating,
            SupervisorEventName::ShouldEmit,
            SupervisorStateName::Emitting,
        ),
    );
    let mut projection = empty_projection();
    for record in [
        execution(
            stage,
            ExecutionPayload::StageLifecycle(StageLifecycleFact::Running { stage_id: stage }),
        ),
        execution(
            stage,
            transition(
                SupervisorStateName::Starting,
                SupervisorEventName::ActivationCompleted,
                SupervisorStateName::Accumulating,
            ),
        ),
        latest.clone(),
    ] {
        projection.rebuild(&record.into());
    }
    let snapshots = projection.snapshots();
    let events: Vec<_> = snapshots
        .iter()
        .map(|frame| frame.event.as_deref())
        .collect();
    assert_eq!(
        events,
        [Some("stage_lifecycle"), Some("supervisor_transition")]
    );
    let live = empty_projection().project(&latest.into(), 1).remove(0);
    assert_eq!(payload(&snapshots[1]), payload(&live));
    assert!(snapshots[1].id.is_none());
}

#[test]
fn connect_snapshot_stalled_writer_sends_stall() {
    use obzenflow_core::event::payloads::execution_payload::BackpressureFact;
    let writer = StageId::new();
    let reader = StageId::new();
    let stalled = execution(
        writer,
        ExecutionPayload::Backpressure(BackpressureFact::Stalled {
            upstream: writer,
            downstream: reader,
            window: 4,
            stall_timeout_ms: 30_000,
            elapsed_ms: 30_012,
            in_flight: 4,
        }),
    );
    let mut projection = empty_projection();
    for record in [
        execution(
            writer,
            ExecutionPayload::StageLifecycle(StageLifecycleFact::Running { stage_id: writer }),
        ),
        stalled.clone(),
        execution(
            writer,
            ExecutionPayload::StageLifecycle(StageLifecycleFact::Failed {
                stage_id: writer,
                error: "stalled".into(),
                recoverable: Some(false),
                accounting: None,
                causal_event_id: None,
            }),
        ),
    ] {
        projection.rebuild(&record.into());
    }
    let snapshots = projection.snapshots();
    let events: Vec<_> = snapshots
        .iter()
        .map(|frame| frame.event.as_deref())
        .collect();
    assert_eq!(
        events,
        [Some("stage_lifecycle"), Some("middleware_lifecycle")]
    );
    let body = payload(&snapshots[1]);
    assert_eq!(body["middleware"], "backpressure");
    assert_eq!(body["event_type"], "stall_detected");
    assert_eq!(body["stage_id"], writer.to_string());
    assert_eq!(body["upstream"], writer.to_string());
    assert_eq!(body["downstream"], reader.to_string());
    assert_eq!(body["window"], 4);
    assert_eq!(body["in_flight"], 4);
    assert_eq!(body["stall_timeout_ms"], 30_000);
    assert_eq!(body["elapsed_ms"], 30_012);
    let live = empty_projection().project(&stalled.into(), 1).remove(0);
    assert_eq!(payload(&live), body);
}

#[test]
fn retry_record_frame_copies_recovery_unit() {
    let stage = StageId::new();
    let frames = empty_projection().project(&retry_scheduled(stage).into(), 1);
    assert_eq!(frames.len(), 1);
    assert_eq!(frames[0].event.as_deref(), Some("middleware_lifecycle"));
    let body = payload(&frames[0]);
    assert_eq!(body["middleware"], "retry");
    assert_eq!(body["event_type"], "scheduled");
    assert_eq!(body["unit"], "worker");
    assert_eq!(body["surface"], "effect");
    assert_eq!(body["effect_type"], "payment.authorize");
    assert_eq!(body["next_attempt"], 2);
    assert_eq!(body["delay_ms"], 250);
}

#[test]
fn retry_end_frame_copies_attempts() {
    let cursor = || EffectCursor::new("flow", "worker", 1, 0);
    for (fact, event_type) in [
        (
            RecoveryFact::RetrySucceeded {
                cursor: cursor(),
                total_attempts: 3,
            },
            "succeeded",
        ),
        (
            RecoveryFact::RetryExhausted {
                cursor: cursor(),
                total_attempts: 3,
                reason: RetryStopReason::AttemptLimit,
            },
            "exhausted",
        ),
        (
            RecoveryFact::RetryStoppedNonRetryable {
                cursor: cursor(),
                total_attempts: 3,
            },
            "stopped_non_retryable",
        ),
    ] {
        let frames = empty_projection().project(&recovery(StageId::new(), fact).into(), 1);
        let body = payload(&frames[0]);
        assert_eq!(body["event_type"], event_type);
        assert_eq!(body["total_attempts"], 3, "{event_type}");
    }
}

#[test]
fn composite_member_retry_frame_names_composite() {
    let member = StageId::new();
    let mut projection = empty_projection()
        .with_member_units([(member, obzenflow_core::StageKey::from("summarize"))].into());
    let frames = projection.project(&retry_scheduled(member).into(), 1);
    let body = payload(&frames[0]);
    assert_eq!(body["middleware"], "retry");
    assert_eq!(body["unit"], "summarize");
}
