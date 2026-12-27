// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::*;
use crate::ai::{AiProvider, LlmHashes, LlmObservability};
use crate::event::observability::{
    CaptureReason, CaptureScope, CaptureSeq, CaptureStamp, ExecutionProgress, FlowLatency,
    LatencyPopulation, MeasurementWindow, ObservabilityContext, RuntimeObservability,
    RuntimeSnapshot, TimingMeasurements, TimingPopulation,
};
use crate::event::payloads::execution_payload::ExecutionPayload;
use crate::event::payloads::system_payload::PipelineLifecycleEvent;
use crate::event::provenance::causality_context::CausalityContext;
use crate::event::provenance::{AuthoredProvenance, ProcessingProvenance};
use crate::event::provenance::{ChainEventProvenance, SystemEventProvenance};
use crate::event::provenance::{
    CompositeActivationContext, FlowContext, JournalGroupMember, RuntimeProvenance,
};
use crate::event::status::processing_status::ProcessingStatus;
use crate::event::vector_clock::VectorClock;
use crate::event::EventKind;
use crate::id::{CompositeId, FlowId, SystemId};
use crate::metrics::DurationBuckets;
use crate::time::MetricsDuration;
use crate::{ChainEvent, EventId, JournalWriterId, ReaderGeneration, StageId, WriterId};
use chrono::{TimeZone, Utc};
use serde_json::json;

fn chain_record(payload: ChainPayload, event_type: &str) -> JournalRecord<ChainPayload> {
    let stage_id = StageId::new();
    let journal_writer_id = JournalWriterId::new();
    let id = EventId::new();
    let mut runtime = RuntimeProvenance::default();
    runtime.accounting.events_processed_total = 7;
    let provenance = ChainEventProvenance {
        id,
        writer_id: WriterId::from(stage_id),
        event_kind: payload.kind(),
        event_type: event_type.to_string(),
        payload_schema_version: payload
            .framework_schema_version()
            .unwrap_or(std::num::NonZeroU32::MIN),
        causality: CausalityContext::new(),
        flow_context: FlowContext::default(),
        processing: ProcessingProvenance {
            event_time: 10,
            status: ProcessingStatus::Success,
        },
        correlation: None,
        replay_context: None,
        ingress_context: None,
        cycle_depth: None,
        cycle_scc_id: None,
        effect_provenance: None,
        recovery_unit: None,
        runtime: Some(runtime),
        composite_activations: vec![CompositeActivationContext::new(
            CompositeId::new("digest"),
            id,
            "in",
            10,
        )],
    };
    let mut observation = ObservabilityContext::new(CaptureStamp {
        capture_scope: CaptureScope {
            flow_id: FlowId::new(),
            resume_generation: ReaderGeneration(0),
        },
        observer: WriterId::from(stage_id),
        capture_seq: CaptureSeq(3),
        capture_reason: CaptureReason::Record,
        observed_at_ms: 11,
    });
    observation.runtime = Some(RuntimeObservability {
        in_flight: Some(0),
        ..Default::default()
    });
    observation.runtime_snapshot = Some(RuntimeSnapshot {
        capture: observation.capture,
        progress: ExecutionProgress {
            reader_seq: 9,
            ..Default::default()
        },
        fsm_state: "Running".into(),
    });
    JournalRecord::commit(
        AuthoredEnvelope {
            provenance: AuthoredProvenance { event: provenance },
            observability: Some(observation),
        },
        payload,
        JournalProvenance {
            run_id: crate::FlowId::new(),
            previous: None,
            journal_writer_id,
            vector_clock: VectorClock {
                clocks: [(crate::event::CausalCoordinate::new(journal_writer_id), 1)].into(),
            },
            timestamp: Utc.timestamp_millis_opt(12).unwrap(),
            journal_group_id: Some("fixture-group".into()),
            journal_group_member: Some(JournalGroupMember { index: 0, size: 1 }),
        },
    )
    .unwrap()
}

#[test]
fn application_json_is_selected_by_descriptor_including_null_and_framework_keys() {
    for value in [
        json!(42),
        json!([1, null]),
        Value::Null,
        json!({"execution_type":"source_poll_failed","system_event_type":"stage_lifecycle"}),
    ] {
        let record = chain_record(ChainPayload::Fact(value.clone()), "application.value");
        let json = serde_json::to_value(record).unwrap();
        assert_eq!(json.as_object().unwrap().len(), 2);
        assert_eq!(json["payload"], value);
        let decoded: JournalRecord<ChainPayload> = serde_json::from_value(json).unwrap();
        assert!(matches!(decoded.payload, ChainPayload::Fact(ref payload) if payload == &value));
    }
}

#[test]
fn required_record_roots_do_not_confuse_absence_with_business_null() {
    let record = chain_record(ChainPayload::Fact(Value::Null), "business.null");
    let authored = record.authored();
    for root in ["envelope", "payload"] {
        let mut committed = serde_json::to_value(&record).unwrap();
        committed.as_object_mut().unwrap().remove(root);
        assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(committed).is_err());
        let mut authored = serde_json::to_value(&authored).unwrap();
        authored.as_object_mut().unwrap().remove(root);
        assert!(serde_json::from_value::<ChainEvent>(authored).is_err());
    }
}

#[test]
fn payload_versions_are_mandatory_positive_and_opaque_for_application_facts() {
    let mut record = chain_record(ChainPayload::Fact(json!({"value": 7})), "application.value");
    record.envelope.provenance.event.payload_schema_version =
        std::num::NonZeroU32::new(37).unwrap();
    let original = serde_json::to_value(&record).unwrap();
    let decoded: JournalRecord<ChainPayload> = serde_json::from_value(original.clone()).unwrap();
    assert_eq!(
        decoded
            .envelope
            .provenance
            .event
            .payload_schema_version
            .get(),
        37
    );
    for version in [Value::Null, json!(0), json!(-1), json!(1.5), json!("1")] {
        let mut invalid = original.clone();
        invalid["envelope"]["provenance"]["event"]["payload_schema_version"] = version;
        assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(invalid).is_err());
    }
    let mut absent = original;
    absent["envelope"]["provenance"]["event"]
        .as_object_mut()
        .unwrap()
        .remove("payload_schema_version");
    assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(absent).is_err());
}

#[test]
fn framework_version_is_checked_before_its_payload() {
    let event = crate::event::ChainEventFactory::stage_running(
        WriterId::from(StageId::new()),
        StageId::new(),
    );
    let mut value = serde_json::to_value(event).unwrap();
    value["envelope"]["provenance"]["event"]["payload_schema_version"] = json!(99);
    value["payload"] = json!("undecodable");
    let error = serde_json::from_value::<ChainEvent>(value).unwrap_err();
    assert!(error.to_string().contains("version"), "{error}");
}

#[test]
fn malformed_records_report_the_boundary_and_field_path() {
    let original = serde_json::to_value(chain_record(
        ChainPayload::Fact(Value::Null),
        "business.null",
    ))
    .unwrap();
    for (path, value, diagnostic) in [
        (
            "/envelope/provenance/event/event_kind",
            json!("data"),
            "invalid provenance at envelope.provenance.event.event_kind:",
        ),
        (
            "/envelope/provenance/journal/vector_clock",
            json!(42),
            "invalid provenance at envelope.provenance.journal.vector_clock:",
        ),
        (
            "/envelope/observability/runtime",
            json!({"in_flight": 0, "custom": 1}),
            "unknown observability field at envelope.observability.runtime.custom",
        ),
        (
            "/envelope/observability",
            json!({"custom": {"anything": true}}),
            "unknown observability field at envelope.observability.custom",
        ),
    ] {
        let mut invalid = original.clone();
        *invalid.pointer_mut(path).unwrap() = value;
        let error = serde_json::from_value::<JournalRecord<ChainPayload>>(invalid).unwrap_err();
        assert!(error.to_string().contains(diagnostic), "{error}");
    }
    for root in ["envelope", "payload"] {
        let mut invalid = original.clone();
        invalid.as_object_mut().unwrap().remove(root);
        let error = serde_json::from_value::<JournalRecord<ChainPayload>>(invalid).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("invalid record shape: expected envelope and payload"),
            "{error}"
        );
    }
    let extra_root = original.to_string().replacen('{', "{\"event\": {},", 1);
    let duplicate_root = original.to_string().replacen('{', "{\"payload\": null,", 1);
    for invalid in [extra_root, duplicate_root] {
        let error = serde_json::from_str::<JournalRecord<ChainPayload>>(&invalid).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with("invalid record shape: expected envelope and payload"),
            "{error}"
        );
    }
}

#[test]
fn removing_observations_preserves_complete_provenance_and_atomic_membership() {
    let original = serde_json::to_value(chain_record(
        ChainPayload::Fact(json!({"ok":true})),
        "application.result",
    ))
    .unwrap();
    assert_eq!(
        original["envelope"]["provenance"]["event"]["runtime"],
        json!({"accounting": original["envelope"]["provenance"]["event"]["runtime"]["accounting"]})
    );
    let snapshot = &original["envelope"]["observability"]["runtime_snapshot"];
    assert_eq!(snapshot["progress"]["reader_seq"], 9);
    assert_eq!(snapshot["fsm_state"], "Running");
    let mut omitted = original.clone();
    omitted["envelope"]["observability"] = Value::Null;
    let decoded: JournalRecord<ChainPayload> = serde_json::from_value(omitted).unwrap();
    let round_trip = serde_json::to_value(decoded).unwrap();
    assert_eq!(
        round_trip["envelope"]["provenance"],
        original["envelope"]["provenance"]
    );
    assert_eq!(round_trip["payload"], original["payload"]);
    assert!(round_trip["envelope"]["observability"].is_null());
}

#[test]
fn execution_descriptor_mismatch_and_unknown_family_are_rejected() {
    let record = chain_record(
        ChainPayload::Execution(ExecutionPayload::AccumulatorProgress {
            inputs_since_last_report: 100,
        }),
        "stateful.accumulation_progress",
    );
    let json = serde_json::to_value(record).unwrap();
    assert_eq!(
        json["payload"],
        json!({"execution_type":"accumulator_progress","inputs_since_last_report":100})
    );
    let mut mismatch = json.clone();
    mismatch["envelope"]["provenance"]["event"]["event_type"] = json!("join.reference_progress");
    assert!(
        serde_json::from_value::<JournalRecord<ChainPayload>>(mismatch)
            .unwrap_err()
            .to_string()
            .contains("event descriptor does not match payload")
    );
    let mut unknown = json;
    unknown["envelope"]["provenance"]["event"]["event_kind"] = json!("data");
    assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(unknown).is_err());
}

#[test]
fn authored_records_and_old_roots_cannot_decode_as_committed_records() {
    let mut record = serde_json::to_value(chain_record(
        ChainPayload::Fact(Value::Null),
        "application.null",
    ))
    .unwrap();
    record["envelope"]["provenance"]
        .as_object_mut()
        .unwrap()
        .remove("journal");
    assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(record).is_err());
    assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(json!({"event":{"content":{"content_type":"data","payload":null}},"vector_clock":{"clocks":{}}})).is_err());
}

#[test]
fn system_records_keep_typed_discriminants_and_separate_creation_and_append_time() {
    let journal_writer_id = JournalWriterId::new();
    let writer_id = WriterId::from(SystemId::new());
    let record = JournalRecord::commit(
        AuthoredEnvelope {
            provenance: AuthoredProvenance {
                event: SystemEventProvenance {
                    payload_schema_version: SystemPayload::SCHEMA_VERSION,
                    id: EventId::new(),
                    writer_id,
                    event_kind: EventKind::System,
                    event_type: "supervisor.runtime.pipeline_supervisor.start_accepted".into(),
                    timestamp: 10,
                },
            },
            observability: None,
        },
        SystemPayload::PipelineLifecycle(PipelineLifecycleEvent::Starting),
        JournalProvenance {
            run_id: crate::FlowId::new(),
            previous: None,
            journal_writer_id,
            vector_clock: VectorClock {
                clocks: [(crate::event::CausalCoordinate::new(journal_writer_id), 1)].into(),
            },
            timestamp: Utc.timestamp_millis_opt(12).unwrap(),
            journal_group_id: None,
            journal_group_member: None,
        },
    )
    .unwrap();
    let json = serde_json::to_value(record).unwrap();
    assert_eq!(json["payload"]["system_event_type"], "pipeline_lifecycle");
    assert_eq!(json["payload"]["pipeline_event"], "starting");
    assert_eq!(json["envelope"]["provenance"]["event"]["timestamp"], 10);
    assert!(json["envelope"]["provenance"]["event"]
        .get("flow_context")
        .is_none());
    let decoded: JournalRecord<SystemPayload> = serde_json::from_value(json).unwrap();
    assert_eq!(
        decoded
            .envelope
            .provenance
            .journal
            .timestamp
            .timestamp_millis(),
        12
    );
}

#[test]
fn unknown_observation_fields_do_not_become_unrestricted_json() {
    let mut record = serde_json::to_value(chain_record(
        ChainPayload::Fact(Value::Null),
        "application.null",
    ))
    .unwrap();
    record["envelope"]["observability"]["custom"] = json!({"anything": true});
    assert!(serde_json::from_value::<JournalRecord<ChainPayload>>(record).is_err());
}

#[test]
fn invalid_or_oversized_observations_are_omitted_without_changing_the_committed_fact() {
    use crate::event::observability::ObservationRecord;
    for record in [
        ObservationRecord::ResourceUsage {
            cpu_percent: f64::NAN,
            memory_bytes: 1,
            thread_count: None,
        },
        ObservationRecord::Llm {
            metadata: LlmObservability::new(
                AiProvider::new("test"),
                "x".repeat(70_000),
                LlmHashes::new("prompt".into(), "params".into()),
            ),
        },
    ] {
        let original = chain_record(ChainPayload::Fact(json!({"value": 7})), "example.fact");
        let expected_provenance = serde_json::to_value(&original.envelope.provenance).unwrap();
        let journal = original.envelope.provenance.journal.clone();
        let mut authored = original.into_authored();
        authored
            .envelope
            .observability
            .as_mut()
            .unwrap()
            .records
            .push(record);
        let committed = JournalRecord::<ChainPayload>::commit_event(authored, journal).unwrap();
        assert!(committed.envelope.observability.is_none());
        assert_eq!(
            serde_json::to_value(&committed.envelope.provenance).unwrap(),
            expected_provenance
        );
        assert_eq!(
            serde_json::to_value(&committed).unwrap()["payload"],
            json!({"value": 7})
        );
    }
}

#[test]
fn malformed_timing_omits_only_its_family_and_measured_zero_remains_present() {
    let original = chain_record(ChainPayload::Fact(Value::Null), "example.null");
    let journal = original.envelope.provenance.journal.clone();
    let mut authored = original.into_authored();
    authored
        .envelope
        .observability
        .as_mut()
        .unwrap()
        .runtime
        .as_mut()
        .unwrap()
        .timing = Some(TimingMeasurements {
        success: TimingPopulation {
            processing_time_count: 0,
            processing_time_sum_nanos: 0,
            processing_time_buckets: DurationBuckets::from_counts(one_count_at_first_bound()),
        },
        error: None,
        window: MeasurementWindow {
            started_at_ms: 1,
            ended_at_ms: 2,
        },
    });
    let committed = JournalRecord::<ChainPayload>::commit_event(authored, journal).unwrap();
    let runtime = committed
        .into_parts()
        .0
        .observability
        .unwrap()
        .runtime
        .unwrap();
    assert_eq!(runtime.in_flight, Some(0));
    assert!(runtime.timing.is_none());
}

fn one_count_at_first_bound() -> [u64; DurationBuckets::LEN] {
    let mut counts = [0; DurationBuckets::LEN];
    counts[0] = 1;
    counts
}

fn latency_with_success(population: LatencyPopulation) -> FlowLatency {
    FlowLatency {
        success: population,
        error: None,
        window: MeasurementWindow {
            started_at_ms: 1,
            ended_at_ms: 2,
        },
    }
}

#[test]
fn latency_unbalanced_buckets_fails_validation() {
    let unbalanced = latency_with_success(LatencyPopulation {
        flow_latency_count: 0,
        flow_latency_sum_nanos: 0,
        flow_latency_buckets: DurationBuckets::from_counts(one_count_at_first_bound()),
    });
    assert!(!unbalanced.is_valid());
    let mut balanced = LatencyPopulation::default();
    balanced.record(MetricsDuration::from_micros(40));
    assert!(latency_with_success(balanced).is_valid());
    let empty_error = FlowLatency {
        error: Some(LatencyPopulation::default()),
        ..latency_with_success(balanced)
    };
    assert!(!empty_error.is_valid());
}

#[test]
fn latency_malformed_capture_keeps_timing() {
    let original = chain_record(ChainPayload::Fact(Value::Null), "example.null");
    let journal = original.envelope.provenance.journal.clone();
    let mut authored = original.into_authored();
    let mut served = TimingPopulation::default();
    served.record(MetricsDuration::from_millis(3));
    let runtime = authored
        .envelope
        .observability
        .as_mut()
        .unwrap()
        .runtime
        .as_mut()
        .unwrap();
    runtime.timing = Some(TimingMeasurements {
        success: served,
        error: None,
        window: MeasurementWindow {
            started_at_ms: 1,
            ended_at_ms: 2,
        },
    });
    runtime.latency = Some(latency_with_success(LatencyPopulation {
        flow_latency_count: 0,
        flow_latency_sum_nanos: 7,
        flow_latency_buckets: DurationBuckets::default(),
    }));
    let committed = JournalRecord::<ChainPayload>::commit_event(authored, journal).unwrap();
    let runtime = committed
        .into_parts()
        .0
        .observability
        .unwrap()
        .runtime
        .unwrap();
    assert!(runtime.latency.is_none());
    assert_eq!(runtime.timing.unwrap().success, served);
}

#[test]
fn an_error_record_whose_mark_disagrees_with_its_kind_is_refused() {
    use crate::event::payloads::execution_payload::{
        SourcePollContinuation, SourcePollFailedFact, SourceRecordRejectedFact,
    };
    use crate::event::payloads::stage_processing_failed_payload::{
        FailedInput, StageProcessingFailed,
    };
    use crate::event::status::processing_status::ErrorKind;
    use crate::event::{ChainEventFactory, SourceDiagnostic, SourceDiagnosticReason};

    let diagnostic = SourceDiagnostic::new(SourceDiagnosticReason::InvalidRecord).record(117);
    let records = [
        (
            ExecutionPayload::StageProcessingFailed(StageProcessingFailed {
                kind: ErrorKind::Validation,
                detail: "order 2 has no customer".into(),
                input: FailedInput {
                    event_type: crate::EventType("probe.order".into()),
                    payload_schema_version: std::num::NonZeroU32::MIN,
                    payload: json!({"customer": null, "id": 2}),
                },
            }),
            ErrorKind::Validation,
        ),
        (
            ExecutionPayload::SourceRecordRejected(SourceRecordRejectedFact {
                kind: ErrorKind::Validation,
                detail: "record 117: invalid record".into(),
                diagnostic: diagnostic.clone(),
            }),
            ErrorKind::Validation,
        ),
        (
            ExecutionPayload::SourcePollFailed(SourcePollFailedFact {
                kind: ErrorKind::Timeout,
                detail: "invalid record".into(),
                continuation: SourcePollContinuation::Recoverable,
                diagnostic: diagnostic.clone(),
            }),
            ErrorKind::Timeout,
        ),
    ];
    for (payload, kind) in records {
        let event = ChainEventFactory::execution_event(WriterId::from(StageId::new()), payload);
        let checked = |status: ProcessingStatus| {
            let mut event = event.clone();
            event.processing.status = status;
            JournalPayload::validate(&event.payload, &event.envelope.provenance.event)
        };
        assert!(checked(ProcessingStatus::error_with_kind("failed", Some(kind))).is_ok());
        assert!(checked(ProcessingStatus::Success).is_err(), "unmarked");
        assert!(
            checked(ProcessingStatus::error("failed")).is_err(),
            "no kind"
        );
        assert!(
            checked(ProcessingStatus::error_with_kind(
                "failed",
                Some(ErrorKind::Domain)
            ))
            .is_err(),
            "another kind"
        );
    }

    let domain = ChainEventFactory::execution_event(
        WriterId::from(StageId::new()),
        ExecutionPayload::SourceRecordRejected(SourceRecordRejectedFact {
            kind: ErrorKind::Domain,
            detail: "record 117: invalid record".into(),
            diagnostic,
        }),
    )
    .mark_as_error("record 117: invalid record", ErrorKind::Domain);
    assert!(
        JournalPayload::validate(&domain.payload, &domain.envelope.provenance.event).is_err(),
        "a rejected row is a Validation error"
    );
}
