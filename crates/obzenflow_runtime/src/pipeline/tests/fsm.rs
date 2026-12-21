// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Control reduction and explicit lifecycle admission.
use crate::pipeline::fsm::context::{StopIntent, StopRequestOutcome};
use crate::pipeline::fsm::SinkCatchUp;
use crate::pipeline::FlowStopMode;
use crate::stages::common::stage_handle::{STOP_REASON_TIMEOUT, STOP_REASON_USER_STOP};
use obzenflow_core::id::StageKey;
use obzenflow_core::StageId;
use std::collections::HashSet;
use std::time::Duration;

#[test]
fn stop_intent_cancel_sets_defaults() {
    let mut intent = StopIntent::default();
    let outcome = intent.apply_request(FlowStopMode::Cancel, None);

    assert!(intent.requested);
    assert!(matches!(intent.mode, Some(FlowStopMode::Cancel)));
    assert_eq!(intent.reason.as_deref(), Some(STOP_REASON_USER_STOP));
    assert!(intent.deadline.is_none());

    match outcome {
        StopRequestOutcome::Applied { reason_label, .. } => {
            assert_eq!(reason_label, STOP_REASON_USER_STOP);
        }
        StopRequestOutcome::Ignored => {
            panic!("cancel request should never be ignored");
        }
    }
}

#[test]
fn stop_intent_graceful_sets_deadline() {
    let mut intent = StopIntent::default();
    let timeout = Duration::from_secs(3);
    let before = tokio::time::Instant::now();

    intent.apply_request(FlowStopMode::Graceful { timeout }, None);
    let after = tokio::time::Instant::now();

    assert!(intent.requested);
    assert!(matches!(
        intent.mode,
        Some(FlowStopMode::Graceful { timeout: t }) if t == timeout
    ));
    assert_eq!(intent.reason.as_deref(), Some(STOP_REASON_USER_STOP));

    let deadline = intent
        .deadline
        .expect("graceful stop should set a deadline");
    assert!(deadline >= before + timeout);
    assert!(deadline <= after + timeout);
}

#[tokio::test(start_paused = true)]
async fn graceful_stop_timeout_follows_the_runtime_clock() {
    // Earlier source waits may have advanced the runtime well beyond wall time.
    tokio::time::advance(Duration::from_secs(3600)).await;
    let mut intent = StopIntent::default();
    intent.apply_request(
        FlowStopMode::Graceful {
            timeout: Duration::from_secs(10),
        },
        None,
    );
    let deadline = intent.deadline;

    tokio::time::advance(Duration::from_secs(9)).await;
    assert!(!intent.timeout_due());
    assert!(matches!(
        intent.apply_request(FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.into())),
        StopRequestOutcome::Ignored
    ));

    tokio::time::advance(Duration::from_secs(1)).await;
    assert!(intent.timeout_due());
    assert!(matches!(
        intent.apply_request(FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.into())),
        StopRequestOutcome::Applied { .. }
    ));
    assert_eq!(intent.deadline, deadline);
    assert_eq!(intent.reason.as_deref(), Some(STOP_REASON_TIMEOUT));
}

#[test]
fn stop_intent_cancel_overrides_graceful() {
    let mut intent = StopIntent::default();
    intent.apply_request(
        FlowStopMode::Graceful {
            timeout: Duration::from_secs(5),
        },
        None,
    );
    assert!(intent.deadline.is_some());

    intent.apply_request(FlowStopMode::Cancel, None);
    assert!(matches!(intent.mode, Some(FlowStopMode::Cancel)));
    assert!(intent.deadline.is_none());
}

#[test]
fn stop_intent_graceful_is_ignored_after_cancel() {
    let mut intent = StopIntent::default();
    intent.apply_request(FlowStopMode::Cancel, None);
    let outcome = intent.apply_request(
        FlowStopMode::Graceful {
            timeout: Duration::from_secs(1),
        },
        None,
    );

    assert!(matches!(outcome, StopRequestOutcome::Ignored));
    assert!(matches!(intent.mode, Some(FlowStopMode::Cancel)));
    assert!(intent.deadline.is_none());
}

#[test]
fn stop_intent_expired_timeout_preserves_deadline() {
    let mut intent = StopIntent::default();
    intent.apply_request(
        FlowStopMode::Graceful {
            timeout: Duration::ZERO,
        },
        Some("first_reason".to_string()),
    );
    assert_eq!(intent.reason.as_deref(), Some("first_reason"));
    let original_deadline = intent.deadline;

    intent.apply_request(FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.to_string()));
    assert_eq!(intent.reason.as_deref(), Some(STOP_REASON_TIMEOUT));
    assert_eq!(
        intent.deadline, original_deadline,
        "timeout escalation must preserve the graceful-stop deadline"
    );
}

#[test]
fn first_graceful_deadline_wins_in_both_duration_orders() {
    for (first, second) in [(1, 60), (60, 1)] {
        let mut intent = StopIntent::default();
        intent.apply_request(
            FlowStopMode::Graceful {
                timeout: Duration::from_secs(first),
            },
            Some("first".into()),
        );
        let first_deadline = intent.deadline;
        assert!(matches!(
            intent.apply_request(
                FlowStopMode::Graceful {
                    timeout: Duration::from_secs(second)
                },
                Some("second".into()),
            ),
            StopRequestOutcome::Ignored
        ));
        assert_eq!(intent.deadline, first_deadline);
        assert_eq!(intent.reason.as_deref(), Some("first"));
    }
}

#[test]
fn cancel_is_absorbing_including_reason_and_admission_time() {
    let mut intent = StopIntent::default();
    intent.apply_request(FlowStopMode::Cancel, Some("explicit_cancel".into()));
    for (mode, reason) in [
        (FlowStopMode::Cancel, "duplicate"),
        (FlowStopMode::Cancel, STOP_REASON_TIMEOUT),
        (
            FlowStopMode::Graceful {
                timeout: Duration::ZERO,
            },
            "late_grace",
        ),
    ] {
        assert!(matches!(
            intent.apply_request(mode, Some(reason.into())),
            StopRequestOutcome::Ignored
        ));
        assert_eq!(intent.reason.as_deref(), Some("explicit_cancel"));
    }
}

#[test]
fn timeout_cancel_requires_an_expired_graceful_stop() {
    let mut intent = StopIntent::default();
    assert!(matches!(
        intent.apply_request(FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.into())),
        StopRequestOutcome::Ignored
    ));
    assert!(!intent.requested);
    intent.apply_request(
        FlowStopMode::Graceful {
            timeout: Duration::from_secs(60),
        },
        None,
    );
    let deadline = intent.deadline;
    assert!(matches!(
        intent.apply_request(FlowStopMode::Cancel, Some(STOP_REASON_TIMEOUT.into())),
        StopRequestOutcome::Ignored
    ));
    assert_eq!(intent.deadline, deadline);
    assert!(matches!(intent.mode, Some(FlowStopMode::Graceful { .. })));
}

fn pending_catch_up(sink: StageId) -> SinkCatchUp {
    SinkCatchUp::Pending {
        stages: vec![StageKey::from("sink")],
        pending: HashSet::from([sink]),
        held: HashSet::new(),
    }
}

#[test]
fn rebuild_held_stage_requests_cancel() {
    let (sink, transform) = (StageId::new(), StageId::new());
    let mut sinks = pending_catch_up(sink);
    sinks.hold(transform);
    assert_eq!(sinks.take_caught_up(), None);
    assert!(!sinks.ends_run());
    sinks.catch_up(sink);
    assert_eq!(sinks.take_caught_up(), Some(vec![StageKey::from("sink")]));
    assert!(sinks.ends_run());
    assert_eq!(sinks.take_caught_up(), None);
}

#[test]
fn rebuild_unheld_omits_cancel() {
    let sink = StageId::new();
    let mut sinks = pending_catch_up(sink);
    sinks.catch_up(sink);
    assert_eq!(sinks.take_caught_up(), Some(vec![StageKey::from("sink")]));
    assert!(!sinks.ends_run());
    sinks.hold(StageId::new());
    assert!(sinks.ends_run());
}

mod transitions {
    use crate::pipeline::fsm::{
        build_pipeline_fsm_with_initial, PipelineAction, PipelineContext, PipelineFsmEvent as E,
        PipelineFsmState as S,
    };
    use crate::pipeline::tests::support::{source_sink_topology_with_source, test_context};
    use crate::stages::common::stage_handle::{StageAck, StageError, StageFailure, StageMilestone};
    use crate::stages::source::finite::fsm::tests::TestJournal;
    use obzenflow_core::event::payloads::supervisor_transition::{
        SupervisorEventName as V, SupervisorStateName as N,
    };
    use obzenflow_core::journal::journal_owner::JournalOwner;
    use obzenflow_core::{StageId, SystemId};
    use std::sync::Arc;
    use std::time::Duration;

    fn context() -> PipelineContext {
        let system_id = SystemId::new();
        test_context(
            source_sink_topology_with_source().0,
            system_id,
            Arc::new(TestJournal::new(JournalOwner::system(system_id))),
        )
    }

    fn records(actions: &[PipelineAction]) -> Vec<(N, V, N)> {
        actions
            .iter()
            .filter_map(|action| match action {
                PipelineAction::RecordTransition(fact) => {
                    Some((fact.from_state, fact.event, fact.to_state))
                }
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn pipeline_transitions_write_ordered_facts() {
        let mut facts = Vec::new();
        let mut ctx = context();
        let mut fsm = build_pipeline_fsm_with_initial(S::Created);
        for event in [E::Bootstrap, E::RegistrationCompleted] {
            facts.extend(records(&fsm.handle(event, &mut ctx).await.unwrap()));
        }
        let mut ctx = context();
        let mut fsm = build_pipeline_fsm_with_initial(S::InitializingStages);
        for event in [
            E::PhaseSatisfied,
            E::PhaseSatisfied,
            E::ReadyPublished,
            E::Start,
            E::StartPublished,
            E::PhaseSatisfied,
            E::RunningPublished,
            E::PhaseSatisfied,
            E::PhaseSatisfied,
            E::TerminalPublished,
            E::PhaseSatisfied,
            E::FinalizationCompleted { error: None },
        ] {
            facts.extend(records(&fsm.handle(event, &mut ctx).await.unwrap()));
        }
        assert!(matches!(fsm.state(), S::Finished { .. }));
        assert_eq!(
            facts,
            [
                (N::Created, V::Bootstrap, N::Registering),
                (N::Registering, V::RegistrationCompleted, N::FailingChildren),
                (
                    N::InitializingStages,
                    V::PhaseSatisfied,
                    N::StartingConsumers
                ),
                (N::StartingConsumers, V::PhaseSatisfied, N::PublishingReady),
                (N::PublishingReady, V::ReadyPublished, N::ReadyForRun),
                (N::ReadyForRun, V::Start, N::PublishingStart),
                (N::PublishingStart, V::StartPublished, N::StartingSources),
                (N::StartingSources, V::PhaseSatisfied, N::PublishingRunning),
                (N::PublishingRunning, V::RunningPublished, N::Running),
                (N::Running, V::PhaseSatisfied, N::Draining),
                (N::Draining, V::PhaseSatisfied, N::PublishingTerminal),
                (
                    N::PublishingTerminal,
                    V::TerminalPublished,
                    N::FinalizingMetrics
                ),
                (
                    N::FinalizingMetrics,
                    V::PhaseSatisfied,
                    N::PublishingFinalMarker
                ),
            ]
        );
    }

    #[tokio::test]
    async fn pipeline_child_acknowledged_omits_fact() {
        let mut ctx = context();
        let stage_id = StageId::new();
        ctx.outstanding_milestones.insert(stage_id.into());
        let mut fsm = build_pipeline_fsm_with_initial(S::InitializingStages);
        let actions = fsm
            .handle(
                E::ChildAcknowledged(StageAck {
                    stage_id,
                    milestone: StageMilestone::Initialized,
                    snapshot: Default::default(),
                }),
                &mut ctx,
            )
            .await
            .unwrap();
        assert!(actions.is_empty());
        assert_eq!(fsm.state(), &S::InitializingStages);
    }

    #[tokio::test]
    async fn graceful_stop_draining_omits_fact() {
        let mut ctx = context();
        let mut fsm = build_pipeline_fsm_with_initial(S::Draining);
        let actions = fsm
            .handle(
                E::GracefulStop {
                    timeout: Duration::from_secs(5),
                },
                &mut ctx,
            )
            .await
            .unwrap();
        assert_eq!(fsm.state(), &S::Draining);
        assert!(matches!(
            actions.as_slice(),
            [PipelineAction::StopSources, PipelineAction::Publish { .. }]
        ));
    }

    #[tokio::test]
    async fn pipeline_late_failure_keeps_marker_last() {
        for event in [
            E::ChildFailed(StageFailure {
                stage_id: StageId::new(),
                cause: StageError::Other("late".into()),
                snapshot: Default::default(),
            }),
            E::OperationalFailure {
                message: "late".into(),
            },
        ] {
            let mut ctx = context();
            let mut fsm = build_pipeline_fsm_with_initial(S::PublishingFinalMarker);
            assert!(fsm.handle(event, &mut ctx).await.unwrap().is_empty());
            assert_eq!(fsm.state(), &S::PublishingFinalMarker);
        }
    }
}
