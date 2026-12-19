// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Adapter-owned source policy boundary (FLOWIP-115a).
//!
//! The runtime sees only `SourceBoundary`. This module owns the
//! middleware policy onion hidden behind that seam.

use crate::middleware::MiddlewareContext;
use async_trait::async_trait;
use obzenflow_core::event::observability::{NoObservations, ObservationRecorder};
use obzenflow_core::event::status::processing_status::ProcessingStatus;
use obzenflow_core::event::ChainEventFactory;
use obzenflow_core::{ChainEvent, MiddlewareExecutionScope, WriterId};
use obzenflow_runtime::prelude::SourceError;
use obzenflow_runtime::stages::source::{
    SourceBoundary, SourceBoundaryFuture, SourceBoundaryOutcome, SourceBoundaryReport,
    SourcePollCompletion, SourcePollExecution, SourcePollReport, SourcePollResult,
};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// RAII guard returned by source-policy admission for reserved resources.
pub trait SourceAdmissionGuard: Send + Sync {}

impl<T: Send + Sync> SourceAdmissionGuard for T {}

/// Admission decision from one source policy.
pub enum SourceAdmission {
    /// Admit the poll, optionally holding a guard across the protected attempt.
    Admit(Option<Box<dyn SourceAdmissionGuard>>),
    /// Reject before polling. 115a policies do not return this, but the seam is
    /// reserved for future fail-fast policies.
    Reject { reason: String },
}

/// Post-poll source-policy decision. 115a supports proceeding only, while the
/// enum leaves the trait extensible for future post-poll policy decisions.
pub enum SourceAfterPoll {
    Proceed,
}

/// Source-batch facts exposed to control policies after a successful poll.
///
/// Policies need the control-relevant shape of the batch, not raw payload or
/// lineage access. The boundary computes these facts once from the delivered
/// batch before invoking policy hooks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceBatchFacts {
    pub event_count: usize,
    pub has_error_marked: bool,
}

impl SourceBatchFacts {
    pub fn from_events(events: &[ChainEvent]) -> Self {
        Self {
            event_count: events.len(),
            has_error_marked: events
                .iter()
                .any(|event| matches!(event.processing.status, ProcessingStatus::Error { .. })),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.event_count == 0
    }
}

/// Raw source-poll outcome shown independently to each policy.
pub enum SourcePollOutcome<'a> {
    Delivered {
        batch: SourceBatchFacts,
        poll_duration: Duration,
    },
    Empty {
        poll_duration: Duration,
    },
    Eof {
        poll_duration: Duration,
    },
    Failed {
        error: &'a SourceError,
        poll_duration: Duration,
    },
    RejectedBy {
        policy: &'static str,
        reason: &'a str,
    },
}

/// Source-shaped policy context. It owns the observability outbox returned by
/// the boundary report and never crosses into the runtime supervisor.
pub struct SourcePolicyCtx {
    writer_id: WriterId,
    synthetic_event: Option<ChainEvent>,
    middleware_ctx: MiddlewareContext,
}

impl SourcePolicyCtx {
    pub fn new(writer_id: WriterId) -> Self {
        Self {
            writer_id,
            synthetic_event: None,
            middleware_ctx: MiddlewareContext::with_scope(
                MiddlewareExecutionScope::LiveSourceBoundary,
            ),
        }
    }

    pub fn writer_id(&self) -> WriterId {
        self.writer_id
    }

    pub fn synthetic_event_clone(&mut self) -> ChainEvent {
        self.synthetic_event().clone()
    }

    pub fn write_control_event(&mut self, event: ChainEvent) {
        self.middleware_ctx.write_control_event(event);
    }

    pub fn take_control_events(&mut self) -> Vec<ChainEvent> {
        self.middleware_ctx.take_control_events()
    }

    pub(crate) fn middleware_context_mut(&mut self) -> &mut MiddlewareContext {
        &mut self.middleware_ctx
    }

    fn synthetic_event(&mut self) -> &ChainEvent {
        if self.synthetic_event.is_none() {
            self.synthetic_event = Some(ChainEventFactory::data_event(
                self.writer_id,
                "system.source.next",
                std::num::NonZeroU32::MIN,
                serde_json::json!({
                    "source_type": "boundary",
                    "timestamp_ms": SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis()
                }),
            ));
        }
        self.synthetic_event
            .as_ref()
            .expect("synthetic event must be initialized")
    }
}

/// A source resilience policy behind the adapter-owned boundary.
#[async_trait]
pub trait SourcePolicy: Send + Sync {
    fn label(&self) -> &'static str;

    async fn admit(&self, ctx: &mut SourcePolicyCtx) -> SourceAdmission;

    async fn after_poll(
        &self,
        _batch: SourceBatchFacts,
        _ctx: &mut SourcePolicyCtx,
    ) -> SourceAfterPoll {
        SourceAfterPoll::Proceed
    }

    fn observe(&self, outcome: &SourcePollOutcome<'_>, ctx: &mut SourcePolicyCtx);

    /// `SourcePolicy::install_observation_recorder` gives the policy the observation recorder
    /// of its stage. The policy offers the measurements of its unit to that recorder.
    fn install_observation_recorder(&self, _recorder: Arc<dyn ObservationRecorder>) {}
}

/// Source boundary backed by a declared-order policy chain.
pub struct PerSourcePolicyBoundary {
    recorder: OnceLock<Arc<dyn ObservationRecorder>>,
    policies: Arc<Vec<Arc<dyn SourcePolicy>>>,
    writer_id: WriterId,
}

impl PerSourcePolicyBoundary {
    fn observation_recorder(&self) -> Arc<dyn ObservationRecorder> {
        self.recorder
            .get()
            .cloned()
            .unwrap_or_else(|| Arc::new(NoObservations))
    }

    pub fn new(policies: Vec<Arc<dyn SourcePolicy>>, writer_id: WriterId) -> Self {
        Self {
            recorder: OnceLock::new(),
            policies: Arc::new(policies),
            writer_id,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.policies.is_empty()
    }
}

type SourceAdmitGuard = Option<Box<dyn SourceAdmissionGuard>>;

impl SourceBoundary for PerSourcePolicyBoundary {
    fn install_observation_recorder(&self, recorder: Arc<dyn ObservationRecorder>) {
        for policy in self.policies.iter() {
            policy.install_observation_recorder(recorder.clone());
        }
        self.recorder.get_or_init(|| recorder);
    }

    fn around_poll<'a>(
        &'a self,
        execute: SourcePollExecution<'a>,
        holds: obzenflow_runtime::effects::InputHolds,
    ) -> SourceBoundaryFuture<'a> {
        Box::pin(async move {
            if self.policies.is_empty() {
                return SourceBoundaryReport {
                    outcome: SourceBoundaryOutcome::Polled(execute.await),
                    control_events: Vec::new(),
                };
            }

            let mut ctx = SourcePolicyCtx::new(self.writer_id);
            ctx.middleware_ctx = ctx
                .middleware_ctx
                .with_observation_recorder(self.observation_recorder())
                .with_input_holds(holds);
            let mut admitted: Vec<(&Arc<dyn SourcePolicy>, SourceAdmitGuard)> = Vec::new();

            for policy in self.policies.iter() {
                match policy.admit(&mut ctx).await {
                    SourceAdmission::Admit(guard) => admitted.push((policy, guard)),
                    SourceAdmission::Reject { reason } => {
                        let outcome = SourcePollOutcome::RejectedBy {
                            policy: policy.label(),
                            reason: &reason,
                        };
                        for (prior, _) in admitted.iter().rev() {
                            prior.observe(&outcome, &mut ctx);
                        }
                        return SourceBoundaryReport {
                            outcome: SourceBoundaryOutcome::Rejected {
                                policy: Some(policy.label().to_string()),
                                reason,
                            },
                            control_events: ctx.take_control_events(),
                        };
                    }
                }
            }

            let poll = execute.await;
            if matches!(poll.result, SourcePollResult::Fatal(_)) {
                return SourceBoundaryReport {
                    outcome: SourceBoundaryOutcome::Polled(poll),
                    control_events: Vec::new(),
                };
            }
            if let SourcePollResult::Completed(SourcePollCompletion::Batch(batch)) = &poll.result {
                if !batch.is_empty() {
                    let batch = SourceBatchFacts::from_events(batch);
                    for (policy, _) in &admitted {
                        match policy.after_poll(batch, &mut ctx).await {
                            SourceAfterPoll::Proceed => {}
                        }
                    }
                }
            }

            let outcome = source_poll_outcome(&poll);
            for (policy, _) in admitted.iter().rev() {
                policy.observe(&outcome, &mut ctx);
            }

            SourceBoundaryReport {
                outcome: SourceBoundaryOutcome::Polled(poll),
                control_events: ctx.take_control_events(),
            }
        })
    }
}

fn source_poll_outcome(report: &SourcePollReport) -> SourcePollOutcome<'_> {
    match &report.result {
        SourcePollResult::Completed(SourcePollCompletion::Batch(batch)) if batch.is_empty() => {
            SourcePollOutcome::Empty {
                poll_duration: report.poll_duration,
            }
        }
        SourcePollResult::Completed(SourcePollCompletion::Batch(batch)) => {
            SourcePollOutcome::Delivered {
                batch: SourceBatchFacts::from_events(batch),
                poll_duration: report.poll_duration,
            }
        }
        SourcePollResult::Completed(SourcePollCompletion::Eof) => SourcePollOutcome::Eof {
            poll_duration: report.poll_duration,
        },
        SourcePollResult::HandlerError(err) => SourcePollOutcome::Failed {
            error: err,
            poll_duration: report.poll_duration,
        },
        SourcePollResult::Fatal(_) => unreachable!("framework fatal bypasses policy observation"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::event::ChainEventFactory;
    use obzenflow_core::StageId;
    use serde_json::json;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    struct RecordingPolicy {
        label: &'static str,
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SourcePolicy for RecordingPolicy {
        fn label(&self) -> &'static str {
            self.label
        }

        async fn admit(&self, _ctx: &mut SourcePolicyCtx) -> SourceAdmission {
            self.log
                .lock()
                .unwrap()
                .push(format!("admit:{}", self.label));
            SourceAdmission::Admit(None)
        }

        async fn after_poll(
            &self,
            _batch: SourceBatchFacts,
            _ctx: &mut SourcePolicyCtx,
        ) -> SourceAfterPoll {
            self.log
                .lock()
                .unwrap()
                .push(format!("after:{}", self.label));
            SourceAfterPoll::Proceed
        }

        fn observe(&self, _outcome: &SourcePollOutcome<'_>, _ctx: &mut SourcePolicyCtx) {
            self.log
                .lock()
                .unwrap()
                .push(format!("observe:{}", self.label));
        }
    }

    fn test_event() -> ChainEvent {
        ChainEventFactory::data_event(
            WriterId::from(StageId::new()),
            "test.source",
            std::num::NonZeroU32::MIN,
            json!({ "value": 1 }),
        )
    }

    struct OutcomeRecordingPolicy {
        delivered: Arc<Mutex<Vec<(SourceBatchFacts, Duration)>>>,
        failed: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SourcePolicy for OutcomeRecordingPolicy {
        fn label(&self) -> &'static str {
            "outcome_recording"
        }

        async fn admit(&self, _ctx: &mut SourcePolicyCtx) -> SourceAdmission {
            SourceAdmission::Admit(None)
        }

        fn observe(&self, outcome: &SourcePollOutcome<'_>, _ctx: &mut SourcePolicyCtx) {
            match outcome {
                SourcePollOutcome::Delivered {
                    batch,
                    poll_duration,
                } => self
                    .delivered
                    .lock()
                    .unwrap()
                    .push((*batch, *poll_duration)),
                SourcePollOutcome::Failed { .. } => {
                    self.failed.fetch_add(1, Ordering::SeqCst);
                }
                _ => {}
            }
        }
    }

    #[tokio::test]
    async fn error_marked_source_batch_is_delivered_not_failed() {
        let delivered = Arc::new(Mutex::new(Vec::new()));
        let failed = Arc::new(AtomicUsize::new(0));
        let boundary = PerSourcePolicyBoundary::new(
            vec![Arc::new(OutcomeRecordingPolicy {
                delivered: delivered.clone(),
                failed: failed.clone(),
            })],
            WriterId::from(StageId::new()),
        );
        let poll_duration = Duration::from_millis(7);
        let error_event = test_event().mark_as_error(
            "source poll failed",
            obzenflow_core::event::status::processing_status::ErrorKind::Remote,
        );

        boundary
            .around_poll(
                Box::pin(async move {
                    SourcePollReport {
                        result: SourcePollResult::Completed(SourcePollCompletion::Batch(vec![
                            error_event,
                        ])),
                        poll_duration,
                        retry_after: None,
                        held_since: std::time::Instant::now(),
                    }
                }),
                obzenflow_runtime::effects::InputHolds::default(),
            )
            .await;

        assert_eq!(failed.load(Ordering::SeqCst), 0);
        assert_eq!(
            *delivered.lock().unwrap(),
            vec![(
                SourceBatchFacts {
                    event_count: 1,
                    has_error_marked: true,
                },
                poll_duration,
            )]
        );
    }

    #[tokio::test]
    async fn source_boundary_composes_forward_poll_forward_reverse() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let boundary = PerSourcePolicyBoundary::new(
            vec![
                Arc::new(RecordingPolicy {
                    label: "a",
                    log: log.clone(),
                }),
                Arc::new(RecordingPolicy {
                    label: "b",
                    log: log.clone(),
                }),
            ],
            WriterId::from(StageId::new()),
        );

        let report = boundary
            .around_poll(
                Box::pin(async {
                    SourcePollReport {
                        result: SourcePollResult::Completed(SourcePollCompletion::Batch(vec![
                            test_event(),
                        ])),
                        poll_duration: Duration::from_millis(1),
                        retry_after: None,
                        held_since: std::time::Instant::now(),
                    }
                }),
                obzenflow_runtime::effects::InputHolds::default(),
            )
            .await;

        assert!(matches!(report.outcome, SourceBoundaryOutcome::Polled(_)));
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "admit:a",
                "admit:b",
                "after:a",
                "after:b",
                "observe:b",
                "observe:a",
            ]
        );
    }

    struct RejectingPolicy {
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SourcePolicy for RejectingPolicy {
        fn label(&self) -> &'static str {
            "rejecting"
        }

        async fn admit(&self, ctx: &mut SourcePolicyCtx) -> SourceAdmission {
            self.log.lock().unwrap().push("admit:rejecting".to_string());
            ctx.write_control_event(test_event());
            SourceAdmission::Reject {
                reason: "not now".to_string(),
            }
        }

        fn observe(&self, _outcome: &SourcePollOutcome<'_>, _ctx: &mut SourcePolicyCtx) {
            panic!("rejecting policy should not observe its own rejection")
        }
    }

    struct RejectObservingPolicy {
        log: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl SourcePolicy for RejectObservingPolicy {
        fn label(&self) -> &'static str {
            "observer"
        }

        async fn admit(&self, _ctx: &mut SourcePolicyCtx) -> SourceAdmission {
            self.log.lock().unwrap().push("admit:observer".to_string());
            SourceAdmission::Admit(None)
        }

        fn observe(&self, outcome: &SourcePollOutcome<'_>, _ctx: &mut SourcePolicyCtx) {
            match outcome {
                SourcePollOutcome::RejectedBy { policy, reason } => {
                    self.log
                        .lock()
                        .unwrap()
                        .push(format!("observe:rejected_by:{policy}:{reason}"));
                }
                SourcePollOutcome::Empty { .. } => {
                    self.log.lock().unwrap().push("observe:empty".to_string());
                }
                _ => self.log.lock().unwrap().push("observe:other".to_string()),
            }
        }
    }

    #[tokio::test]
    async fn source_boundary_reject_observes_not_polled_and_returns_outbox() {
        let log = Arc::new(Mutex::new(Vec::new()));
        let executed = Arc::new(AtomicUsize::new(0));
        let boundary = PerSourcePolicyBoundary::new(
            vec![
                Arc::new(RejectObservingPolicy { log: log.clone() }),
                Arc::new(RejectingPolicy { log: log.clone() }),
            ],
            WriterId::from(StageId::new()),
        );

        let executed_in_future = executed.clone();
        let report = boundary
            .around_poll(
                Box::pin(async move {
                    executed_in_future.fetch_add(1, Ordering::SeqCst);
                    SourcePollReport {
                        result: SourcePollResult::Completed(SourcePollCompletion::Batch(vec![
                            test_event(),
                        ])),
                        poll_duration: Duration::from_millis(1),
                        retry_after: None,
                        held_since: std::time::Instant::now(),
                    }
                }),
                obzenflow_runtime::effects::InputHolds::default(),
            )
            .await;

        assert_eq!(executed.load(Ordering::SeqCst), 0);
        assert!(matches!(
            report.outcome,
            SourceBoundaryOutcome::Rejected {
                ref policy,
                ref reason,
            } if policy.as_deref() == Some("rejecting") && reason == "not now"
        ));
        assert_eq!(report.control_events.len(), 1);
        assert_eq!(
            *log.lock().unwrap(),
            vec![
                "admit:observer",
                "admit:rejecting",
                "observe:rejected_by:rejecting:not now",
            ]
        );
    }

    struct DropCountingGuard {
        dropped: Arc<AtomicUsize>,
    }

    impl Drop for DropCountingGuard {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct GuardPolicy {
        admitted: Arc<AtomicUsize>,
        dropped: Arc<AtomicUsize>,
        observed: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SourcePolicy for GuardPolicy {
        fn label(&self) -> &'static str {
            "guard_policy"
        }

        async fn admit(&self, _ctx: &mut SourcePolicyCtx) -> SourceAdmission {
            self.admitted.fetch_add(1, Ordering::SeqCst);
            SourceAdmission::Admit(Some(Box::new(DropCountingGuard {
                dropped: self.dropped.clone(),
            })))
        }

        fn observe(&self, _outcome: &SourcePollOutcome<'_>, _ctx: &mut SourcePolicyCtx) {
            self.observed.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn source_boundary_drop_releases_guard_without_observe() {
        let admitted = Arc::new(AtomicUsize::new(0));
        let dropped = Arc::new(AtomicUsize::new(0));
        let observed = Arc::new(AtomicUsize::new(0));
        let boundary = Arc::new(PerSourcePolicyBoundary::new(
            vec![Arc::new(GuardPolicy {
                admitted: admitted.clone(),
                dropped: dropped.clone(),
                observed: observed.clone(),
            })],
            WriterId::from(StageId::new()),
        ));

        let boundary_task = boundary.clone();
        let handle = tokio::spawn(async move {
            boundary_task
                .around_poll(
                    Box::pin(std::future::pending::<SourcePollReport>()),
                    obzenflow_runtime::effects::InputHolds::default(),
                )
                .await
        });

        for _ in 0..10 {
            if admitted.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(admitted.load(Ordering::SeqCst), 1);

        handle.abort();
        match handle.await {
            Ok(_) => panic!("boundary task should be cancelled"),
            Err(join) => assert!(join.is_cancelled()),
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert_eq!(observed.load(Ordering::SeqCst), 0);
    }
}
