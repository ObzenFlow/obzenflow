// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Failure is observable before child settlement; publication settlement stays owned.
use super::support::*;
use crate::bootstrap::{
    bootstrap_test_lock_async, install_bootstrap_config, BootstrapConfig, StartupMode,
};
use crate::pipeline::fsm::PipelineFsmEvent as E;
use crate::pipeline::PipelineState as S;
use crate::stages::common::stage_handle::StageMilestone;
use crate::supervised_base::ChannelBuilder;
use obzenflow_core::event::context::StageType;
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName as V, SupervisorStateName as N,
};
use obzenflow_core::event::payloads::system_payload::{
    PipelineCancellationCause, PipelineLifecycleEvent as PipelineFact, PipelineStopAdmission,
    SystemPayload as SystemFact,
};
use obzenflow_core::journal::factory::FlowJournalFactory;
use obzenflow_core::{Journal, SystemId};
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

pub async fn application_abort_does_not_turn_owned_child_cancellation_into_failure(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::__private::lifecycle;
    use crate::id_conversions::StageIdExt;
    use crate::pipeline::fsm::PipelineFsmState;
    use crate::pipeline::handle::{FlowHandle, FlowHandleExtras};
    use crate::pipeline::supervisor::PipelineSupervisor;
    use crate::stages::common::stage_handle::{StageExit, StageHandle};
    use crate::supervised_base::{HandleBuilder, HandleError, SupervisorTaskBuilder};
    use futures::FutureExt;
    use obzenflow_core::event::observability::NoObservations;
    use std::task::Poll;

    let _lock = bootstrap_test_lock_async().await;
    let _bootstrap = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Manual,
        ..Default::default()
    });
    for cause in [
        "owner-publication",
        "publication-child-failure",
        "closed-publication",
        "owner",
        "independent-child",
        "child-failure",
    ] {
        let publish_after_abort = cause.contains("publication");
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let journal = new_system_journal(&mut *journals, system_id);
        let mut topology = obzenflow_topology::TopologyBuilder::new();
        let source = topology.add_stage(Some("source".into()));
        let left = topology.add_stage(Some("left".into()));
        topology.set_current(source);
        let right = topology.add_stage(Some("right".into()));
        let sinks = [left, right];
        let topology = Arc::new(topology.build_unchecked().unwrap());
        let source = obzenflow_core::StageId::from_topology_id(source);
        let sinks = sinks.map(obzenflow_core::StageId::from_topology_id);
        let mut context = test_context(topology, system_id, journal.clone());
        let probes: [_; 3] = std::array::from_fn(|_| ShutdownProbe::default());
        let source_handle = Arc::new(owned_test_stage(
            source,
            StageType::InfiniteSource,
            Some(probes[0].clone()),
        ));
        let sink_handles: [_; 2] = std::array::from_fn(|index| {
            Arc::new(owned_test_stage(
                sinks[index],
                StageType::Sink,
                Some(probes[index + 1].clone()),
            ))
        });
        context
            .source_supervisors
            .insert(source, source_handle.clone());
        for handle in &sink_handles {
            context
                .stage_supervisors
                .insert(handle.stage_id(), handle.clone());
        }
        context.outstanding_children.insert(source);
        context.outstanding_children.extend(sinks);
        let publications = context.resources.publications.clone();
        let operational_failure = context.resources.failure.clone();

        // Hold an actual pipeline poll on one worker. Tokio's abort request
        // cannot destroy a future while that poll is still executing. The
        // other worker requests cancellation, then explicitly releases it.
        // Disconnect also releases the gate if the controller unwinds.
        let (entered, polling) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel::<()>();
        let mut entered = Some(entered);
        let signals = source_handle.signals.clone();
        context.resources.exits.get_mut().unwrap().push(
            std::future::poll_fn(move |_| {
                if let Some(entered) = entered.take() {
                    entered.send(()).unwrap();
                    assert!(
                        !matches!(
                            held.recv_timeout(Duration::from_secs(2)),
                            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                        ),
                        "controller did not release the held poll"
                    );
                }
                if publish_after_abort {
                    // Continue the same real supervisor poll after the owner
                    // has closed admission. The Start transition then attempts
                    // its actual pipeline publication before Tokio can destroy
                    // this still-executing future.
                    return Poll::Ready(E::Start);
                }
                match signals.0.borrow().exit.clone() {
                    Some(outcome) => Poll::Ready(E::ChildExited(StageExit {
                        stage_id: source,
                        outcome,
                    })),
                    None => Poll::Pending,
                }
            })
            .boxed(),
        );
        for sibling in &sink_handles {
            let sibling = sibling.clone();
            context
                .resources
                .exits
                .get_mut()
                .unwrap()
                .push(async move { E::ChildExited(sibling.wait_for_completion().await) }.boxed());
        }
        let extras = FlowHandleExtras {
            stage_cleanup: vec![
                source_handle.clone(),
                sink_handles[0].clone(),
                sink_handles[1].clone(),
            ],
            published_outcome: context.termination.published.clone(),
            metrics: context.resources.metrics.clone(),
            operational_failure: context.resources.failure.clone(),
            topology: None,
            flow_name: "held_parent_poll".into(),
            contract_attachments: None,
            ingress_evidence: None,
            source_phases: None,
            reproduced_transition: Default::default(),
            metrics_journals: None,
            stage_journals: vec![],
            system_journals: vec![journal.clone()],
            run_journals: crate::pipeline::RunJournals {
                flow_id: obzenflow_core::FlowId::new(),
                stage_journals: Vec::new(),
                system_journals: Vec::new(),
            },
            system_journal: Some(journal.clone()),
            pipeline_writer_id: system_id.into(),
            observations: context.observations.clone(),
            host_observations: Arc::new(NoObservations),
            liveness_snapshots: None,
            reader_positions: None,
            run_clock: Default::default(),
            run_substrate: obzenflow_core::journal::factory::RunSubstrateState::Ephemeral,
            flow_effective_config: None,
            archive_flow_evidence: Default::default(),
            feed_plan: Default::default(),
        };
        let initial = if publish_after_abort {
            S::ReadyForRun
        } else {
            S::Running
        };
        let initial_fsm = if publish_after_abort {
            PipelineFsmState::ReadyForRun
        } else {
            PipelineFsmState::Running
        };
        let (sender, receiver, watcher) = ChannelBuilder::new().build(initial);
        let supervisor = PipelineSupervisor::new(
            system_id,
            receiver,
            watcher.clone(),
            context.resources.failure.clone(),
        );
        let task = SupervisorTaskBuilder::new("held_pipeline_poll")
            .with_publications(context.resources.publications.clone())
            .spawn_self_supervised(supervisor, initial_fsm, context);
        let flow = FlowHandle::new(
            HandleBuilder::new()
                .with_event_sender(sender)
                .with_state_watcher(watcher)
                .with_supervisor_task(task)
                .build_standard()
                .unwrap(),
            extras,
        );
        let guard = lifecycle::guard_execution(&flow);
        tokio::time::timeout(Duration::from_secs(2), polling)
            .await
            .unwrap()
            .unwrap();
        if cause == "closed-publication" {
            guard.disarm();
            publications.close();
        } else if cause == "independent-child" {
            guard.disarm();
            assert!(flow.is_running());
            assert!(probes
                .iter()
                .all(|probe| probe.request_abort_count.load(Ordering::Relaxed) == 0));
            source_handle.request_abort();
            for handle in &sink_handles {
                handle.request_abort();
            }
        } else {
            if matches!(cause, "child-failure" | "publication-child-failure") {
                source_handle.signals.fail(source, "original child failure");
            }
            drop(guard);
        }
        let requests_during_poll = probes
            .each_ref()
            .map(|probe| probe.request_abort_count.load(Ordering::Relaxed));
        release.send(()).unwrap();
        if cause == "closed-publication" {
            tokio::time::timeout(Duration::from_secs(2), async {
                while operational_failure.get().is_none() {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("ordinary closed admission must remain an operational failure");
            // A later owner abort must not relabel the original closed-admission
            // failure as a consequence of cancellation.
            drop(lifecycle::guard_execution(&flow));
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            while flow.is_running() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let requests_before_join = probes
            .each_ref()
            .map(|probe| probe.request_abort_count.load(Ordering::Relaxed));
        let assisting_joins = probes
            .each_ref()
            .map(|probe| probe.abort_and_join_count.load(Ordering::Relaxed));
        for _ in 0..2 {
            let result = tokio::time::timeout(Duration::from_secs(2), lifecycle::wait(&flow))
                .await
                .unwrap();
            let error = result.unwrap_err();
            eprintln!("held parent poll cause={cause}: requests_during_poll={requests_during_poll:?}; requests_before_join={requests_before_join:?}; result={error:?}");
            let source = std::error::Error::source(&error).unwrap();
            if matches!(cause, "owner" | "owner-publication") {
                assert!(
                    matches!(
                        source.downcast_ref::<HandleError>(),
                        Some(HandleError::SupervisorAborted)
                    ),
                    "owner cancellation manufactured a failure: {error:?}"
                );
            } else if cause == "independent-child" {
                assert!(
                    matches!(
                        source.downcast_ref::<HandleError>(),
                        Some(HandleError::SupervisorFailed(_))
                    ),
                    "independent child cancellation must still fail: {error:?}"
                );
            } else if cause == "closed-publication" {
                let retained = operational_failure.get().unwrap();
                assert!(std::error::Error::source(retained).is_some_and(|cause| {
                    cause.is::<crate::supervised_base::publication::AdmissionClosed>()
                }));
                assert!(!publications.is_cancelled_admission(retained));
                let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&error);
                let mut retained_cause = false;
                while let Some(current) = cause {
                    retained_cause |= current
                        .is::<crate::supervised_base::publication::AdmissionClosed>()
                        || matches!(current.downcast_ref::<obzenflow_fsm::FsmError>(),
                            Some(obzenflow_fsm::FsmError::HandlerError(message))
                                if message == "publication admission is closed");
                    cause = current.source();
                }
                assert!(
                    retained_cause,
                    "original admission failure must survive later owner cancellation: {error:?}"
                );
            } else {
                assert!(
                    matches!(source.downcast_ref::<crate::stages::common::stage_handle::StageError>(), Some(crate::stages::common::stage_handle::StageError::Other(message)) if message == "original child failure"),
                    "{error:?}"
                );
            }
        }
        assert_eq!(
            requests_before_join, [1; 3],
            "context destruction must cancel the source and both siblings before assisting joins"
        );
        assert_eq!(
            assisting_joins, [0; 3],
            "observe the owner before assistance"
        );
        if cause != "independent-child" {
            assert_eq!(
                requests_during_poll, [0; 3],
                "the live parent must not race its own child's cancellation"
            );
            assert!(!journal
                .read_all_unordered()
                .await
                .unwrap()
                .iter()
                .any(|row| matches!(
                    &row.payload,
                    SystemFact::PipelineLifecycle(PipelineFact::Failed { .. })
                        | SystemFact::PipelineLifecycle(PipelineFact::Cancelled { .. })
                        | SystemFact::PipelineLifecycle(PipelineFact::Completed { .. })
                )));
        }
    }
}

pub async fn failure_remains_observable_while_child_cleanup_is_blocked(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let mut ctx = test_context(topology, system_id, journal.clone());
    let probe = ShutdownProbe::default();
    let sink_handle = owned_test_stage(sink, StageType::Sink, Some(probe.clone()));
    let signals = sink_handle.signals.clone();
    ctx.stage_supervisors.insert(sink, Arc::new(sink_handle));
    ctx.source_supervisors.insert(
        source,
        TestPipelineStageHandle::boxed(source, "source", StageType::FiniteSource),
    );
    let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
    signals.fail(sink, "original handler failure");
    wait_for_state(&mut states, "FailingChildren", |s| {
        matches!(s, S::FailingChildren { .. })
    })
    .await;
    sender.send(E::Cancel).await.unwrap();
    sender
        .send(E::Abort {
            reason: "later cancellation".into(),
        })
        .await
        .unwrap();
    tokio::task::yield_now().await;
    assert!(
        matches!(&*states.borrow(), S::FailingChildren { cause } if cause.contains("original handler failure"))
    );
    assert!(!task.is_finished());
    probe.completed.store(true, Ordering::Relaxed);
    probe.completed_notify.notify_waiters();
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("original handler failure"));
    let rows = journal.read_all_unordered().await.unwrap();
    assert_eq!(
        rows.iter()
            .filter(|r| matches!(
                &r.payload,
                SystemFact::PipelineLifecycle(PipelineFact::Failed { .. })
            ))
            .count(),
        1
    );
    assert!(!rows.iter().any(|r| matches!(
        &r.payload,
        SystemFact::PipelineLifecycle(PipelineFact::Cancelled { .. })
    )));
}

pub async fn contract_failure_cause_survives_child_observation_order(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::messaging::upstream_subscription::ContractFailure;
    use crate::stages::common::stage_handle::{StageError, StageFailure};
    use crate::stages::common::stage_lifecycle::{LifecycleExit, LifecycleFailure};
    use obzenflow_core::event::payloads::system_payload::PipelineLifecycleEvent;
    use obzenflow_core::event::types::{SeqNo, ViolationCause};
    use obzenflow_core::event::SystemPayload;

    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    for exit_first in [false, true] {
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let journal = new_system_journal(&mut *journals, system_id);
        let (topology, source, sink) = source_sink_topology_with_source();
        let mut ctx = test_context(topology, system_id, journal.clone());
        let sink_handle = owned_test_stage(sink, StageType::Sink, Some(ShutdownProbe::default()));
        let signals = sink_handle.signals.clone();
        ctx.stage_supervisors.insert(sink, Arc::new(sink_handle));
        ctx.source_supervisors.insert(
            source,
            TestPipelineStageHandle::boxed(source, "source", StageType::FiniteSource),
        );
        let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
        let mut states = watcher.subscribe();
        let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
        wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
        let expected = ViolationCause::SeqDivergence {
            advertised: Some(SeqNo(3)),
            reader: SeqNo(2),
        };
        let cause = StageError::Execution(Arc::new(ContractFailure {
            upstream: source,
            cause: expected.clone(),
        }));
        let exit = LifecycleExit::Failed(LifecycleFailure {
            cause: cause.clone(),
            snapshot: Default::default(),
        });
        if !exit_first {
            signals.0.send_modify(|result| {
                result.failure = Some(StageFailure {
                    stage_id: sink,
                    cause,
                    snapshot: Default::default(),
                })
            });
            wait_for_state(&mut states, "FailingChildren", |s| {
                matches!(s, S::FailingChildren { .. })
            })
            .await;
            sender.send(E::Cancel).await.unwrap();
            sender
                .send(E::Abort {
                    reason: "later cancellation".into(),
                })
                .await
                .unwrap();
            assert!(!task.is_finished());
        }
        // In the exit-first case no prompt failure is exposed by the child.
        signals.0.send_modify(|result| result.exit = Some(exit));
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(&*states.borrow(), S::Failed { failure_cause: Some(cause), .. } if cause == &expected)
        );
        let rows = journal.read_all_unordered().await.unwrap();
        let failures: Vec<_> = rows
            .iter()
            .filter_map(|row| match &row.payload {
                SystemPayload::PipelineLifecycle(PipelineLifecycleEvent::Failed {
                    reason,
                    failure_cause,
                    ..
                }) => Some((reason, failure_cause)),
                _ => None,
            })
            .collect();
        assert_eq!(failures.len(), 1);
        assert_eq!(failures[0].1.as_ref(), Some(&expected));
        assert!(failures[0].0.contains(&source.to_string()));
        assert!(failures[0].0.contains(&sink.to_string()));
    }
}

pub async fn terminal_publication_is_owned_until_settlement_and_failure_is_retained(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    for fail in [false, true] {
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let gate = Arc::new(TerminalAppendGate {
            entered: Default::default(),
            release: Default::default(),
            fail,
        });
        let mut journal = ControlledJournal::new(new_system_journal(&mut *journals, system_id));
        journal.gate_event = Some(|event| {
            matches!(
                &event.payload,
                SystemFact::PipelineLifecycle(
                    PipelineFact::Completed { .. }
                        | PipelineFact::Cancelled { .. }
                        | PipelineFact::Failed { .. }
                )
            )
        });
        journal.gate = Some(gate.clone());
        let journal = Arc::new(journal);
        let (topology, source, sink) = source_sink_topology_with_source();
        let mut ctx = test_context(topology, system_id, journal.clone());
        let source_handle = owned_test_stage(source, StageType::FiniteSource, None);
        let sink_handle = owned_test_stage(sink, StageType::Sink, None);
        let source_results = source_handle.signals.clone();
        let sink_results = sink_handle.signals.clone();
        ctx.source_supervisors
            .insert(source, Arc::new(source_handle));
        ctx.stage_supervisors.insert(sink, Arc::new(sink_handle));
        let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
        let mut states = watcher.subscribe();
        let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
        wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
        source_results.complete();
        sink_results.complete();
        tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
            .await
            .unwrap();
        assert_eq!(*states.borrow(), S::PublishingTerminal);
        sender.send(E::Cancel).await.unwrap();
        assert!(!task.is_finished());
        gate.release.notify_one();
        let result = tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            result.is_err(),
            fail,
            "terminal append determines the retained result"
        );
        assert!(states.borrow().is_terminal());
        let rows = journal.read_all_unordered().await.unwrap();
        assert_eq!(
            rows.iter()
                .filter(|r| matches!(
                    &r.payload,
                    SystemFact::PipelineLifecycle(PipelineFact::Completed { .. })
                ))
                .count(),
            usize::from(!fail)
        );
    }
}

pub async fn expired_graceful_stop_aborts_and_joins_without_a_fresh_cleanup_budget(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    for during_startup in [false, true] {
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let journal = new_system_journal(&mut *journals, system_id);
        let (topology, source, sink) = source_sink_topology_with_source();
        let mut ctx = test_context(topology, system_id, journal.clone());
        let probes = [ShutdownProbe::default(), ShutdownProbe::default()];
        let source_type = if during_startup {
            StageType::FiniteSource
        } else {
            StageType::InfiniteSource
        };
        let mut source_handle = owned_test_stage(source, source_type, Some(probes[0].clone()));
        source_handle.stall_drain = true;
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel();
        if during_startup {
            source_handle.start_gate = Some(StartGate {
                entered: std::sync::Mutex::new(Some(entered_tx)),
                release: tokio::sync::Mutex::new(Some(release_rx)),
                count: Default::default(),
            });
        }
        ctx.source_supervisors
            .insert(source, Arc::new(source_handle));
        ctx.stage_supervisors.insert(
            sink,
            Arc::new(owned_test_stage(
                sink,
                StageType::Sink,
                Some(probes[1].clone()),
            )),
        );
        let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
        let mut states = watcher.subscribe();
        let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
        if during_startup {
            tokio::time::timeout(Duration::from_secs(2), entered_rx)
                .await
                .expect("source start command entered")
                .unwrap();
            assert_eq!(*states.borrow(), S::StartingSources);
        } else {
            wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
        }
        sender
            .send(E::GracefulStop {
                timeout: Duration::from_millis(5),
            })
            .await
            .unwrap();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(&*states.borrow(), S::Cancelled { reason } if reason == crate::stages::common::stage_handle::STOP_REASON_TIMEOUT)
        );
        for probe in probes {
            assert!(probe.request_abort_count.load(Ordering::Relaxed) > 0);
            assert!(probe.wait_for_completion_count.load(Ordering::Relaxed) > 0);
        }
    }
}

/// A drain that finds a finishing source's mailbox closed is delivered, so the
/// stop escalates at its own deadline and never fails the run (FLOWIP-134i B19).
pub async fn graceful_stop_racing_source_completion_is_not_a_failure(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let mut ctx = test_context(topology, system_id, journal.clone());
    let mut source_handle = owned_test_stage(source, StageType::FiniteSource, None);
    source_handle.drain_mailbox_closed = true;
    let source_signals = source_handle.signals.clone();
    ctx.source_supervisors
        .insert(source, Arc::new(source_handle));
    ctx.stage_supervisors.insert(
        sink,
        Arc::new(owned_test_stage(sink, StageType::Sink, None)),
    );
    let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;

    sender
        .send(E::GracefulStop {
            timeout: Duration::from_millis(50),
        })
        .await
        .unwrap();
    wait_for_state(&mut states, "Draining", |s| matches!(s, S::Draining)).await;
    // The source finishes on its own after closing its mailbox.
    source_signals.complete();

    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(&*states.borrow(), S::Cancelled { reason } if reason == crate::stages::common::stage_handle::STOP_REASON_TIMEOUT)
    );
    let rows = journal.read_all_unordered().await.unwrap();
    assert!(!rows.iter().any(|r| matches!(
        &r.payload,
        SystemFact::PipelineLifecycle(PipelineFact::Failed { .. })
    )));
    let transitions = recorded_transitions(&rows);
    let stop = transitions
        .iter()
        .position(|(event, _)| *event == V::GracefulStop)
        .expect("the stop has its fact");
    assert_eq!(
        transitions[stop..stop + 2],
        [
            (V::GracefulStop, N::Draining),
            (V::GracefulStopExpired, N::CancellingChildren),
        ]
    );
}

/// A child failure during a graceful stop aborts by the stop's deadline, not
/// after the full shutdown timeout (FLOWIP-134i B19).
pub async fn failure_during_graceful_stop_aborts_by_the_graceful_deadline(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let mut ctx = test_context(topology, system_id, journal.clone());
    let mut source_handle = owned_test_stage(source, StageType::FiniteSource, None);
    source_handle.stall_drain = true;
    ctx.source_supervisors
        .insert(source, Arc::new(source_handle));
    let probe = ShutdownProbe::default();
    let sink_handle = owned_test_stage(sink, StageType::Sink, Some(probe.clone()));
    let sink_signals = sink_handle.signals.clone();
    ctx.stage_supervisors.insert(sink, Arc::new(sink_handle));
    let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;

    sender
        .send(E::GracefulStop {
            timeout: Duration::from_millis(50),
        })
        .await
        .unwrap();
    wait_for_state(&mut states, "Draining", |s| matches!(s, S::Draining)).await;
    sink_signals.fail(sink, "failure during graceful stop");
    wait_for_state(&mut states, "FailingChildren", |s| {
        matches!(s, S::FailingChildren { .. })
    })
    .await;

    // The sink ignores cancellation, so only the abort deadline ends the run.
    let error = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("abort at the graceful deadline, not the shutdown timeout")
        .unwrap()
        .unwrap_err();
    assert!(error.to_string().contains("failure during graceful stop"));
    assert!(probe.request_abort_count.load(Ordering::Relaxed) > 0);
}

pub async fn pipeline_recording_ended_records_cancelled(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::stages::common::stage_handle::STOP_REASON_RECORDING_ENDED;
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let mut ctx = test_context(topology, system_id, journal.clone());
    ctx.catch_up = Some(pending_catch_up(sink));
    ctx.source_supervisors.insert(
        source,
        Arc::new(owned_test_stage(source, StageType::FiniteSource, None)),
    );
    let sink_stage = owned_test_stage(sink, StageType::Sink, None);
    let sink_signals = sink_stage.signals.clone();
    ctx.stage_supervisors.insert(sink, Arc::new(sink_stage));
    let (_sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;

    sink_signals.acknowledge(StageMilestone::Held);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(&*states.borrow(), S::Cancelled { reason } if reason == STOP_REASON_RECORDING_ENDED)
    );
    let rows = journal.read_all_unordered().await.unwrap();
    assert!(recorded_transitions(&rows).contains(&(V::RecordingEnded, N::CancellingChildren)));
    assert!(rows.iter().any(|row| matches!(
        &row.payload,
        SystemFact::PipelineLifecycle(PipelineFact::StopAdmitted {
            admission: PipelineStopAdmission::Cancel {
                cause: PipelineCancellationCause::Requested
            }
        })
    )));
    assert!(rows.iter().any(|row| matches!(
        &row.payload,
        SystemFact::PipelineLifecycle(PipelineFact::Cancelled { reason, .. })
            if reason == STOP_REASON_RECORDING_ENDED
    )));
}

fn pending_catch_up(sink: obzenflow_core::StageId) -> crate::pipeline::fsm::SinkCatchUp {
    crate::pipeline::fsm::SinkCatchUp::Pending {
        stages: vec![obzenflow_core::id::StageKey::from("sink")],
        pending: std::collections::HashSet::from([sink]),
        held: Default::default(),
    }
}

fn row_position(
    rows: &[obzenflow_core::JournalRecord<SystemFact>],
    fact: fn(&SystemFact) -> bool,
) -> usize {
    rows.iter()
        .position(|row| fact(&row.payload))
        .expect("the system journal holds the row")
}

pub async fn pipeline_hold_before_running_records_cancelled(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::stages::common::stage_handle::STOP_REASON_RECORDING_ENDED;
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    for during_start in [true, false] {
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let gate = Arc::new(TerminalAppendGate {
            entered: Default::default(),
            release: Default::default(),
            fail: false,
        });
        let mut journal = ControlledJournal::new(new_system_journal(&mut *journals, system_id));
        if !during_start {
            journal.gate_event = Some(|event| {
                matches!(
                    &event.payload,
                    SystemFact::PipelineLifecycle(PipelineFact::Running { .. })
                )
            });
            journal.gate = Some(gate.clone());
        }
        let journal = Arc::new(journal);
        let (topology, source, sink) = source_sink_topology_with_source();
        let mut ctx = test_context(topology, system_id, journal.clone());
        ctx.catch_up = Some(pending_catch_up(sink));
        let mut source_stage = owned_test_stage(source, StageType::FiniteSource, None);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        if during_start {
            source_stage.start_gate = Some(StartGate {
                entered: std::sync::Mutex::new(Some(entered_tx)),
                release: tokio::sync::Mutex::new(Some(release_rx)),
                count: Default::default(),
            });
        }
        ctx.source_supervisors
            .insert(source, Arc::new(source_stage));
        let sink_stage = owned_test_stage(sink, StageType::Sink, None);
        let sink_signals = sink_stage.signals.clone();
        ctx.stage_supervisors.insert(sink, Arc::new(sink_stage));
        let (_sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
        let states = watcher.subscribe();
        let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
        if during_start {
            tokio::time::timeout(Duration::from_secs(2), entered_rx)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(*states.borrow(), S::StartingSources);
        } else {
            tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
                .await
                .unwrap();
            assert_eq!(*states.borrow(), S::PublishingRunning);
        }
        sink_signals.acknowledge(StageMilestone::Held);
        tokio::task::yield_now().await;
        if during_start {
            release_tx.send(()).unwrap();
        } else {
            gate.release.notify_one();
        }
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(
            matches!(&*states.borrow(), S::Cancelled { reason } if reason == STOP_REASON_RECORDING_ENDED),
            "the hold during start {during_start} ends the run"
        );
        let rows = journal.read_all_unordered().await.unwrap();
        assert!(
            row_position(&rows, |fact| matches!(
                fact,
                SystemFact::PipelineLifecycle(PipelineFact::Running { .. })
            )) < row_position(&rows, |fact| matches!(
                fact,
                SystemFact::PipelineLifecycle(PipelineFact::StopAdmitted {
                    admission: PipelineStopAdmission::Cancel {
                        cause: PipelineCancellationCause::Requested
                    }
                })
            ))
        );
        row_position(&rows, |fact| {
            matches!(
                fact,
                SystemFact::PipelineLifecycle(PipelineFact::Cancelled { reason, .. })
                    if reason == STOP_REASON_RECORDING_ENDED
            )
        });
    }
}

pub async fn catch_up_after_stop_publishes_evidence(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    use crate::id_conversions::StageIdExt;
    use crate::stages::common::stage_handle::STOP_REASON_RECORDING_ENDED;
    use obzenflow_topology::TopologyBuilder;
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let mut builder = TopologyBuilder::new();
    let ids = ["source", "transform", "sink"].map(|name| {
        obzenflow_core::StageId::from_topology_id(builder.add_stage(Some(name.into())))
    });
    let [source, transform, sink] = ids;
    let topology = Arc::new(builder.build_unchecked().expect("three-stage topology"));
    let mut ctx = test_context(topology, system_id, journal.clone());
    ctx.catch_up = Some(pending_catch_up(sink));
    ctx.source_supervisors.insert(
        source,
        Arc::new(owned_test_stage(source, StageType::FiniteSource, None)),
    );
    let transform_stage = owned_test_stage(transform, StageType::Transform, None);
    let transform_signals = transform_stage.signals.clone();
    ctx.stage_supervisors
        .insert(transform, Arc::new(transform_stage));
    let sink_stage = owned_test_stage(sink, StageType::Sink, None);
    let sink_signals = sink_stage.signals.clone();
    ctx.stage_supervisors.insert(sink, Arc::new(sink_stage));
    let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;

    transform_signals.acknowledge(StageMilestone::Held);
    sender
        .send(E::GracefulStop {
            timeout: Duration::from_secs(30),
        })
        .await
        .unwrap();
    wait_for_state(&mut states, "Draining", |s| matches!(s, S::Draining)).await;
    sink_signals.acknowledge(StageMilestone::CaughtUp);
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        matches!(&*states.borrow(), S::Cancelled { reason } if reason == STOP_REASON_RECORDING_ENDED)
    );
    let rows = journal.read_all_unordered().await.unwrap();
    let caught_up = row_position(&rows, |fact| {
        matches!(
            fact,
            SystemFact::PipelineLifecycle(PipelineFact::SinksCaughtUp { stages })
                if stages == &[obzenflow_core::id::StageKey::from("sink")]
        )
    });
    assert!(
        row_position(&rows, |fact| matches!(
            fact,
            SystemFact::PipelineLifecycle(PipelineFact::StopAdmitted {
                admission: PipelineStopAdmission::Graceful { .. }
            })
        )) < caught_up
    );
}

async fn exit_before_catch_up_report(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
    exit_errors: u64,
) -> (S, Vec<obzenflow_core::JournalRecord<SystemFact>>) {
    use crate::stages::common::stage_handle::{StageAck, StageExit};
    use crate::stages::common::stage_lifecycle::{LifecycleExit, StageSnapshot};
    use futures::FutureExt;
    use obzenflow_core::event::provenance::ExecutionAccounting;
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    let mut journals = make_journals();
    let system_id = SystemId::new();
    let journal = new_system_journal(&mut *journals, system_id);
    let (topology, source, sink) = source_sink_topology_with_source();
    let mut ctx = test_context(topology, system_id, journal.clone());
    ctx.catch_up = Some(pending_catch_up(sink));
    let source_stage = owned_test_stage(source, StageType::FiniteSource, None);
    let source_signals = source_stage.signals.clone();
    ctx.source_supervisors
        .insert(source, Arc::new(source_stage));
    let sink_stage = owned_test_stage(sink, StageType::Sink, None);
    let sink_signals = sink_stage.signals.clone();
    ctx.stage_supervisors.insert(sink, Arc::new(sink_stage));
    let exited = LifecycleExit::Completed(StageSnapshot {
        accounting: Box::new(ExecutionAccounting {
            errors_total: exit_errors,
            ..Default::default()
        }),
        causal_context: Default::default(),
    });
    let (exit_tx, exit_rx) = tokio::sync::oneshot::channel::<()>();
    let (report_tx, report_rx) = tokio::sync::oneshot::channel::<()>();
    let outcome = exited.clone();
    ctx.resources.exits.get_mut().unwrap().push(
        async move {
            exit_rx.await.unwrap();
            report_tx.send(()).unwrap();
            E::ChildExited(StageExit {
                stage_id: sink,
                outcome,
            })
        }
        .boxed(),
    );
    ctx.resources.catch_up_reports.get_mut().unwrap().push(
        async move {
            report_rx.await.unwrap();
            E::ChildCaughtUp(StageAck {
                stage_id: sink,
                milestone: StageMilestone::CaughtUp,
                snapshot: Default::default(),
            })
        }
        .boxed(),
    );
    let (_sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
    let mut states = watcher.subscribe();
    let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
    wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
    source_signals.complete();
    wait_for_state(&mut states, "Draining", |s| matches!(s, S::Draining)).await;
    exit_tx.send(()).unwrap();
    sink_signals
        .0
        .send_modify(|results| results.exit = Some(exited));
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let state = states.borrow().clone();
    (state, journal.read_all_unordered().await.unwrap())
}

pub async fn catch_up_after_exit_publishes_evidence(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let (state, rows) = exit_before_catch_up_report(make_journals, 0).await;
    assert_eq!(state, S::Drained);
    assert!(
        row_position(&rows, |fact| matches!(
            fact,
            SystemFact::PipelineLifecycle(PipelineFact::SinksCaughtUp { .. })
        )) < row_position(&rows, |fact| matches!(
            fact,
            SystemFact::PipelineLifecycle(PipelineFact::Completed { .. })
        ))
    );
}

pub async fn catch_up_after_exit_keeps_accounting(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let (state, rows) = exit_before_catch_up_report(make_journals, 2).await;
    assert_eq!(state, S::Drained);
    let errors = rows.iter().find_map(|row| match &row.payload {
        SystemFact::PipelineLifecycle(PipelineFact::Completed { metrics, .. }) => {
            Some(metrics.errors_total)
        }
        _ => None,
    });
    assert_eq!(
        errors,
        Some(2),
        "the completed row keeps the accounting of the exit"
    );
}

pub async fn pipeline_completed_rebuild_records_sinks_caught_up(
    make_journals: fn() -> Box<dyn FlowJournalFactory>,
) {
    let _lock = bootstrap_test_lock_async().await;
    let _guard = install_bootstrap_config(BootstrapConfig {
        startup_mode: StartupMode::Auto,
        ..Default::default()
    });
    for stopped in [false, true] {
        let mut journals = make_journals();
        let system_id = SystemId::new();
        let journal = new_system_journal(&mut *journals, system_id);
        let (topology, source, sink) = source_sink_topology_with_source();
        let mut ctx = test_context(topology, system_id, journal.clone());
        ctx.catch_up = Some(pending_catch_up(sink));
        let source_stage = owned_test_stage(source, StageType::FiniteSource, None);
        let source_signals = source_stage.signals.clone();
        ctx.source_supervisors
            .insert(source, Arc::new(source_stage));
        let sink_stage = owned_test_stage(sink, StageType::Sink, None);
        let sink_signals = sink_stage.signals.clone();
        ctx.stage_supervisors.insert(sink, Arc::new(sink_stage));
        let (sender, receiver, watcher) = ChannelBuilder::new().build(S::Created);
        let mut states = watcher.subscribe();
        let task = spawn_supervisor_loop(S::Created, system_id, ctx, receiver, watcher);
        wait_for_state(&mut states, "Running", |s| matches!(s, S::Running)).await;
        if stopped {
            sender
                .send(E::GracefulStop {
                    timeout: Duration::from_secs(30),
                })
                .await
                .unwrap();
        } else {
            source_signals.complete();
        }
        wait_for_state(&mut states, "Draining", |s| matches!(s, S::Draining)).await;
        sink_signals.acknowledge(StageMilestone::CaughtUp);
        sink_signals.complete();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(*states.borrow(), S::Drained, "stopped {stopped}");
        let rows = journal.read_all_unordered().await.unwrap();
        let caught_up = row_position(&rows, |fact| {
            matches!(
                fact,
                SystemFact::PipelineLifecycle(PipelineFact::SinksCaughtUp { .. })
            )
        });
        assert!(
            caught_up
                < row_position(&rows, |fact| matches!(
                    fact,
                    SystemFact::PipelineLifecycle(PipelineFact::Completed { .. })
                )),
            "stopped {stopped}"
        );
        if stopped {
            assert!(
                row_position(&rows, |fact| matches!(
                    fact,
                    SystemFact::PipelineLifecycle(PipelineFact::StopAdmitted {
                        admission: PipelineStopAdmission::Graceful { .. }
                    })
                )) < caught_up
            );
        }
    }
}
