// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::base::Supervisor;
use super::publication::PublicationScope;
use super::with_external_events::ExternalControlEvent;
use super::{
    ChannelBuilder, EventLoopDirective, ExternalEventMode, ExternalEventPolicy, HandleBuilder,
    HandlerSupervised, HandlerSupervisedWithExternalEvents, SelfSupervised,
    SelfSupervisedWithExternalEvents, SupervisorHandle, SupervisorTaskBuilder,
};
use crate::stages::common::stage_handle::discarded_control_details;
use obzenflow_core::event::payloads::supervisor_descriptor::SupervisorKind;
use obzenflow_core::event::CommandDiscardDisposition;
use obzenflow_core::{StageId, SystemId, WriterId};
use obzenflow_fsm::{
    fsm, EventVariant, FsmAction, FsmContext, FsmError, StateMachine, StateVariant, Transition,
};
use std::error::Error;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

mod cleanup;
mod terminal_commands;

#[derive(Clone, Debug, PartialEq, StateVariant)]
enum TestState {
    Running,
    Failed(String),
}

#[derive(Clone, Debug, EventVariant)]
enum TestEvent {
    Error(String),
}

#[derive(Clone, Debug)]
enum TestAction {
    MarkFailed,
}

struct TestContext {
    system_journal: Arc<terminal_commands::TestJournal>,
    failure_actions_executed: Arc<AtomicUsize>,
    publications: Arc<PublicationScope>,
}

impl FsmContext for TestContext {}

impl TestContext {
    fn assert_publication_owner(&self) {
        let current = PublicationScope::current().expect("the `run()` loop must install its owner");
        assert!(Arc::ptr_eq(&self.publications, &current));
    }
}

#[async_trait::async_trait]
impl FsmAction for TestAction {
    type Context = TestContext;

    async fn execute(&self, ctx: &mut Self::Context) -> Result<(), FsmError> {
        ctx.assert_publication_owner();
        match self {
            TestAction::MarkFailed => {
                ctx.failure_actions_executed.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }
    }
}

fn build_test_machine(
    initial_state: TestState,
) -> StateMachine<TestState, TestEvent, TestContext, TestAction> {
    fsm! {
        state: TestState;
        event: TestEvent;
        context: TestContext;
        action: TestAction;
        initial: initial_state;

        state TestState::Running {
            on TestEvent::Error => |_state: &TestState, event: &TestEvent, _ctx: &mut TestContext| {
                let msg = match event {
                    TestEvent::Error(msg) => msg.clone(),
                };
                Box::pin(async move {
                    Ok(Transition {
                        next_state: TestState::Failed(msg),
                        actions: vec![TestAction::MarkFailed],
                    })
                })
            };
        }

        state TestState::Failed {
            on TestEvent::Error => |state: &TestState, _event: &TestEvent, _ctx: &mut TestContext| {
                let state = state.clone();
                Box::pin(async move {
                    Ok(Transition {
                        next_state: state,
                        actions: vec![],
                    })
                })
            };
        }
    }
}

struct TestSelfSupervisor {
    name: String,
}

impl Supervisor for TestSelfSupervisor {
    type State = TestState;
    type Event = TestEvent;
    type Context = TestContext;
    type Action = TestAction;

    fn build_state_machine(
        &self,
        initial_state: Self::State,
    ) -> StateMachine<Self::State, Self::Event, Self::Context, Self::Action> {
        build_test_machine(initial_state)
    }

    fn supervisor_kind(&self) -> SupervisorKind {
        SupervisorKind::Pipeline
    }

    fn registration(
        &self,
        context: &Self::Context,
        descriptor: obzenflow_core::event::payloads::supervisor_descriptor::SupervisorDescriptor,
    ) -> crate::supervised_base::base::Registration {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            context.system_journal.clone();
        crate::supervised_base::base::register_system(journal, self.writer_id(), descriptor)
    }

    fn transition_record(
        &self,
        context: &Self::Context,
        transition: obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact,
    ) -> crate::supervised_base::base::TransitionRecord {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            context.system_journal.clone();
        crate::supervised_base::base::record_system_transition(
            journal,
            self.writer_id(),
            self.supervisor_kind(),
            transition,
        )
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl SelfSupervised for TestSelfSupervisor {
    async fn dispatch_state(
        &mut self,
        state: &Self::State,
        context: &mut Self::Context,
    ) -> Result<EventLoopDirective<Self::Event>, Box<dyn Error + Send + Sync>> {
        context.assert_publication_owner();
        match state {
            TestState::Running => Err("dispatch_state boom".into()),
            TestState::Failed(_) => Ok(EventLoopDirective::Terminate),
        }
    }

    fn writer_id(&self) -> WriterId {
        WriterId::from(SystemId::new_const(1))
    }

    fn event_for_action_error(&self, msg: String) -> Self::Event {
        TestEvent::Error(msg)
    }
}

struct TestHandlerSupervisor {
    name: String,
    stage_id: StageId,
}

impl Supervisor for TestHandlerSupervisor {
    type State = TestState;
    type Event = TestEvent;
    type Context = TestContext;
    type Action = TestAction;

    fn build_state_machine(
        &self,
        initial_state: Self::State,
    ) -> StateMachine<Self::State, Self::Event, Self::Context, Self::Action> {
        build_test_machine(initial_state)
    }

    fn supervisor_kind(&self) -> SupervisorKind {
        SupervisorKind::Transform
    }

    fn registration(
        &self,
        context: &Self::Context,
        descriptor: obzenflow_core::event::payloads::supervisor_descriptor::SupervisorDescriptor,
    ) -> crate::supervised_base::base::Registration {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            context.system_journal.clone();
        crate::supervised_base::base::register_system(journal, self.writer_id(), descriptor)
    }

    fn transition_record(
        &self,
        context: &Self::Context,
        transition: obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact,
    ) -> crate::supervised_base::base::TransitionRecord {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            context.system_journal.clone();
        crate::supervised_base::base::record_system_transition(
            journal,
            self.writer_id(),
            self.supervisor_kind(),
            transition,
        )
    }

    fn name(&self) -> &str {
        &self.name
    }
}

#[async_trait::async_trait]
impl HandlerSupervised for TestHandlerSupervisor {
    type Handler = ();

    async fn dispatch_state(
        &mut self,
        state: &Self::State,
        context: &mut Self::Context,
    ) -> Result<EventLoopDirective<Self::Event>, Box<dyn Error + Send + Sync>> {
        context.assert_publication_owner();
        match state {
            TestState::Running => Err("dispatch_state boom".into()),
            TestState::Failed(_) => Ok(EventLoopDirective::Terminate),
        }
    }

    fn writer_id(&self) -> WriterId {
        WriterId::from(self.stage_id)
    }

    fn event_for_action_error(&self, msg: String) -> Self::Event {
        TestEvent::Error(msg)
    }
}

#[test]
fn supervision_traits_remain_obzenflow_fsm_backed() {
    type Machine<S> = StateMachine<
        <S as Supervisor>::State,
        <S as Supervisor>::Event,
        <S as Supervisor>::Context,
        <S as Supervisor>::Action,
    >;

    fn handler_contract<S: HandlerSupervised>() -> fn(&S, S::State) -> Machine<S> {
        <S as Supervisor>::build_state_machine
    }

    fn self_contract<S: SelfSupervised>() -> fn(&S, S::State) -> Machine<S> {
        <S as Supervisor>::build_state_machine
    }

    handler_contract::<TestHandlerSupervisor>();
    self_contract::<TestSelfSupervisor>();
}

#[tokio::test]
async fn dispatch_state_error_drives_fsm_failure_path_self_supervised() {
    let completion_writes = Arc::new(AtomicUsize::new(0));
    let failure_actions_executed = Arc::new(AtomicUsize::new(0));
    let publications = PublicationScope::new();

    let supervisor = TestSelfSupervisor {
        name: "test-self-supervisor".to_string(),
    };
    let ctx = TestContext {
        system_journal: Arc::new(
            terminal_commands::TestJournal::default()
                .with_owner(obzenflow_core::JournalOwner::system(SystemId::new_const(1))),
        ),
        failure_actions_executed: failure_actions_executed.clone(),
        publications: publications.clone(),
    };

    let (sender, _receiver, watcher) = ChannelBuilder::new().build(TestState::Running);
    let task = SupervisorTaskBuilder::new("test-self-supervisor")
        .with_publications(publications)
        .spawn_self_supervised(supervisor, TestState::Running, ctx);
    let handle = HandleBuilder::<TestEvent, _>::new()
        .with_event_sender(sender)
        .with_state_watcher(watcher)
        .with_supervisor_task(task)
        .build_standard()
        .unwrap();
    let result = handle.wait_for_completion().await;
    assert!(result.is_ok());
    assert_eq!(failure_actions_executed.load(Ordering::Relaxed), 1);
    assert_eq!(completion_writes.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn dispatch_state_error_drives_fsm_failure_path_handler_supervised() {
    let completion_writes = Arc::new(AtomicUsize::new(0));
    let failure_actions_executed = Arc::new(AtomicUsize::new(0));
    let publications = PublicationScope::new();

    let supervisor = TestHandlerSupervisor {
        name: "test-handler-supervisor".to_string(),
        stage_id: StageId::new_const(1),
    };
    let ctx = TestContext {
        system_journal: Arc::new(terminal_commands::TestJournal::default()),
        failure_actions_executed: failure_actions_executed.clone(),
        publications: publications.clone(),
    };

    let (sender, _receiver, watcher) = ChannelBuilder::new().build(TestState::Running);
    let task = SupervisorTaskBuilder::new("test-handler-supervisor")
        .with_publications(publications)
        .spawn_handler_supervised(supervisor, TestState::Running, ctx);
    let handle = HandleBuilder::<TestEvent, _>::new()
        .with_event_sender(sender)
        .with_state_watcher(watcher)
        .with_supervisor_task(task)
        .build_standard()
        .unwrap();
    let result = handle.wait_for_completion().await;
    assert!(result.is_ok());
    assert_eq!(failure_actions_executed.load(Ordering::Relaxed), 1);
    assert_eq!(completion_writes.load(Ordering::Relaxed), 0);
}

#[derive(Clone, Debug, PartialEq, StateVariant)]
enum ExternalEventTestState {
    Created,
    Materializing,
    Running,
    Drained,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, EventVariant)]
enum ExternalEventTestEvent {
    Initialize,
    Error(String),
}

impl ExternalControlEvent for ExternalEventTestEvent {
    fn discard_details(&self) -> (CommandDiscardDisposition, Option<String>) {
        discarded_control_details(match self {
            Self::Error(error) => Some(error.as_str()),
            _ => None,
        })
    }
}

#[derive(Clone, Debug)]
enum ExternalEventTestAction {
    Noop,
}

#[async_trait::async_trait]
impl FsmAction for ExternalEventTestAction {
    type Context = ExternalEventTestContext;

    async fn execute(&self, _ctx: &mut Self::Context) -> Result<(), FsmError> {
        match self {
            ExternalEventTestAction::Noop => Ok(()),
        }
    }
}

#[derive(Default)]
struct ExternalEventTestContext;

impl FsmContext for ExternalEventTestContext {}

struct ExternalEventTestSelfSupervisor {
    name: String,
    dispatch_calls: Arc<AtomicUsize>,
}

impl Supervisor for ExternalEventTestSelfSupervisor {
    type State = ExternalEventTestState;
    type Event = ExternalEventTestEvent;
    type Context = ExternalEventTestContext;
    type Action = ExternalEventTestAction;

    fn build_state_machine(
        &self,
        _initial_state: Self::State,
    ) -> StateMachine<Self::State, Self::Event, Self::Context, Self::Action> {
        panic!("not required for wrapper dispatch_state tests");
    }

    fn supervisor_kind(&self) -> SupervisorKind {
        SupervisorKind::Pipeline
    }

    fn registration(
        &self,
        _context: &Self::Context,
        descriptor: obzenflow_core::event::payloads::supervisor_descriptor::SupervisorDescriptor,
    ) -> crate::supervised_base::base::Registration {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            Arc::new(
                terminal_commands::TestJournal::default()
                    .with_owner(obzenflow_core::JournalOwner::system(SystemId::new_const(1))),
            );
        crate::supervised_base::base::register_system(journal, self.writer_id(), descriptor)
    }

    fn transition_record(
        &self,
        _context: &Self::Context,
        transition: obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact,
    ) -> crate::supervised_base::base::TransitionRecord {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            Arc::new(
                terminal_commands::TestJournal::default()
                    .with_owner(obzenflow_core::JournalOwner::system(SystemId::new_const(1))),
            );
        crate::supervised_base::base::record_system_transition(
            journal,
            self.writer_id(),
            self.supervisor_kind(),
            transition,
        )
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl ExternalEventPolicy for ExternalEventTestSelfSupervisor {
    fn external_event_mode(state: &Self::State) -> ExternalEventMode {
        match state {
            ExternalEventTestState::Created => ExternalEventMode::Block,
            ExternalEventTestState::Materializing => ExternalEventMode::Defer,
            ExternalEventTestState::Drained | ExternalEventTestState::Failed(_) => {
                ExternalEventMode::CloseAndRecord
            }
            ExternalEventTestState::Running => ExternalEventMode::Poll,
        }
    }

    fn on_external_event_channel_closed(state: &Self::State) -> Option<Self::Event> {
        if matches!(
            state,
            ExternalEventTestState::Drained | ExternalEventTestState::Failed(_)
        ) {
            None
        } else {
            Some(ExternalEventTestEvent::Error(
                "External control channel closed".to_string(),
            ))
        }
    }
}

#[async_trait::async_trait]
impl SelfSupervised for ExternalEventTestSelfSupervisor {
    async fn dispatch_state(
        &mut self,
        _state: &Self::State,
        _context: &mut Self::Context,
    ) -> Result<EventLoopDirective<Self::Event>, Box<dyn Error + Send + Sync>> {
        self.dispatch_calls.fetch_add(1, Ordering::Relaxed);
        Ok(EventLoopDirective::Continue)
    }

    fn writer_id(&self) -> WriterId {
        WriterId::from(SystemId::new_const(1))
    }

    fn event_for_action_error(&self, msg: String) -> Self::Event {
        ExternalEventTestEvent::Error(msg)
    }
}

struct ExternalEventTestHandlerSupervisor {
    name: String,
    dispatch_calls: Arc<AtomicUsize>,
    stage_id: StageId,
}

impl Supervisor for ExternalEventTestHandlerSupervisor {
    type State = ExternalEventTestState;
    type Event = ExternalEventTestEvent;
    type Context = ExternalEventTestContext;
    type Action = ExternalEventTestAction;

    fn build_state_machine(
        &self,
        _initial_state: Self::State,
    ) -> StateMachine<Self::State, Self::Event, Self::Context, Self::Action> {
        panic!("not required for wrapper dispatch_state tests");
    }

    fn supervisor_kind(&self) -> SupervisorKind {
        SupervisorKind::Transform
    }

    fn registration(
        &self,
        _context: &Self::Context,
        descriptor: obzenflow_core::event::payloads::supervisor_descriptor::SupervisorDescriptor,
    ) -> crate::supervised_base::base::Registration {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            Arc::new(terminal_commands::TestJournal::default());
        crate::supervised_base::base::register_system(journal, self.writer_id(), descriptor)
    }

    fn transition_record(
        &self,
        _context: &Self::Context,
        transition: obzenflow_core::event::payloads::supervisor_transition::SupervisorTransitionFact,
    ) -> crate::supervised_base::base::TransitionRecord {
        let journal: Arc<dyn obzenflow_core::Journal<obzenflow_core::event::SystemEvent>> =
            Arc::new(terminal_commands::TestJournal::default());
        crate::supervised_base::base::record_system_transition(
            journal,
            self.writer_id(),
            self.supervisor_kind(),
            transition,
        )
    }

    fn name(&self) -> &str {
        &self.name
    }
}

impl ExternalEventPolicy for ExternalEventTestHandlerSupervisor {
    fn external_event_mode(state: &Self::State) -> ExternalEventMode {
        <ExternalEventTestSelfSupervisor as ExternalEventPolicy>::external_event_mode(state)
    }

    fn on_external_event_channel_closed(state: &Self::State) -> Option<Self::Event> {
        <ExternalEventTestSelfSupervisor as ExternalEventPolicy>::on_external_event_channel_closed(
            state,
        )
    }
}

#[async_trait::async_trait]
impl HandlerSupervised for ExternalEventTestHandlerSupervisor {
    type Handler = ();

    async fn dispatch_state(
        &mut self,
        _state: &Self::State,
        _context: &mut Self::Context,
    ) -> Result<EventLoopDirective<Self::Event>, Box<dyn Error + Send + Sync>> {
        self.dispatch_calls.fetch_add(1, Ordering::Relaxed);
        Ok(EventLoopDirective::Continue)
    }

    fn writer_id(&self) -> WriterId {
        WriterId::from(self.stage_id)
    }

    fn event_for_action_error(&self, msg: String) -> Self::Event {
        ExternalEventTestEvent::Error(msg)
    }
}

#[tokio::test]
async fn with_external_events_disconnected_maps_to_error_event() {
    for terminal in [
        ExternalEventTestState::Drained,
        ExternalEventTestState::Failed("x".to_string()),
    ] {
        assert!(matches!(
            <ExternalEventTestSelfSupervisor as ExternalEventPolicy>::external_event_mode(
                &terminal
            ),
            ExternalEventMode::CloseAndRecord
        ));
        assert!(
            <ExternalEventTestSelfSupervisor as ExternalEventPolicy>::on_external_event_channel_closed(
                &terminal
            )
            .is_none()
        );
    }
    ExternalEventTestAction::Noop
        .execute(&mut ExternalEventTestContext)
        .await
        .unwrap();

    // SelfSupervised wrapper
    let (sender, receiver, watcher) =
        ChannelBuilder::<ExternalEventTestEvent, ExternalEventTestState>::new()
            .build(ExternalEventTestState::Created);
    drop(sender);

    let dispatch_calls = Arc::new(AtomicUsize::new(0));
    let inner = ExternalEventTestSelfSupervisor {
        name: "test-self-with-external-events".to_string(),
        dispatch_calls: dispatch_calls.clone(),
    };
    let mut sup = SelfSupervisedWithExternalEvents::new(inner, receiver, watcher);
    let mut ctx = ExternalEventTestContext;

    let created = sup
        .dispatch_state(&ExternalEventTestState::Created, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(
        created,
        EventLoopDirective::Transition(ExternalEventTestEvent::Error(_))
    ));

    let running = sup
        .dispatch_state(&ExternalEventTestState::Running, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(
        running,
        EventLoopDirective::Transition(ExternalEventTestEvent::Error(_))
    ));
    assert_eq!(dispatch_calls.load(Ordering::Relaxed), 0);

    // HandlerSupervised wrapper
    let (sender, receiver, watcher) =
        ChannelBuilder::<ExternalEventTestEvent, ExternalEventTestState>::new()
            .build(ExternalEventTestState::Created);
    drop(sender);

    let dispatch_calls = Arc::new(AtomicUsize::new(0));
    let inner = ExternalEventTestHandlerSupervisor {
        name: "test-handler-with-external-events".to_string(),
        dispatch_calls: dispatch_calls.clone(),
        stage_id: StageId::new_const(1),
    };
    let mut sup = HandlerSupervisedWithExternalEvents::new(
        inner,
        receiver,
        watcher,
        crate::supervised_base::with_external_events::stage_commands(
            Arc::new(terminal_commands::TestJournal::default()),
            obzenflow_core::event::provenance::FlowContext::new(
                "external-events",
                StageId::new_const(1),
            ),
        ),
    );
    let mut ctx = ExternalEventTestContext;

    let created = sup
        .dispatch_state(&ExternalEventTestState::Created, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(
        created,
        EventLoopDirective::Transition(ExternalEventTestEvent::Error(_))
    ));

    let running = sup
        .dispatch_state(&ExternalEventTestState::Running, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(
        running,
        EventLoopDirective::Transition(ExternalEventTestEvent::Error(_))
    ));
    assert_eq!(dispatch_calls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn with_external_events_defer_mode_preserves_commands_for_later_execution() {
    let (sender, receiver, watcher) =
        ChannelBuilder::<ExternalEventTestEvent, ExternalEventTestState>::new()
            .build(ExternalEventTestState::Materializing);

    sender
        .send(ExternalEventTestEvent::Initialize)
        .await
        .unwrap();

    let dispatch_calls = Arc::new(AtomicUsize::new(0));
    let inner = ExternalEventTestSelfSupervisor {
        name: "test-self-defer-mode".to_string(),
        dispatch_calls: dispatch_calls.clone(),
    };
    let mut sup = SelfSupervisedWithExternalEvents::new(inner, receiver, watcher);
    let mut ctx = ExternalEventTestContext;

    let deferred = sup
        .dispatch_state(&ExternalEventTestState::Materializing, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(deferred, EventLoopDirective::Continue));
    assert_eq!(dispatch_calls.load(Ordering::Relaxed), 1);

    let queued = sup
        .dispatch_state(&ExternalEventTestState::Running, &mut ctx)
        .await
        .unwrap();
    assert!(matches!(
        queued,
        EventLoopDirective::Transition(ExternalEventTestEvent::Initialize)
    ));
    assert_eq!(
        dispatch_calls.load(Ordering::Relaxed),
        1,
        "poll mode must not delegate when an external event is ready"
    );
}

#[tokio::test]
async fn deferred_commands_keep_payloads_and_causal_context_until_admission() {
    use super::with_external_events::CommandMailbox;
    use crate::supervised_base::publication;
    use obzenflow_core::event::{CausalFrontier, ChainEventFactory};
    let first = crate::testing::causal_fixture::committed_input(
        obzenflow_core::JournalWriterId::new(),
        ChainEventFactory::data_event(
            StageId::new().into(),
            "command.first",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        ),
    );
    let second = crate::testing::causal_fixture::committed_input(
        obzenflow_core::JournalWriterId::new(),
        ChainEventFactory::data_event(
            StageId::new().into(),
            "command.second",
            std::num::NonZeroU32::MIN,
            serde_json::json!({}),
        ),
    );
    let (sender, receiver, _) = ChannelBuilder::new().build(());
    publication::with_snapshot(CausalFrontier::from_record(&first).unwrap(), async {
        sender
            .send(ExternalEventTestEvent::Error("first".into()))
            .await
    })
    .await
    .unwrap();
    publication::with_snapshot(CausalFrontier::from_record(&second).unwrap(), async {
        sender
            .send(ExternalEventTestEvent::Error("second".into()))
            .await
    })
    .await
    .unwrap();
    sender
        .send(ExternalEventTestEvent::Initialize)
        .await
        .unwrap();
    let mut mailbox = CommandMailbox::from(receiver);
    let owner = PublicationScope::new();
    owner
        .enter(async {
            assert_eq!(
                mailbox
                    .recv(|event| matches!(event, ExternalEventTestEvent::Initialize))
                    .await,
                Some(ExternalEventTestEvent::Initialize)
            );
            assert_eq!(
                publication::capture()
                    .clock()
                    .get(&first.causal_coordinate()),
                0
            );
            assert_eq!(
                publication::capture()
                    .clock()
                    .get(&second.causal_coordinate()),
                0
            );
            assert_eq!(
                mailbox.recv(|_| true).await,
                Some(ExternalEventTestEvent::Error("first".into()))
            );
            assert_eq!(
                publication::capture()
                    .clock()
                    .get(&first.causal_coordinate()),
                1
            );
            assert_eq!(
                publication::capture()
                    .clock()
                    .get(&second.causal_coordinate()),
                0
            );
            assert_eq!(
                mailbox.recv(|_| true).await,
                Some(ExternalEventTestEvent::Error("second".into()))
            );
            assert_eq!(
                publication::capture()
                    .clock()
                    .get(&second.causal_coordinate()),
                1
            );
        })
        .await;
}
