// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! FLOWIP-134i B4: the durable execution contract test.
//!
//! A flow with a real external effect ends naturally, stops on SIGTERM or dies
//! on SIGKILL, and the supported verb reproduces the uninterrupted outcome
//! without repeating a committed effect. The test has Jepsen's shape: a
//! workload (two YAML order channels into `payment.authorize`), an
//! independently recorded external history (the gateway's ledger), a fault
//! injector (signals sent only once a journal predicate holds) and a checker
//! (I1 to I10, over every archive and the lineage it belongs to). Each
//! scenario keeps its archives, gateway ledger and receipts under
//! `target/durable-execution-contract/<scenario>`.
//!
//! FLOWIP-084l adds HTTP rows: the web channel becomes hosted ingress, the
//! parent keeps a sender ledger that survives the server, and I11 checks
//! every answer against the journal. FLOWIP-122i's I12 checks that only hosted
//! ingress reattaches, recording that its sender redelivers.

#![cfg(unix)]

#[path = "../examples/payment_gateway_resilience/support.rs"]
pub mod gateway_demo;

#[path = "../examples/flash_sale_allocation/support.rs"]
pub mod flash_sale_demo;

#[path = "../examples/csv_demo_support_sla/scripted.rs"]
mod scripted_tickets;
#[path = "../examples/csv_demo_support_sla/domain.rs"]
pub mod support_sla_demo;

#[path = "support/fake_ai.rs"]
pub mod fake_ai;

use async_trait::async_trait;
use gateway_demo::domain::{
    CustomerOrderPlaced, PaymentAuthorized, PaymentDeclineReason, PaymentDeclined,
    PaymentMethodState,
};
use gateway_demo::gateway::ProcessorResponse;
use obzenflow::application::ingress::{IngestionConfig, IngressRefusalReason, IngressTiming};
use obzenflow::application::{
    verify_call_logs, CallLogCheck, CallLogLimit, CallLogVerdict, FlowApplication, HostedIngress,
};
use obzenflow::commands::perform;
use obzenflow::effects::simulated::CallLog;
use obzenflow::effects::{
    EffectContext, EffectError, Effects, IdempotencyKey, Keyed, StageCompletion,
};
use obzenflow::error::HandlerError;
use obzenflow::events::{source_channel, subscribe, IngressDecoder, SourceSender};
use obzenflow::flow::{
    effectful_transform, flow, sink, source, stateful, FlowBuildError, FlowDefinition,
};
use obzenflow::journal::disk_journals;
use obzenflow::journal::read::{
    open_disk_run, ChainPayload, ExecutionPayload, FlowControlPayload, PipelineLifecycleEvent,
    RunJournalKind, RunOutcome, RunRecord, RunRecordData, SystemPayload,
};
use obzenflow::journal::EffectOutcomePayload;
use obzenflow::journal::JournalRecord;
use obzenflow::queries::FiniteRead;
use obzenflow::schema::{outcome, TypedPayload};
use obzenflow::stages::sinks::DiscardSink;
use obzenflow::stages::sources::{
    YamlDecodeError, YamlDecoder, YamlRecord, YamlSelection, YamlSource,
};
use obzenflow::stages::stateful::{Accumulator, OnEOF, StatefulWithEmission};
use obzenflow::stages::transforms::EffectfulTransformHandler;
use obzenflow::systems::Port;
use obzenflow_core::event::observability::{FlowLatency, ObservabilityContext};
use obzenflow_core::event::payloads::execution_payload::{ReattachGuarantee, SourceReattachedFact};
use obzenflow_core::event::payloads::flow_control_payload::EofKind;
use obzenflow_core::event::payloads::supervisor_transition::{
    SupervisorEventName, SupervisorTransitionFact,
};
use obzenflow_core::event::vector_clock::CausalOrderingService;
use obzenflow_core::event::CorrelationContext;
use obzenflow_core::EventId;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::process::ExitStatus;
use std::time::{Duration, Instant};
use sysinfo::{Pid, PidExt, ProcessExt, Signal, System, SystemExt};

const ROOT: &str = "target/durable-execution-contract";
const CHILD: &str = "durable_execution_contract_child";
const PLAN: &str = "OBZENFLOW_134I_CONTRACT_PLAN";
/// The store channel's third record fails to decode, before the first cut.
const INVALID_ORDER: &str = "S-BAD";
const FIRST_AFTER_INVALID: &str = "S-03";
/// Held after its charge at the first cut, then re-executed by each resume of
/// S4's archive.
const FIRST_CUT: &str = "S-12";
/// Held inside S4's resumed run once its reconstruction completes (S5).
const SECOND_CUT: &str = "S-18";
const DECLINES: [(&str, &str); 3] = [
    ("S-05", "InsufficientFunds"),
    ("S-14", "AddressMismatch"),
    ("S-21", "InsufficientFunds"),
];
const AUTHORIZED: &str = "authorized";
const DECLINED: &str = "declined";
const HTTP_BASE: &str = "/api/orders";
/// Refused at admission in the run that receives it (I2).
const INVALID_HTTP_ORDER: &str = "W-BAD";
/// How long a sender probing for a stall waits before it gives up. Every
/// other send waits for the server's answer, which a resumed run may delay
/// until its catch-up frees the web edge's window.
const PATIENCE: Duration = Duration::from_secs(1);
/// The server answers by its acknowledgement deadline; this only bounds a
/// server that never answers.
const ANSWER: Duration = Duration::from_secs(IngressTiming::DEFAULT_ACK_DEADLINE.as_secs() + 5);
const SETTLE_ATTEMPTS: usize = 3;

// ---------------------------------------------------------------------------
// Workload: 6 web orders that finish early, 23 store orders and one invalid
// store record.

fn web_ids() -> Vec<String> {
    (1..=6).map(|n| format!("W-{n:02}")).collect()
}

fn store_ids() -> Vec<String> {
    (1..=23).map(|n| format!("S-{n:02}")).collect()
}

fn valid_ids() -> BTreeSet<String> {
    web_ids().into_iter().chain(store_ids()).collect()
}

/// Enough HTTP orders to fill the web edge's window twice before the last run.
fn http_ids() -> Vec<String> {
    (1..=14).map(|n| format!("W-{n:02}")).collect()
}

fn decision(order_id: &str) -> &'static str {
    if DECLINES.iter().any(|(declined, _)| *declined == order_id) {
        DECLINED
    } else {
        AUTHORIZED
    }
}

fn order_yaml(order_id: &str, channel: &str, amount_cents: &str, state: &str) -> String {
    format!(
        "  - order_id: {order_id}\n    customer_id: C-{order_id}\n    channel: {channel}\n    \
         amount_cents: {amount_cents}\n    payment_method_state: {state}\n    phase: Warmup\n"
    )
}

fn web_input() -> String {
    let orders: String = web_ids()
        .iter()
        .enumerate()
        .map(|(index, id)| order_yaml(id, "Web", &(1_000 + 10 * index).to_string(), "Valid"))
        .collect();
    format!("web_orders:\n{orders}")
}

fn store_input() -> String {
    let mut orders = String::new();
    for (index, id) in store_ids().iter().enumerate() {
        if index == 2 {
            orders.push_str(&order_yaml(INVALID_ORDER, "Store", "not-a-number", "Valid"));
        }
        let state = DECLINES
            .iter()
            .find(|(declined, _)| declined == id)
            .map_or("Valid", |(_, state)| state);
        orders.push_str(&order_yaml(
            id,
            "Store",
            &(2_000 + 10 * index).to_string(),
            state,
        ));
    }
    format!("store_orders:\n{orders}")
}

#[derive(Clone, Debug)]
struct OrderYaml;

impl YamlDecoder for OrderYaml {
    type Output = CustomerOrderPlaced;

    fn decode(&self, record: YamlRecord<'_>) -> Result<CustomerOrderPlaced, YamlDecodeError> {
        record.deserialize()
    }
}

fn orders(path: PathBuf, pointer: &str) -> YamlSource<OrderYaml> {
    YamlSource::builder(OrderYaml)
        .path(path)
        .selection(YamlSelection::SequenceAt(pointer.into()))
        .batch_size(1)
        .build()
        .expect("the order channel is configured")
}

#[derive(Clone, Debug)]
struct HttpOrders;

impl IngressDecoder for HttpOrders {
    type Output = CustomerOrderPlaced;
}

/// One posted order; the invalid one carries an amount that cannot decode.
fn http_order(order_id: &str) -> serde_json::Value {
    let amount_cents = if order_id == INVALID_HTTP_ORDER {
        json!("not-a-number")
    } else {
        json!(1_000)
    };
    json!({
        "event_type": CustomerOrderPlaced::event_type_name(),
        "data": {
            "order_id": order_id,
            "customer_id": format!("C-{order_id}"),
            "channel": "Web",
            "amount_cents": amount_cents,
            "payment_method_state": "Valid",
            "phase": "Warmup",
        },
    })
}

/// The web channel: a YAML file in 134i's histories, hosted HTTP ingress in
/// 084l's.
enum WebOrders {
    Yaml(YamlSource<OrderYaml>),
    Http(HostedIngress),
}

// ---------------------------------------------------------------------------
// External history: the test-double gateway.

/// One physical gateway call, as the gateway's call log records it.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct GatewayCall {
    result: CallResult,
    key: String,
    response: Option<ProcessorResponse>,
}

impl GatewayCall {
    fn order_id(&self) -> &str {
        self.key
            .strip_prefix("payment-authorize:")
            .expect("a gateway key names its order")
    }

    fn decision(&self) -> Option<&'static str> {
        match self.response {
            Some(ProcessorResponse::Charged { .. }) => Some(AUTHORIZED),
            Some(ProcessorResponse::Declined { .. }) => Some(DECLINED),
            None => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CallResult {
    Decided,
    Failed,
    /// A key the gateway already decided: no second charge.
    Replayed,
}

fn idempotency_key(order_id: &str) -> String {
    format!("payment-authorize:{order_id}")
}

#[derive(Clone, Debug, Serialize, Deserialize)]
enum Hold {
    Gateway(String),
    BetweenEffects(String),
    AiSourceAfter(u64),
    AiCall(String),
    PartnerNotice(String),
    RegisterWrite(usize),
    Entry(String),
    Ticket(String),
    Processor,
}

async fn hold_until(release: &Path) {
    while !release.exists() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Keeps every physical call in a call log, whose lines survive SIGKILL. Holds
/// `hold` after recording its call until `release` exists.
struct Gateway {
    calls: CallLog<ProcessorResponse>,
    hold: Option<String>,
    release: PathBuf,
}

#[obzenflow::port]
impl Gateway {
    #[effect(type = "payment.authorize", exactly_once)]
    async fn authorize(
        &self,
        request: &AuthorizationRequest,
        key: &IdempotencyKey,
        ctx: &EffectContext,
    ) -> Result<outcome![PaymentAuthorized | PaymentDeclined], EffectError> {
        let order = &request.order;
        let response = self
            .calls
            .answer(key, ctx.flow_id(), |_| decide(order))
            .map_err(|error| EffectError::Transport(error.to_string()))?;
        if self.hold.as_deref() == Some(order.order_id.as_str()) {
            hold_until(&self.release).await;
        }
        Ok(match response {
            ProcessorResponse::Charged { authorization_id } => outcome(PaymentAuthorized {
                order_id: order.order_id.clone(),
                customer_id: order.customer_id.clone(),
                amount_cents: order.amount_cents,
                phase: order.phase.clone(),
                authorization_id,
            }),
            ProcessorResponse::Declined { reason } => declined(order, reason),
        })
    }
}

fn decide(order: &CustomerOrderPlaced) -> ProcessorResponse {
    match order.payment_method_state {
        PaymentMethodState::InsufficientFunds => ProcessorResponse::Declined {
            reason: PaymentDeclineReason::InsufficientFunds,
        },
        PaymentMethodState::AddressMismatch => ProcessorResponse::Declined {
            reason: PaymentDeclineReason::AddressMismatch,
        },
        PaymentMethodState::Valid | PaymentMethodState::InvalidNumber => {
            ProcessorResponse::Charged {
                authorization_id: format!("AUTH-{}", order.order_id),
            }
        }
    }
}

fn declined(
    order: &CustomerOrderPlaced,
    reason: PaymentDeclineReason,
) -> outcome![PaymentAuthorized | PaymentDeclined] {
    outcome(PaymentDeclined {
        order_id: order.order_id.clone(),
        customer_id: order.customer_id.clone(),
        amount_cents: order.amount_cents,
        phase: order.phase.clone(),
        reason,
    })
}

fn append_line(path: &Path, value: &impl Serialize) -> std::io::Result<()> {
    let mut line = serde_json::to_vec(value)?;
    line.push(b'\n');
    std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?
        .write_all(&line)
}

fn read_lines<T: DeserializeOwned>(path: &Path) -> Vec<T> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|line| serde_json::from_str(line).expect("a complete JSON line"))
        .collect()
}

/// Authorizes one order at the gateway, keyed by its order id.
#[derive(Clone, Debug, Serialize)]
struct AuthorizationRequest {
    order: CustomerOrderPlaced,
}

impl Keyed for AuthorizationRequest {
    fn idempotency_key(&self) -> IdempotencyKey {
        IdempotencyKey(idempotency_key(&self.order.order_id))
    }
}

#[obzenflow::command]
#[derive(Clone, Debug)]
struct Authorize {
    #[port]
    gateway: Port<Gateway>,
}

#[async_trait]
impl EffectfulTransformHandler for Authorize {
    type Input = CustomerOrderPlaced;
    type Output = obzenflow::schema::outcome![PaymentAuthorized | PaymentDeclined];

    async fn process(
        &self,
        order: CustomerOrderPlaced,
        fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ) -> Result<StageCompletion<Self::Output>, HandlerError> {
        // `fx.call` records whichever payment fact happened.
        fx.call(AuthorizationRequest { order })
            .await
            .map_err(|error| HandlerError::Other(error.to_string()))?;
        Ok(fx.complete()?)
    }

    async fn drain(&mut self) -> Result<(), HandlerError> {
        Ok(())
    }

    fn stage_logic_version(&self) -> &str {
        "durable-execution-contract-v1"
    }
}

/// The settlement ledger's final snapshot, emitted at end of input only.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct SettlementLedger {
    authorized: u64,
    amount_cents: u64,
}

impl TypedPayload for SettlementLedger {
    const EVENT_TYPE: &'static str = "settlement.ledger";
}

#[derive(Clone, Debug)]
struct Settle;

impl Accumulator for Settle {
    type State = SettlementLedger;
    type Input = PaymentAuthorized;
    type Output = SettlementLedger;

    fn initial_state(&self) -> SettlementLedger {
        SettlementLedger::default()
    }

    fn accumulate(&self, ledger: &mut SettlementLedger, payment: PaymentAuthorized) {
        ledger.authorized += 1;
        ledger.amount_cents += payment.amount_cents;
    }

    fn outputs(&self, ledger: &SettlementLedger) -> Vec<SettlementLedger> {
        vec![ledger.clone()]
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Receipt {
    order_id: String,
    authorization_id: String,
}

struct ReceiptFile {
    path: PathBuf,
}

#[obzenflow::port]
impl ReceiptFile {
    #[effect(type = "payment.receipt", at_least_once, records = reply)]
    async fn write_receipt(&self, receipt: &Receipt) -> Result<(), EffectError> {
        append_line(&self.path, receipt).map_err(|error| EffectError::Execution(error.to_string()))
    }
}

fn receipt_for(payment: &PaymentAuthorized) -> Receipt {
    Receipt {
        order_id: payment.order_id.clone(),
        authorization_id: payment.authorization_id.clone(),
    }
}

fn renamed_receipt(payment: &PaymentAuthorized) -> Receipt {
    Receipt {
        order_id: payment.order_id.clone(),
        authorization_id: format!("{}-renamed", payment.authorization_id),
    }
}

fn build_flow(scenario: &Scenario, hold: Option<Hold>, web: WebOrders) -> FlowDefinition {
    let store_orders_input = orders(scenario.store_input(), "/store_orders");
    let gateway_hold = match hold {
        Some(Hold::Gateway(order)) => Some(order),
        Some(
            Hold::BetweenEffects(_)
            | Hold::AiSourceAfter(_)
            | Hold::AiCall(_)
            | Hold::PartnerNotice(_)
            | Hold::RegisterWrite(_)
            | Hold::Entry(_)
            | Hold::Ticket(_)
            | Hold::Processor,
        )
        | None => None,
    };
    let gateway = Gateway {
        calls: CallLog::open(scenario.ledger()).expect("the gateway's call log opens"),
        hold: gateway_hold,
        release: scenario.release(),
    };
    let authorize = Authorize {
        gateway: Port::to(gateway),
    };
    let receipt_file = perform(receipt_for).through(Port::to(ReceiptFile {
        path: scenario.receipts(),
    }));
    let journals = scenario.journals();
    FlowDefinition::materialize(move |_runtime_config| {
        let ledger = StatefulWithEmission::new(Settle, OnEOF);
        let settled_ledger = DiscardSink::<SettlementLedger>::new();
        // The graphs differ only in how `web_orders` is hosted.
        Ok(match web {
            WebOrders::Yaml(web_orders) => {
                let web_orders_input = web_orders;
                flow! {
                name: "durable_execution_contract",
                journals: disk_journals(journals),

                stages: {
                    web_orders = source!(CustomerOrderPlaced => web_orders_input);
                    store_orders = source!(CustomerOrderPlaced => store_orders_input);
                    authorize_payment = effectful_transform!(
                        CustomerOrderPlaced -> { PaymentAuthorized, PaymentDeclined } => authorize
                    );
                    settlement = stateful!(PaymentAuthorized -> SettlementLedger => ledger);
                    settled = sink!(SettlementLedger => settled_ledger);
                    receipts = sink!(PaymentAuthorized => receipt_file);
                },

                topology: {
                    web_orders |> authorize_payment;
                    store_orders |> authorize_payment;
                    authorize_payment |> settlement;
                    settlement |> settled;
                    authorize_payment |> receipts;
                }
                }
            }
            WebOrders::Http(hosted) => {
                let endpoint = hosted
                    .http(IngestionConfig {
                        base_path: HTTP_BASE.into(),
                        ..IngestionConfig::default()
                    })
                    .map_err(|error| FlowBuildError::StageResourcesFailed(error.to_string()))?;
                let web_orders_input = subscribe(HttpOrders).through(Port::to(endpoint));
                flow! {
                name: "durable_execution_contract",
                journals: disk_journals(journals),

                stages: {
                    web_orders = source!(CustomerOrderPlaced => web_orders_input);
                    store_orders = source!(CustomerOrderPlaced => store_orders_input);
                    authorize_payment = effectful_transform!(
                        CustomerOrderPlaced -> { PaymentAuthorized, PaymentDeclined } => authorize
                    );
                    settlement = stateful!(PaymentAuthorized -> SettlementLedger => ledger);
                    settled = sink!(SettlementLedger => settled_ledger);
                    receipts = sink!(PaymentAuthorized => receipt_file);
                },

                topology: {
                    web_orders |> authorize_payment;
                    store_orders |> authorize_payment;
                    authorize_payment |> settlement;
                    settlement |> settled;
                    authorize_payment |> receipts;
                }
                }
            }
        })
    })
}

// ---------------------------------------------------------------------------
// Fault injector: each run is this test binary re-executing itself.

#[derive(Debug, Serialize, Deserialize)]
struct Plan {
    scenario: Scenario,
    args: Vec<String>,
    hold: Option<Hold>,
    #[serde(default)]
    fix: bool,
}

#[test]
#[ignore = "subprocess fixture; run by durable_execution_contract"]
fn durable_execution_contract_child() {
    let plan: Plan = serde_json::from_str(&std::env::var(PLAN).expect("the parent passes a plan"))
        .expect("the plan parses");
    let args = std::iter::once("obzenflow".to_string()).chain(plan.args);
    let app = FlowApplication::builder().with_cli_args(args);
    let scenario = &plan.scenario;
    let result = match scenario.graph {
        Graph::Payment | Graph::NarrowPayment => {
            let web = match scenario.http {
                Some(_) => WebOrders::Http(app.hosted_ingress()),
                None => WebOrders::Yaml(orders(scenario.web_input(), "/web_orders")),
            };
            app.with_config_file(payment_config(scenario))
                .run_blocking(build_flow(scenario, plan.hold, web))
        }
        Graph::ThenLive
        | Graph::ThenLiveEffect
        | Graph::ThenLiveBatchStream
        | Graph::ThenLiveTwoBatch => app.run_blocking(then_live::build_flow(scenario)),
        Graph::Concat => app.run_blocking(concat::build_flow(scenario)),
        Graph::AsOfLoading | Graph::AsOfPricing => app.run_blocking(as_of::build_flow(scenario)),
        Graph::PaymentDemo => {
            let app = app.with_presentation(payment_demo::presentation());
            match plan.hold {
                Some(Hold::Processor) => app.with_config_file(payment_config(scenario)),
                _ => app,
            }
            .run_blocking(payment_demo::build_flow(scenario, plan.hold))
        }
        Graph::MeteredPaymentDemo => app
            .with_presentation(payment_demo::presentation())
            .with_config_file(payment_demo::metrics_config(scenario))
            .run_blocking(payment_demo::build_flow(scenario, plan.hold)),
        Graph::TwoEffects => {
            app.run_blocking(two_effects::build_flow(scenario, plan.hold, plan.fix))
        }
        Graph::EmitOnly => app.run_blocking(emit_only::build_flow(scenario)),
        Graph::RejectedCall => app.run_blocking(rejected_call::build_flow(scenario)),
        Graph::RefusedCatalogRow => app.run_blocking(refused_catalog_row::build_flow(scenario)),
        Graph::FlashSale => app
            .with_config_file(flash_sale::config(scenario))
            .run_blocking(flash_sale::build_flow(scenario)),
        Graph::RateLimitedSink => app.run_blocking(lagging::rate_limited_flow(scenario)),
        Graph::UnorderedFanIn => app
            .with_presentation(lagging::presentation())
            .run_blocking(lagging::fan_in_flow(scenario)),
        Graph::AiDigest => app
            .with_config_file(ai_digest::config(scenario))
            .with_ai_models(ai_digest::models(scenario, plan.hold.as_ref()).resolvers())
            .run_blocking(ai_digest::build_flow(scenario, plan.hold)),
        Graph::AtMostOnce => app.run_blocking(at_most_once::build_flow(scenario, plan.hold)),
        Graph::CsvRegister => app.run_blocking(csv_register::build_flow(scenario, plan.hold)),
        Graph::CsvRegisterFanIn => app.run_blocking(csv_register::fan_in_flow(scenario, plan.hold)),
        Graph::CsvRegisterTotal => app.run_blocking(csv_register::total_flow(scenario, plan.hold)),
        Graph::PaymentRegister => {
            app.run_blocking(csv_register::payment_flow(scenario, plan.hold, plan.fix))
        }
        Graph::PaymentReceipts => app.run_blocking(csv_register::receipts_flow(scenario, plan.fix)),
        Graph::SourcePortReplay => app.run_blocking(source_ports::replay_flow(scenario)),
        Graph::SourcePortChanged => app
            .with_config_file(source_ports::ticks_config(scenario))
            .run_blocking(source_ports::changed_flow(scenario)),
        Graph::SourcePortLimited => app.run_blocking(source_ports::limited_flow(
            scenario,
            Duration::from_millis(50),
        )),
        Graph::SourcePortLimitedHeld => app.run_blocking(source_ports::limited_flow(
            scenario,
            Duration::from_secs(600),
        )),
        Graph::SourcePortCsv => app.run_blocking(source_ports::csv_flow(scenario)),
        Graph::SourcePortTickets => app
            .with_config_file(source_ports::tickets_config(scenario))
            .run_blocking(source_ports::tickets_flow(
                scenario,
                Port::deferred(source_ports::ticket_store(source_ports::tickets_input(
                    scenario,
                ))),
                plan.hold,
            )),
        Graph::SourcePortTicketPages(pages) => app
            .with_config_file(source_ports::tickets_config(scenario))
            .run_blocking(source_ports::paged_tickets_flow(
                scenario,
                Port::deferred(source_ports::ticket_store(source_ports::tickets_input(
                    scenario,
                ))),
                pages,
            )),
        Graph::SourcePortTicketCopy => app
            .with_config_file(source_ports::tickets_config(scenario))
            .run_blocking(source_ports::tickets_flow(
                scenario,
                Port::deferred(source_ports::ticket_store(source_ports::ticket_copy(
                    scenario,
                ))),
                plan.hold,
            )),
        Graph::SourcePortTicketFixture(count) => app
            .with_config_file(source_ports::tickets_config(scenario))
            .run_blocking(source_ports::tickets_flow(
                scenario,
                Port::deferred(scripted_tickets::TicketFixture { count }),
                plan.hold,
            )),
        Graph::SourcePortOwned => app.run_blocking(source_ports::owned_flow(
            scenario,
            source_ports::owned_values(),
        )),
        Graph::SourcePortOwnedKept => source_ports::replay_then_live(app, scenario),
    };
    if let Err(error) = result {
        eprintln!("{error}");
        std::process::exit(2);
    }
}

/// A scenario's directory: journals, gateway ledger and receipts, and the
/// directory its channels read.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Scenario {
    root: PathBuf,
    inputs: PathBuf,
    /// The port of an HTTP history's server; every run of it serves there.
    http: Option<u16>,
    #[serde(default)]
    graph: Graph,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum Graph {
    #[default]
    Payment,
    NarrowPayment,
    ThenLive,
    ThenLiveEffect,
    ThenLiveBatchStream,
    ThenLiveTwoBatch,
    Concat,
    AsOfLoading,
    AsOfPricing,
    PaymentDemo,
    MeteredPaymentDemo,
    TwoEffects,
    EmitOnly,
    RejectedCall,
    RefusedCatalogRow,
    FlashSale,
    RateLimitedSink,
    UnorderedFanIn,
    AiDigest,
    AtMostOnce,
    CsvRegister,
    CsvRegisterFanIn,
    CsvRegisterTotal,
    PaymentRegister,
    PaymentReceipts,
    SourcePortReplay,
    SourcePortChanged,
    SourcePortLimited,
    SourcePortLimitedHeld,
    SourcePortCsv,
    SourcePortTicketPages(source_ports::TicketPages),
    SourcePortTickets,
    SourcePortTicketFixture(u32),
    SourcePortTicketCopy,
    SourcePortOwned,
    SourcePortOwnedKept,
}

fn payment_config(scenario: &Scenario) -> PathBuf {
    let path = scenario.root.join("obzenflow.toml");
    let window = match scenario.graph {
        Graph::NarrowPayment => 3,
        _ => 4,
    };
    std::fs::write(
        &path,
        format!(
            "[runtime.backpressure.flow]\nmode = \"enforce\"\nwindow = {window}\nstall_timeout_ms = 120000\n"
        ),
    )
    .expect("write the configuration");
    path
}

fn short_stall_config(scenario: &Scenario) -> PathBuf {
    let path = scenario.root.join("short-stall.toml");
    std::fs::write(
        &path,
        "[runtime.backpressure.flow]\nmode = \"enforce\"\nwindow = 2\nstall_timeout_ms = 500\n",
    )
    .expect("write the configuration");
    path
}

fn config_args(config: &Path) -> Vec<String> {
    vec!["--config".into(), config.display().to_string()]
}

fn assert_no_stall_or_poison(archive: &Archive, name: &str) {
    for record in &archive.records {
        let RunRecordData::Chain(row) = &record.record else {
            continue;
        };
        let stage = record
            .journal
            .stage
            .as_ref()
            .map_or("the pipeline", |stage| stage.key.as_str());
        match &row.payload {
            ChainPayload::Execution(ExecutionPayload::Backpressure(stall)) => {
                panic!("{name}: {stage} stalled: {stall:?}")
            }
            ChainPayload::FlowControl(control) => assert_ne!(
                control.eof_kind(),
                Some(EofKind::Poison),
                "{name}: {stage} ended in poison"
            ),
            _ => {}
        }
    }
}

impl Scenario {
    fn directory(name: &str) -> PathBuf {
        let root = Path::new(ROOT).join(name);
        if root.exists() {
            std::fs::remove_dir_all(&root).expect("clear the scenario");
        }
        std::fs::create_dir_all(&root).expect("create the scenario");
        std::fs::canonicalize(root).expect("resolve the scenario")
    }

    fn fresh(name: &str) -> Self {
        let scenario = Self::create(name, None);
        std::fs::write(scenario.web_input(), web_input()).expect("write web orders");
        scenario
    }

    fn narrow(name: &str) -> Self {
        let mut scenario = Self::fresh(name);
        scenario.graph = Graph::NarrowPayment;
        scenario
    }

    /// Web orders arrive over HTTP; only the store channel reads a file.
    fn over_http(name: &str) -> Self {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("an ephemeral port")
            .port();
        Self::create(name, Some(port))
    }

    fn for_graph(name: &str, graph: Graph) -> Self {
        let root = Self::directory(name);
        let inputs = root.join("inputs");
        std::fs::create_dir(&inputs).expect("create the inputs");
        Self {
            root,
            inputs,
            http: None,
            graph,
        }
    }

    fn create(name: &str, http: Option<u16>) -> Self {
        let root = Self::directory(name);
        let inputs = root.join("inputs");
        std::fs::create_dir(&inputs).expect("create the inputs");
        let scenario = Self {
            root,
            inputs,
            http,
            graph: Graph::Payment,
        };
        std::fs::write(scenario.store_input(), store_input()).expect("write store orders");
        scenario
    }

    /// A separate history: a copy of `archive` with the gateway ledger and
    /// receipts as they stood at its cut. It reads the same input files, whose
    /// versions the archive pinned (B10).
    fn copied(name: &str, from: &Scenario, archive: &Path) -> (Self, PathBuf) {
        let scenario = Self {
            root: Self::directory(name),
            inputs: from.inputs.clone(),
            http: from.http,
            graph: from.graph,
        };
        let copy = scenario
            .journals()
            .join("flows")
            .join(archive.file_name().expect("a run directory"));
        std::fs::create_dir_all(&copy).expect("create the copy");
        for entry in std::fs::read_dir(archive).expect("read the archive") {
            let entry = entry.expect("an archive file");
            std::fs::copy(entry.path(), copy.join(entry.file_name())).expect("copy a file");
        }
        for (file, to) in [
            (from.ledger(), scenario.ledger()),
            (from.receipts(), scenario.receipts()),
        ] {
            std::fs::copy(file, to).expect("copy the external state");
        }
        let copy = std::fs::canonicalize(copy).expect("resolve the copy");
        (scenario, copy)
    }

    fn journals(&self) -> PathBuf {
        self.root.join("journals")
    }

    fn web_input(&self) -> PathBuf {
        self.inputs.join("web_orders.yaml")
    }

    fn store_input(&self) -> PathBuf {
        self.inputs.join("store_orders.yaml")
    }

    fn ledger(&self) -> PathBuf {
        self.root.join("gateway-ledger.jsonl")
    }

    fn receipts(&self) -> PathBuf {
        self.root.join("receipts.jsonl")
    }

    fn release(&self) -> PathBuf {
        self.root.join("release")
    }

    fn sender_ledger(&self) -> PathBuf {
        self.root.join("sender-ledger.jsonl")
    }

    fn answers(&self) -> Vec<Sent> {
        read_lines(&self.sender_ledger())
    }

    fn runs(&self) -> BTreeSet<PathBuf> {
        let Ok(entries) = std::fs::read_dir(self.journals().join("flows")) else {
            return BTreeSet::new();
        };
        entries
            .map(|entry| entry.expect("a run directory").path())
            .filter(|run| run.join("run_manifest.json").exists())
            .map(|run| std::fs::canonicalize(run).expect("resolve a run"))
            .collect()
    }

    fn calls(&self) -> Vec<GatewayCall> {
        read_lines(&self.ledger())
    }

    /// Only the store channel's input is present for a resume.
    fn without_web_input(&self) {
        remove_input(&self.web_input());
    }

    /// A strict replay needs no input.
    fn without_inputs(&self) {
        remove_input(&self.web_input());
        remove_input(&self.store_input());
    }
}

fn remove_input(input: &Path) {
    if input.exists() {
        std::fs::remove_file(input).expect("remove an input");
    }
}

fn resume(archive: &Path) -> Vec<String> {
    vec!["--resume-from".into(), archive.display().to_string()]
}

fn replay(archive: &Path) -> Vec<String> {
    vec!["--replay-from".into(), archive.display().to_string()]
}

fn rebuild(archive: &Path, stages: &[&str]) -> Vec<String> {
    let mut args = vec!["--rebuild-from".into(), archive.display().to_string()];
    for stage in stages {
        args.extend(["--stage".into(), (*stage).to_string()]);
    }
    args
}

struct Child {
    process: tokio::process::Child,
    scenario: Scenario,
    before: BTreeSet<PathBuf>,
    log: PathBuf,
}

static CHILDREN: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

impl Child {
    fn spawn(scenario: &Scenario, args: Vec<String>, hold: Option<Hold>) -> Self {
        Self::spawn_with(scenario, args, hold, false)
    }

    fn spawn_with(
        scenario: &Scenario,
        mut args: Vec<String>,
        hold: Option<Hold>,
        fix: bool,
    ) -> Self {
        if let Some(port) = scenario.http {
            args.extend(["--server".into(), "--server-port".into(), port.to_string()]);
        }
        let before = scenario.runs();
        let number = CHILDREN.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let log_path = scenario.root.join(format!("child-{number}.log"));
        let log = std::fs::File::create(&log_path).expect("create the child log");
        let plan = Plan {
            scenario: scenario.clone(),
            args,
            hold,
            fix,
        };
        let process =
            tokio::process::Command::new(std::env::current_exe().expect("the test executable"))
                .args([
                    "--ignored",
                    "--exact",
                    CHILD,
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env(
                    PLAN,
                    serde_json::to_string(&plan).expect("the plan serializes"),
                )
                .stdout(log.try_clone().expect("clone the child log handle"))
                .stderr(log)
                .kill_on_drop(true)
                .spawn()
                .expect("the child starts");
        Self {
            process,
            scenario: scenario.clone(),
            before,
            log: log_path,
        }
    }

    /// The run this child is writing.
    async fn run(&self) -> PathBuf {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(run) = self.scenario.runs().difference(&self.before).next() {
                return run.clone();
            }
            assert!(Instant::now() < deadline, "the child never created its run");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn signal(&self, signal: Signal) {
        let pid = Pid::from_u32(self.process.id().expect("the child is running"));
        let mut system = System::new();
        assert!(system.refresh_process(pid));
        assert_eq!(system.process(pid).unwrap().kill_with(signal), Some(true));
    }

    async fn exit(mut self) -> ExitStatus {
        tokio::time::timeout(Duration::from_secs(60), self.process.wait())
            .await
            .expect("the child exits")
            .expect("the child is reaped")
    }

    /// Run to the end and return the run it wrote.
    async fn completed(self) -> PathBuf {
        let run = self.run().await;
        let log = self.log.clone();
        let status = self.exit().await;
        assert!(
            status.success(),
            "{} failed: {status}\n{}",
            run.display(),
            log_tail(&log)
        );
        run
    }
}

fn log_tail(log: &Path) -> String {
    let text = read_log(log);
    let lines: Vec<&str> = text.lines().collect();
    lines[lines.len().saturating_sub(40)..].join("\n")
}

/// Wait until `holds` is true of the running archive, with `store_orders`
/// still short of its end.
async fn cut(run: &Path, name: &str, holds: impl Fn(&Archive) -> bool) {
    until(run, name, |archive| {
        assert!(
            archive.eof("store_orders").is_none(),
            "{name}: store_orders reached its end before the cut"
        );
        holds(archive)
    })
    .await;
}

/// Wait until `holds` is true of the running archive. The deadline only
/// fails a fixture whose cut never comes; it never decides correctness.
async fn until(run: &Path, name: &str, holds: impl Fn(&Archive) -> bool) {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if Archive::try_read(run)
            .await
            .is_some_and(|archive| holds(&archive))
        {
            return;
        }
        assert!(Instant::now() < deadline, "{name}: the cut never held");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn kill_at_cut(
    name: &str,
    fresh: impl Fn() -> Scenario,
    holds: impl Fn(&Archive) -> bool,
) -> (Scenario, PathBuf) {
    for _ in 0..3 {
        let scenario = fresh();
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        until(&killed, name, &holds).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        if holds(&Archive::read(&killed).await) {
            return (scenario, killed);
        }
    }
    panic!("{name}: three runs passed the cut before the kill landed");
}

// ---------------------------------------------------------------------------
// Sender: the test parent's HTTP client. Its ledger survives the server.

fn request_key(order_id: &str) -> String {
    format!("order:{order_id}")
}

/// One answer, as the sender recorded it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "answer", rename_all = "snake_case")]
enum Answer {
    Committed {
        event_id: EventId,
    },
    Duplicate {
        event_id: EventId,
    },
    Rejected {
        code: String,
    },
    /// `outcome_unknown`, a refusal before admission, or no answer at all.
    Unknown,
}

impl Answer {
    fn read(status: u16, body: &serde_json::Value) -> Self {
        let result = &body["results"][0];
        let event_id =
            || serde_json::from_value(result["event_id"].clone()).expect("an answered event id");
        match (status, result["outcome"].as_str()) {
            (202, Some("committed")) => Self::Committed {
                event_id: event_id(),
            },
            (202, Some("duplicate")) => Self::Duplicate {
                event_id: event_id(),
            },
            (400 | 422, Some("rejected")) => Self::Rejected {
                code: result["code"].as_str().unwrap_or_default().into(),
            },
            _ => Self::Unknown,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Sent {
    order_id: String,
    /// The run that received the request.
    run: PathBuf,
    #[serde(flatten)]
    answer: Answer,
}

struct Sender {
    client: reqwest::Client,
    scenario: Scenario,
}

impl Sender {
    fn new(scenario: &Scenario) -> Self {
        Self {
            client: reqwest::Client::new(),
            scenario: scenario.clone(),
        }
    }

    fn url(&self, endpoint: &str) -> String {
        let port = self.scenario.http.expect("an HTTP scenario");
        format!("http://127.0.0.1:{port}{HTTP_BASE}/{endpoint}")
    }

    /// Wait until the run's hosted ingress admits, past any catch-up.
    async fn live(&self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let health = self.client.get(self.url("health")).send().await;
            if health.is_ok_and(|response| response.status() == reqwest::StatusCode::OK) {
                return;
            }
            assert!(Instant::now() < deadline, "the ingress never went live");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// POST one order under its stable key, wait for the server's answer and
    /// record it.
    async fn send(&self, run: &Path, order_id: &str) -> Answer {
        self.post(run, order_id, ANSWER).await
    }

    /// POST one order, giving up after `wait`, and record the answer.
    async fn post(&self, run: &Path, order_id: &str, wait: Duration) -> Answer {
        let response = self
            .client
            .post(self.url("events"))
            .header("Idempotency-Key", format!("\"{}\"", request_key(order_id)))
            .json(&http_order(order_id))
            .timeout(wait)
            .send()
            .await;
        let answer = match response {
            Ok(response) => {
                let status = response.status().as_u16();
                Answer::read(status, &response.json().await.unwrap_or_default())
            }
            Err(_) => Answer::Unknown,
        };
        append_line(
            &self.scenario.sender_ledger(),
            &Sent {
                order_id: order_id.into(),
                run: run.into(),
                answer: answer.clone(),
            },
        )
        .expect("record the answer");
        answer
    }

    /// Resend every order whose last answer is unknown until it settles,
    /// returning the orders resent. An order a run in `earlier` committed
    /// answers duplicate.
    async fn resend_unknown(&self, run: &Path, earlier: &[&Path]) -> Vec<String> {
        let mut committed = BTreeSet::new();
        for archive in earlier {
            committed.extend(
                Archive::read(archive)
                    .await
                    .admitted()
                    .into_iter()
                    .map(|(order, _)| order),
            );
        }
        let mut last: Vec<(String, Answer)> = Vec::new();
        for sent in self.scenario.answers() {
            match last.iter_mut().find(|(order, _)| *order == sent.order_id) {
                Some(entry) => entry.1 = sent.answer,
                None => last.push((sent.order_id, sent.answer)),
            }
        }
        let mut resent = Vec::new();
        for (order, _) in last
            .into_iter()
            .filter(|(_, answer)| *answer == Answer::Unknown)
        {
            let answer = self.settle(run, &order).await;
            assert!(
                !committed.contains(&order) || matches!(answer, Answer::Duplicate { .. }),
                "{order} was committed by an earlier run and answered {answer:?}"
            );
            resent.push(order);
        }
        resent
    }

    async fn settle(&self, run: &Path, order_id: &str) -> Answer {
        match self.resolve(run, order_id).await {
            answer @ (Answer::Committed { .. } | Answer::Duplicate { .. }) => answer,
            other => panic!("{order_id}: {other:?}"),
        }
    }

    async fn resolve(&self, run: &Path, order_id: &str) -> Answer {
        for _ in 0..SETTLE_ATTEMPTS {
            match self.send(run, order_id).await {
                Answer::Unknown => {}
                answer => return answer,
            }
        }
        panic!("{order_id}: unsettled after {SETTLE_ATTEMPTS} sends");
    }

    /// Send orders until one stalls behind backpressure: its sender gives up
    /// and the journal holds no row for it.
    async fn until_stalled(&self, run: &Path, pool: &mut impl Iterator<Item = String>) -> String {
        for order in pool.by_ref() {
            match self.post(run, &order, PATIENCE).await {
                Answer::Committed { .. } => {}
                Answer::Unknown => {
                    let admitted = Archive::read(run).await.admitted();
                    if admitted.iter().all(|(admitted, _)| *admitted != order) {
                        return order;
                    }
                }
                other => panic!("{order}: {other:?}"),
            }
        }
        panic!("the web channel never stalled");
    }
}

// ---------------------------------------------------------------------------
// Checker: projections read through the supported journal reader.

fn decision_row(row: &JournalRecord<ChainPayload>) -> Option<(String, u64, u64)> {
    match &row.payload {
        ChainPayload::FlowControl(FlowControlPayload::InputSelection {
            input,
            delivered_count,
            input_delivered_count,
        }) => Some((
            input.stage_key.to_string(),
            delivered_count.0,
            input_delivered_count.0,
        )),
        _ => None,
    }
}

struct Archive {
    dir: PathBuf,
    records: Vec<RunRecord>,
    outcome: Option<RunOutcome>,
}

impl Archive {
    async fn try_read(dir: &Path) -> Option<Self> {
        let mut snapshot = open_disk_run(dir).await.ok()?;
        let mut records = Vec::new();
        while let Some(record) = snapshot.next().await.ok()? {
            records.push(record);
        }
        let tail = snapshot.into_tail();
        let outcome = tail
            .progress()
            .outcome
            .as_ref()
            .map(|recorded| recorded.outcome.clone());
        Some(Self {
            dir: dir.to_path_buf(),
            records,
            outcome,
        })
    }

    async fn read(dir: &Path) -> Self {
        Self::try_read(dir)
            .await
            .unwrap_or_else(|| panic!("{} is readable", dir.display()))
    }

    fn rows<'a>(
        &'a self,
        stage: &'a str,
        kind: RunJournalKind,
    ) -> impl Iterator<Item = &'a JournalRecord<ChainPayload>> + 'a {
        self.records
            .iter()
            .filter(move |record| {
                record.journal.kind == kind
                    && record
                        .journal
                        .stage
                        .as_ref()
                        .is_some_and(|s| s.key == stage)
            })
            .filter_map(|record| match &record.record {
                RunRecordData::Chain(row) => Some(row.as_ref()),
                RunRecordData::System(_) => None,
            })
    }

    fn transitions(&self) -> BTreeMap<String, Vec<SupervisorTransitionFact>> {
        let mut transitions: BTreeMap<String, Vec<SupervisorTransitionFact>> = BTreeMap::new();
        for record in &self.records {
            if let (Some(stage), RunRecordData::Chain(row)) =
                (&record.journal.stage, &record.record)
            {
                if let ChainPayload::Execution(ExecutionPayload::SupervisorTransition(fact)) =
                    &row.payload
                {
                    transitions
                        .entry(stage.key.clone())
                        .or_default()
                        .push(*fact);
                }
            }
        }
        transitions
    }

    fn facts<'a, T: TypedPayload + DeserializeOwned + 'a>(
        &'a self,
        stage: &'a str,
    ) -> impl Iterator<Item = (&'a JournalRecord<ChainPayload>, T)> + 'a {
        self.rows(stage, RunJournalKind::Data)
            .filter(|row| row.event_type() == T::event_type_name())
            .map(|row| {
                (
                    row,
                    serde_json::from_value(row.payload()).expect("a typed fact"),
                )
            })
    }

    /// Admitted orders with their recorded identities, in journal order.
    fn read_orders(&self) -> Vec<String> {
        self.rows("web_orders", RunJournalKind::Data)
            .filter_map(|row| {
                let ChainPayload::Execution(ExecutionPayload::EventReceived(record)) = &row.payload
                else {
                    return None;
                };
                record.event["admitted"]["fact"]["payload"]["order_id"]
                    .as_str()
                    .map(str::to_owned)
            })
            .collect()
    }

    fn admitted(&self) -> Vec<(String, EventId)> {
        ["web_orders", "store_orders"]
            .into_iter()
            .flat_map(|source| self.facts::<CustomerOrderPlaced>(source))
            .map(|(row, order)| (order.order_id, *row.id()))
            .collect()
    }

    fn eof(&self, source: &str) -> Option<EofKind> {
        self.rows(source, RunJournalKind::Data)
            .find_map(|row| match &row.payload {
                ChainPayload::FlowControl(control) => control.eof_kind(),
                _ => None,
            })
    }

    /// Committed payment facts per order.
    fn outcomes(&self) -> BTreeMap<String, Vec<&'static str>> {
        let mut outcomes: BTreeMap<String, Vec<&'static str>> = BTreeMap::new();
        for (_, payment) in self.facts::<PaymentAuthorized>("authorize_payment") {
            outcomes
                .entry(payment.order_id)
                .or_default()
                .push(AUTHORIZED);
        }
        for (_, payment) in self.facts::<PaymentDeclined>("authorize_payment") {
            outcomes.entry(payment.order_id).or_default().push(DECLINED);
        }
        outcomes
    }

    fn snapshot(&self) -> Option<SettlementLedger> {
        self.facts::<SettlementLedger>("settlement")
            .map(|(_, ledger)| ledger)
            .last()
    }

    fn receipt_orders(&self) -> Vec<(EventId, Option<String>)> {
        let orders: BTreeMap<EventId, String> = self
            .facts::<PaymentAuthorized>("authorize_payment")
            .map(|(row, payment)| (*row.id(), payment.order_id))
            .collect();
        self.rows("receipts", RunJournalKind::Data)
            .filter_map(|row| {
                let input = settled_input(row)?;
                Some((*row.id(), orders.get(input).cloned()))
            })
            .collect()
    }

    fn delivered(&self) -> BTreeMap<EventId, String> {
        self.receipt_orders()
            .into_iter()
            .map(|(call, order)| (call, order.expect("a receipt names a payment of its run")))
            .collect()
    }

    fn rejected_rows(&self) -> BTreeSet<u64> {
        self.rows("store_orders", RunJournalKind::Error)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(rejected)) => {
                    rejected.diagnostic.location().record_index()
                }
                _ => None,
            })
            .collect()
    }

    /// The store channel's record rejections.
    fn rejections(&self) -> usize {
        ["store_orders"]
            .into_iter()
            .flat_map(|source| {
                [RunJournalKind::Data, RunJournalKind::Error]
                    .into_iter()
                    .flat_map(move |kind| self.rows(source, kind))
            })
            .filter(|row| {
                matches!(
                    &row.payload,
                    ChainPayload::Execution(ExecutionPayload::SourceRecordRejected(_))
                )
            })
            .count()
    }

    /// Each hosted admission's request ID and row.
    fn requests(&self) -> Vec<(String, EventId)> {
        self.facts::<CustomerOrderPlaced>("web_orders")
            .filter_map(|(row, _)| {
                let event = row.authored();
                let request = event.ingress_context.as_ref()?.request.as_ref()?;
                Some((request.id.as_str().to_string(), *row.id()))
            })
            .collect()
    }

    fn system(&self) -> impl Iterator<Item = &SystemPayload> {
        self.records
            .iter()
            .filter_map(|record| match &record.record {
                RunRecordData::System(row) => Some(&row.payload),
                RunRecordData::Chain(_) => None,
            })
    }

    /// Hosted ingress refusals of invalid content.
    fn http_rejections(&self) -> usize {
        self.system()
            .filter(|payload| {
                matches!(
                    payload,
                    SystemPayload::IngressRefusal {
                        reason: IngressRefusalReason::Validation,
                        ..
                    }
                )
            })
            .count()
    }

    /// Recognized duplicates per request ID, each naming its original rows.
    fn duplicates(&self) -> BTreeMap<String, Vec<Vec<EventId>>> {
        let mut duplicates: BTreeMap<String, Vec<Vec<EventId>>> = BTreeMap::new();
        for payload in self.system() {
            if let SystemPayload::IngressDuplicateRecognized {
                request_id,
                originals,
                ..
            } = payload
            {
                duplicates
                    .entry(request_id.as_str().to_string())
                    .or_default()
                    .push(originals.iter().map(|original| original.event_id).collect());
            }
        }
        duplicates
    }

    /// FLOWIP-122i: every reattachment this run recorded, by source.
    fn reattachments(&self) -> Vec<(String, SourceReattachedFact)> {
        self.records
            .iter()
            .filter_map(|record| {
                let RunRecordData::Chain(row) = &record.record else {
                    return None;
                };
                let ChainPayload::Execution(ExecutionPayload::SourceReattached(fact)) =
                    &row.payload
                else {
                    return None;
                };
                Some((record.journal.stage.as_ref()?.key.clone(), fact.clone()))
            })
            .collect()
    }

    /// The web channel's rows around its live handoff, in journal order.
    fn web_handoff(&self) -> Vec<&'static str> {
        self.rows("web_orders", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::FlowControl(FlowControlPayload::CatchUpComplete { .. }) => {
                    Some("catch_up")
                }
                ChainPayload::Execution(ExecutionPayload::SourceReattached(_)) => {
                    Some("reattached")
                }
                _ if row.event_type() == CustomerOrderPlaced::event_type_name() => Some("order"),
                _ => None,
            })
            .collect()
    }

    fn reconstruction_completed(&self) -> bool {
        self.records.iter().any(|record| {
            matches!(
                &record.record,
                RunRecordData::System(row) if matches!(
                    row.payload,
                    SystemPayload::PipelineLifecycle(
                        PipelineLifecycleEvent::ReconstructionCompleted { .. }
                    )
                )
            )
        })
    }

    fn sinks_caught_up_follows(&self, stage: &str) -> bool {
        let Some(write) = self
            .rows(stage, RunJournalKind::Data)
            .filter(|row| {
                matches!(
                    row.payload,
                    ChainPayload::Execution(ExecutionPayload::EffectRecord(_))
                )
            })
            .last()
        else {
            return false;
        };
        self.records.iter().any(|record| match &record.record {
            RunRecordData::System(row) => {
                matches!(
                    row.payload,
                    SystemPayload::PipelineLifecycle(PipelineLifecycleEvent::SinksCaughtUp { .. })
                ) && CausalOrderingService::happened_before(
                    &write.envelope.provenance.journal.vector_clock,
                    &row.envelope.provenance.journal.vector_clock,
                )
            }
            RunRecordData::Chain(_) => false,
        })
    }

    /// How `store_orders` began in this run, up to its first order.
    fn store_opening(&self) -> Vec<String> {
        self.rows("store_orders", RunJournalKind::Data)
            .take_while(|row| row.event_type() != CustomerOrderPlaced::event_type_name())
            .map(|row| row.event_type())
            .collect()
    }

    fn store_read(&self, order: &str) -> bool {
        let order = format!("\"{order}\"");
        self.rows("store_orders", RunJournalKind::Data)
            .filter(|row| row.event_type() == "query.answered")
            .any(|row| serde_json::to_string(&row.payload).is_ok_and(|text| text.contains(&order)))
    }

    fn manifest(&self) -> serde_json::Value {
        serde_json::from_str(
            &std::fs::read_to_string(self.dir.join("run_manifest.json"))
                .expect("the manifest is readable"),
        )
        .expect("the manifest parses")
    }

    fn decision_rows(&self, stage: &str) -> Vec<(String, u64, u64)> {
        self.rows(stage, RunJournalKind::Data)
            .filter_map(decision_row)
            .collect()
    }

    /// The run this one resumed or replays.
    fn link(&self) -> Option<PathBuf> {
        let manifest = self.manifest();
        manifest["resume"]["resumed_from"]
            .as_str()
            .or(manifest["replay"]["replay_from"].as_str())
            .map(PathBuf::from)
    }

    fn status(&self) -> String {
        match &self.outcome {
            Some(RunOutcome::Completed) => "completed".into(),
            Some(RunOutcome::Failed { reason }) => format!("failed ({reason})"),
            Some(RunOutcome::Cancelled { reason }) => format!("cancelled ({reason})"),
            Some(RunOutcome::NotStarted) => "not started".into(),
            None => "no terminal outcome".into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ended {
    Natural,
    Interrupted {
        killed: bool,
    },
    /// Stopped gracefully once every outcome committed: an HTTP history's end.
    Stopped,
    Replay,
}

/// One scenario's history: its archives and what ended each one.
struct History {
    name: &'static str,
    scenario: Scenario,
    runs: Vec<(Archive, Ended)>,
    /// Orders whose gateway call was in flight at a cut.
    in_flight: BTreeSet<String>,
    /// What the lineage check shows about the gateway's call log.
    call_log: CallLogVerdict,
}

impl History {
    fn new(name: &'static str, scenario: &Scenario) -> Self {
        Self {
            name,
            scenario: scenario.clone(),
            runs: Vec::new(),
            in_flight: BTreeSet::new(),
            call_log: CallLogVerdict::Passed,
        }
    }

    /// Records `run`, which has exited and has no successor running yet. The
    /// orders the gateway called without an outcome in an interrupted run were
    /// in flight when it was cut.
    async fn record(&mut self, run: &Path, ended: Ended) -> &Archive {
        let archive = Archive::read(run).await;
        if matches!(ended, Ended::Interrupted { .. }) {
            let outcomes = archive.outcomes();
            self.in_flight.extend(
                self.scenario
                    .calls()
                    .iter()
                    .map(|call| call.order_id().to_string())
                    .filter(|order| !outcomes.contains_key(order)),
            );
        }
        self.runs.push((archive, ended));
        &self.runs[self.runs.len() - 1].0
    }

    fn archive(&self, run: &Path) -> &Archive {
        &self
            .runs
            .iter()
            .find(|(archive, _)| archive.dir == run)
            .expect("a recorded archive")
            .0
    }

    fn valid(&self) -> BTreeSet<String> {
        match self.scenario.http {
            Some(_) => http_ids().into_iter().chain(store_ids()).collect(),
            None => valid_ids(),
        }
    }

    /// I1 to I8 over every archive of this history. `control` is the natural
    /// run whose business result I5 compares; an HTTP history has none.
    fn check(&self, control: Option<&Archive>) {
        let name = self.name;
        let valid = self.valid();
        let answers = self.scenario.answers();
        let mut identities: BTreeMap<String, BTreeSet<EventId>> = BTreeMap::new();
        for (archive, ended) in &self.runs {
            let dir = archive.dir.display();
            let admitted = archive.admitted();
            // I1: one admission per order across the run and its resumes.
            let mut seen = BTreeSet::new();
            for (order, id) in &admitted {
                assert!(
                    seen.insert(order.clone()),
                    "{name} {dir}: {order} admitted twice"
                );
                identities.entry(order.clone()).or_default().insert(*id);
            }
            // I2: the invalid records are never admitted.
            for invalid in [INVALID_ORDER, INVALID_HTTP_ORDER] {
                assert!(
                    !seen.contains(invalid),
                    "{name} {dir}: {invalid} was admitted"
                );
            }
            // I3: one committed outcome per order.
            let outcomes = archive.outcomes();
            for (order, committed) in &outcomes {
                assert_eq!(
                    committed.len(),
                    1,
                    "{name} {dir}: {order} has {committed:?}"
                );
                assert_eq!(committed[0], decision(order), "{name} {dir}: {order}");
            }
            match (ended, control) {
                (Ended::Natural | Ended::Replay, Some(control)) => {
                    assert_eq!(seen, valid, "{name} {dir}: every valid order is admitted");
                    // I5: the business result equals the control's.
                    assert_eq!(outcomes, control.outcomes(), "{name} {dir}: outcomes");
                    assert_eq!(
                        archive.snapshot(),
                        control.snapshot(),
                        "{name} {dir}: ledger"
                    );
                    assert!(archive.snapshot().is_some(), "{name} {dir}: a final ledger");
                }
                // An HTTP history never reaches natural EOF, so I5 is dropped:
                // I3 checks every outcome and a stop never finalizes the ledger.
                (Ended::Stopped | Ended::Replay, None) => {
                    assert_eq!(seen, valid, "{name} {dir}: every valid order is admitted");
                    assert!(
                        outcomes.keys().eq(valid.iter()),
                        "{name} {dir}: every valid order has its outcome"
                    );
                    assert_eq!(archive.snapshot(), None, "{name} {dir}: no final ledger");
                }
                // I6: an interrupted archive is honest about completion.
                (Ended::Interrupted { .. }, _) => {
                    let channel = match self.scenario.http {
                        Some(_) => "web_orders",
                        None => "store_orders",
                    };
                    assert!(
                        !matches!(
                            archive.eof(channel),
                            Some(EofKind::Natural | EofKind::Poison)
                        ),
                        "{name} {dir}: {channel} stopped before its end"
                    );
                    assert_eq!(archive.snapshot(), None, "{name} {dir}: no final ledger");
                }
                (ended, _) => panic!("{name} {dir}: {ended:?} does not end this history"),
            }
            let read_past = seen.contains(FIRST_AFTER_INVALID);
            let mut lineage = vec![archive.dir.clone()];
            while let Some(link) = self
                .runs
                .iter()
                .find(|(run, _)| run.dir == lineage[lineage.len() - 1])
                .and_then(|(run, _)| run.link())
            {
                lineage.push(link);
            }
            let along = || {
                lineage
                    .iter()
                    .filter_map(|run| self.runs.iter().find(|(archive, _)| &archive.dir == run))
                    .map(|(archive, _)| archive)
            };
            let rejections: usize = along().map(Archive::rejections).sum();
            let rows: BTreeSet<u64> = along().flat_map(Archive::rejected_rows).collect();
            assert!(
                rows.len() <= 1 && (!read_past || rows.len() == 1),
                "{name} {dir}: rejected rows {rows:?} along {lineage:?}"
            );
            assert!(
                rejections >= rows.len(),
                "{name} {dir}: each rejected row is recorded at least once"
            );
            // The invalid HTTP order's refusal lives in the run that received it.
            let sends: Vec<&Answer> = answers
                .iter()
                .filter(|sent| sent.order_id == INVALID_HTTP_ORDER && lineage.contains(&sent.run))
                .map(|sent| &sent.answer)
                .collect();
            let rejected = sends
                .iter()
                .filter(|answer| matches!(answer, Answer::Rejected { .. }))
                .count();
            let refusals: usize = along().map(Archive::http_rejections).sum();
            assert!(
                (rejected..=sends.len()).contains(&refusals),
                "{name} {dir}: HTTP refusals along {lineage:?}"
            );
            // I12 (FLOWIP-122i): only hosted ingress reattaches, and each
            // resumed run records that its sender redelivers, after the web
            // channel's watermark and before its first live order.
            let resumed = archive.manifest()["resume"]["resume_generation"].as_u64();
            let expected = match (self.scenario.http, resumed, ended) {
                (Some(_), Some(generation), Ended::Interrupted { .. } | Ended::Stopped) => {
                    vec![(
                        "web_orders".to_string(),
                        SourceReattachedFact {
                            generation,
                            guarantee: ReattachGuarantee::SenderRedelivers,
                        },
                    )]
                }
                _ => Vec::new(),
            };
            assert_eq!(
                archive.reattachments(),
                expected,
                "{name} {dir}: reattachments"
            );
            if !expected.is_empty() {
                let handoff = archive.web_handoff();
                let at = handoff
                    .iter()
                    .position(|row| *row == "reattached")
                    .expect("the reattachment is on the web channel");
                assert!(
                    handoff[..at].last() == Some(&"catch_up")
                        && handoff[at + 1..].iter().all(|row| *row == "order"),
                    "{name} {dir}: {handoff:?}"
                );
            }
            let transitions = archive.transitions();
            let writers: BTreeSet<_> = archive
                .records
                .iter()
                .filter_map(|record| record.journal.stage.as_ref())
                .map(|stage| &stage.key)
                .collect();
            assert_eq!(
                transitions.keys().collect::<BTreeSet<_>>(),
                writers,
                "{name} {dir}: each stage writes transition facts"
            );
            for (stage, facts) in transitions {
                assert_eq!(
                    facts.first().map(|fact| fact.event),
                    Some(SupervisorEventName::Initialize),
                    "{name} {dir}: {stage} opens on a transition fact of its own run"
                );
                assert!(
                    facts
                        .windows(2)
                        .all(|pair| pair[0].to_state == pair[1].from_state),
                    "{name} {dir}: the transition facts of {stage} form one chain"
                );
                assert_eq!(
                    facts
                        .iter()
                        .filter(|fact| fact.event == SupervisorEventName::Initialize)
                        .count(),
                    1,
                    "{name} {dir}: {stage} writes the transition facts of its own run only"
                );
            }
            if let Some((parent, _)) = archive
                .link()
                .and_then(|link| self.runs.iter().find(|(run, _)| run.dir == link))
            {
                assert!(
                    parent.transitions().values().any(|facts| !facts.is_empty()),
                    "{name} {dir}: the parent run has transition facts to read past"
                );
            }
        }
        for (order, ids) in &identities {
            assert_eq!(
                ids.len(),
                1,
                "{name}: {order} has several identities {ids:?}"
            );
        }

        // I4: one decision per order at the gateway; replays only in flight.
        let calls = self.scenario.calls();
        let completed = self
            .runs
            .iter()
            .any(|(_, ended)| matches!(ended, Ended::Natural | Ended::Stopped));
        for order in &valid {
            let decided: Vec<&'static str> = calls
                .iter()
                .filter(|call| call.order_id() == order && call.result == CallResult::Decided)
                .filter_map(GatewayCall::decision)
                .collect();
            if completed {
                assert_eq!(
                    decided,
                    [decision(order)],
                    "{name}: the gateway decided {order} once"
                );
            } else {
                assert!(decided.len() <= 1, "{name}: {order} decided {decided:?}");
            }
        }
        for call in calls
            .iter()
            .filter(|call| call.result == CallResult::Replayed)
        {
            assert!(
                self.in_flight.contains(call.order_id()),
                "{name}: {} replayed without being in flight at a cut",
                call.order_id()
            );
        }
        let run_dirs: Vec<PathBuf> = self
            .runs
            .iter()
            .map(|(archive, _)| archive.dir.clone())
            .collect();
        let check =
            verify_call_logs(&run_dirs, &[self.scenario.ledger()]).expect("the lineage check runs");
        let CallLogCheck::Judged { logs, .. } = &check else {
            panic!("{name}: the history's runs name one lineage: {check:?}");
        };
        assert_eq!(
            logs[0].verdict, self.call_log,
            "{name}: the lineage check over the gateway's call log: {logs:?}"
        );

        let mut lines: BTreeMap<String, usize> = BTreeMap::new();
        for receipt in read_lines::<Receipt>(&self.scenario.receipts()) {
            *lines.entry(receipt.order_id).or_default() += 1;
        }
        let mut settled: BTreeMap<EventId, String> = BTreeMap::new();
        for (archive, _) in &self.runs {
            settled.extend(archive.delivered());
        }
        let mut delivered: BTreeMap<String, usize> = BTreeMap::new();
        for order in settled.into_values() {
            *delivered.entry(order).or_default() += 1;
        }
        let kills = self
            .runs
            .iter()
            .filter(|(_, ended)| matches!(ended, Ended::Interrupted { killed: true }))
            .count();
        let mut uncommitted = 0;
        for (order, written) in &lines {
            let committed = delivered.get(order).copied().unwrap_or(0);
            assert!(
                *written == committed || *written == committed + 1,
                "{name}: {order} written {written}, delivered {committed}"
            );
            uncommitted += written - committed;
        }
        assert!(
            uncommitted <= kills,
            "{name}: {uncommitted} uncommitted receipts"
        );
        if completed {
            for order in valid.iter().filter(|order| decision(order) == AUTHORIZED) {
                assert!(lines.contains_key(order), "{name}: {order} has no receipt");
            }
        }
        if self.scenario.http.is_some() {
            self.check_answers(&answers);
        }
        self.check_recorded_order();
    }

    fn check_recorded_order(&self) {
        let name = self.name;
        let canonical = |path: &Path| std::fs::canonicalize(path).unwrap_or(path.to_path_buf());
        let mut recorded_archives = 0;
        let mut rows_seen = 0;
        for (archive, _) in &self.runs {
            let dir = archive.dir.display();
            if archive.manifest()["stages"]["authorize_payment"]["delivery_order"] != "recorded" {
                continue;
            }
            recorded_archives += 1;
            rows_seen += archive.decision_rows("authorize_payment").len();
            let input_of: BTreeMap<EventId, &str> = ["web_orders", "store_orders"]
                .into_iter()
                .flat_map(|source| {
                    archive
                        .rows(source, RunJournalKind::Data)
                        .map(move |row| (*row.id(), source))
                })
                .collect();
            let mut governing: Option<String> = None;
            for row in archive.rows("authorize_payment", RunJournalKind::Data) {
                if let Some(selection) = decision_row(row) {
                    governing = Some(selection.0);
                    continue;
                }
                let parent = row.envelope.provenance.event.causality.parent_ids.last();
                if let Some(input) = parent.and_then(|parent| input_of.get(parent)) {
                    assert_eq!(
                        governing.as_deref(),
                        Some(*input),
                        "{name} {dir}: {} lies under no decision row naming {input}",
                        row.event_type()
                    );
                }
            }
            if !archive.manifest()["resume"].is_object() {
                continue;
            }
            let rows = archive.decision_rows("authorize_payment");
            let reached = archive.outcomes().values().flatten().count() as u64;
            let ancestors = std::iter::successors(Some(archive), |run| {
                let link = canonical(&run.link()?);
                self.runs
                    .iter()
                    .map(|(other, _)| other)
                    .find(|other| canonical(&other.dir) == link)
            });
            for ancestor in ancestors.skip(1) {
                let recorded = ancestor.decision_rows("authorize_payment");
                let due = recorded
                    .iter()
                    .filter(|(_, delivered, _)| *delivered < reached)
                    .count();
                assert!(
                    rows.len() >= due && rows.iter().zip(&recorded).all(|(row, then)| row == then),
                    "{name} {dir}: after {reached} outcomes the resume's decision rows {rows:?} \
                     depart from {}'s {recorded:?}",
                    ancestor.dir.display()
                );
            }
        }
        assert!(
            recorded_archives == 0 || rows_seen > 0,
            "{name}: a recorded fan-in wrote no decision rows"
        );
    }

    /// I11: every answer the sender recorded agrees with the journal.
    fn check_answers(&self, answers: &[Sent]) {
        let name = self.name;
        let mut rows: BTreeMap<String, BTreeSet<EventId>> = BTreeMap::new();
        for (archive, _) in &self.runs {
            for (key, id) in archive.requests() {
                rows.entry(key).or_default().insert(id);
            }
        }
        let mut last = BTreeMap::new();
        for sent in answers {
            let order = &sent.order_id;
            let named = rows.get(&request_key(order));
            match &sent.answer {
                // No 202 lacks a row, and each names the key's one row.
                Answer::Committed { event_id } | Answer::Duplicate { event_id } => assert_eq!(
                    named,
                    Some(&BTreeSet::from([*event_id])),
                    "{name}: {order} answered {:?}",
                    sent.answer
                ),
                Answer::Rejected { code } => {
                    assert_eq!(order, INVALID_HTTP_ORDER, "{name}: {order} rejected");
                    assert_eq!(code, "validation_failed", "{name}: {order}");
                    assert_eq!(named, None, "{name}: a rejected order has no row");
                }
                Answer::Unknown => {}
            }
            last.insert(order, &sent.answer);
        }
        // Every unknown is resent until it resolves.
        for (order, answer) in last {
            assert_ne!(answer, &Answer::Unknown, "{name}: {order} never resolved");
        }
        // Each duplicate has one duplicate fact, naming that row, in its run.
        for (archive, _) in &self.runs {
            let mut answered: BTreeMap<String, Vec<Vec<EventId>>> = BTreeMap::new();
            for sent in answers.iter().filter(|sent| sent.run == archive.dir) {
                if let Answer::Duplicate { event_id } = sent.answer {
                    answered
                        .entry(request_key(&sent.order_id))
                        .or_default()
                        .push(vec![event_id]);
                }
            }
            assert_eq!(
                archive.duplicates(),
                answered,
                "{name} {}: duplicate facts",
                archive.dir.display()
            );
        }
    }

    /// Every archive's `obzenflow show --jsonl` equals the checker's records.
    fn report(&self) {
        for (archive, _) in &self.runs {
            let output = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
                .arg("show")
                .arg(&archive.dir)
                .args(["--jsonl", "--include-runtime"])
                .output()
                .expect("obzenflow show runs");
            assert!(
                output.status.success(),
                "{}",
                String::from_utf8_lossy(&output.stderr)
            );
            let shown: Vec<serde_json::Value> = String::from_utf8(output.stdout)
                .expect("show prints UTF-8")
                .lines()
                .map(|line| serde_json::from_str(line).expect("one record per line"))
                .collect();
            let read: Vec<serde_json::Value> = archive
                .records
                .iter()
                .map(|record| serde_json::to_value(record).expect("a record serializes"))
                .collect();
            let run = read.first().map(|record| record["run"].clone());
            let (own, lineage): (Vec<_>, Vec<_>) = shown
                .into_iter()
                .partition(|line| Some(&line["run"]) == run.as_ref());
            let own: Vec<_> = own
                .into_iter()
                .map(|mut line| {
                    line.as_object_mut().expect("a record").remove("repeat_of");
                    line
                })
                .collect();
            assert_eq!(
                own,
                read,
                "{}: show differs from the checker",
                archive.dir.display()
            );
            for line in &lineage {
                assert_eq!(
                    (
                        line["journal"]["kind"].as_str(),
                        line["journal"]["stage"]["stage_type"].as_str()
                    ),
                    (Some("error"), Some("FiniteSource")),
                    "{}: show lists only earlier runs' source error records",
                    archive.dir.display()
                );
            }
            println!(
                "{}: {} · obzenflow show {}",
                self.name,
                archive.status(),
                archive.dir.display()
            );
        }
    }
}

/// I7: a strict replay calls no gateway and `obzenflow verify` certifies it.
async fn strict_replay(history: &mut History, archive: &Path) -> PathBuf {
    let scenario = history.scenario.clone();
    scenario.without_inputs();
    let calls = scenario.calls();
    let replayed = Child::spawn(&scenario, replay(archive), None)
        .completed()
        .await;
    assert_eq!(
        scenario.calls(),
        calls,
        "{}: a replay calls no gateway",
        history.name
    );
    let verdict = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
        .args(["verify", "--baseline"])
        .arg(archive)
        .arg("--candidate")
        .arg(&replayed)
        .output()
        .expect("obzenflow verify runs");
    assert_eq!(
        verdict.status.code(),
        Some(0),
        "{}: {}",
        history.name,
        String::from_utf8_lossy(&verdict.stdout)
    );
    history.record(&replayed, Ended::Replay).await;
    replayed
}

fn is_action_row(row: &JournalRecord<ChainPayload>) -> bool {
    row.consumes_data_credit() || row.authored().effect_provenance.is_some()
}

fn around_crossing<'a>(
    archive: &'a Archive,
    stage: &'a str,
) -> (
    Vec<&'a JournalRecord<ChainPayload>>,
    Vec<&'a JournalRecord<ChainPayload>>,
) {
    let rows: Vec<_> = archive.rows(stage, RunJournalKind::Data).collect();
    let marker = rows
        .iter()
        .position(|row| {
            matches!(
                &row.payload,
                ChainPayload::FlowControl(FlowControlPayload::CatchUpComplete { .. })
            )
        })
        .unwrap_or_else(|| panic!("{stage} crosses"));
    let actions = |rows: &[&'a JournalRecord<ChainPayload>]| {
        rows.iter()
            .copied()
            .filter(|row| is_action_row(row))
            .collect()
    };
    (actions(&rows[..marker]), actions(&rows[marker + 1..]))
}

fn assert_lineage_at_crossing(archive: &Archive, stage: &str, name: &str) {
    let (rebuilt, live) = around_crossing(archive, stage);
    assert!(
        rebuilt
            .iter()
            .all(|row| row.authored().replay_context.is_some()),
        "{name}: every row {stage} rebuilt carries replay_context"
    );
    assert!(
        live.iter()
            .all(|row| row.authored().replay_context.is_none()),
        "{name}: no row {stage}'s live work wrote carries replay_context"
    );
}

/// The first cut: web orders finished, store orders stalled behind the held
/// order, which the gateway charged without a committed outcome.
async fn first_cut(scenario: &Scenario, child: &Child, name: &str) -> PathBuf {
    let run = child.run().await;
    cut(&run, name, |archive| {
        archive.eof("web_orders") == Some(EofKind::Natural)
            && archive.facts::<CustomerOrderPlaced>("store_orders").count() >= 8
            && scenario
                .calls()
                .iter()
                .any(|call| call.order_id() == FIRST_CUT)
            && !archive.outcomes().contains_key(FIRST_CUT)
    })
    .await;
    run
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_execution_contract() {
    // S0: natural completion, the control. S1: its strict replay.
    let s0 = Scenario::fresh("s0");
    let mut control = History::new("S0", &s0);
    let run = Child::spawn(&s0, Vec::new(), None).completed().await;
    control.record(&run, Ended::Natural).await;
    strict_replay(&mut control, &run).await;
    let reference = Archive::read(&run).await;
    control.check(Some(&reference));
    control.report();

    // S2: SIGTERM at the cut, the hold then released; resume. S3: replay.
    let s2 = Scenario::fresh("s2");
    let mut stopped = History::new("S2", &s2);
    let child = Child::spawn(&s2, Vec::new(), Some(Hold::Gateway(FIRST_CUT.into())));
    let run = first_cut(&s2, &child, "S2").await;
    child.signal(Signal::Term);
    std::fs::write(s2.release(), b"").expect("release the held order");
    assert!(
        child.exit().await.success(),
        "S2: a stopped run exits cleanly"
    );
    stopped
        .record(&run, Ended::Interrupted { killed: false })
        .await;
    s2.without_web_input();
    let resumed = Child::spawn(&s2, resume(&run), None).completed().await;
    stopped.record(&resumed, Ended::Natural).await;
    strict_replay(&mut stopped, &resumed).await;
    stopped.check(Some(&reference));
    stopped.report();

    let s4 = Scenario::fresh("s4");
    let child = Child::spawn(&s4, Vec::new(), Some(Hold::Gateway(FIRST_CUT.into())));
    let killed = first_cut(&s4, &child, "S4").await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    let (s5, killed_copy) = Scenario::copied("s5", &s4, &killed);

    // S5: a second SIGKILL inside S4's resumed run, after its reconstruction
    // completes; resume of the resume.
    let mut after_rebuild = History::new("S5", &s5);
    after_rebuild
        .record(&killed_copy, Ended::Interrupted { killed: true })
        .await;
    let child = Child::spawn(
        &s5,
        resume(&killed_copy),
        Some(Hold::Gateway(SECOND_CUT.into())),
    );
    let torn = child.run().await;
    cut(&torn, "S5", |archive| {
        archive.reconstruction_completed()
            && s5.calls().iter().any(|call| call.order_id() == SECOND_CUT)
            && !archive.outcomes().contains_key(SECOND_CUT)
    })
    .await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    after_rebuild
        .record(&torn, Ended::Interrupted { killed: true })
        .await;
    let refused = Child::spawn(&s5, replay(&torn), None);
    let log = refused.log.clone();
    assert_eq!(
        refused.exit().await.code(),
        Some(2),
        "S5: the replay refuses"
    );
    let refusal = read_log(&log);
    assert!(
        refusal.contains(&format!(
            "ObzenFlow cannot replay {torn}, because the run is interrupted and has no terminal \
             record.\nResume it with --resume-from {operand}. To replay its recorded prefix \
             instead, add --allow-incomplete-archive.",
            torn = torn.display(),
            operand = obzenflow_infra::application::shell_path(&torn)
        )),
        "S5: the replay refusal names the resume: {refusal}"
    );
    let rebuilt_head = Child::spawn(&s5, resume(&torn), None).completed().await;
    after_rebuild.record(&rebuilt_head, Ended::Natural).await;

    // S7: S4's archive again refuses before any run starts, naming the head.
    let calls = s5.calls();
    let runs = s5.runs();
    let refused = Child::spawn(&s5, resume(&killed_copy), None);
    let log = refused.log.clone();
    assert_eq!(
        refused.exit().await.code(),
        Some(2),
        "S7: the resume refuses"
    );
    assert_eq!(s5.runs(), runs, "S7: no run starts");
    assert_eq!(s5.calls(), calls, "S7: no gateway call");
    let refusal = std::fs::read_to_string(log).expect("the refusal is logged");
    assert!(
        refusal.contains(&format!(
            "ObzenFlow cannot resume {}, because another run resumed it. {} is the head of this \
             history.",
            killed_copy.display(),
            rebuilt_head.display()
        )),
        "{refusal}"
    );

    let refused = Child::spawn(&s5, replay(&killed_copy), None);
    let log = refused.log.clone();
    assert_eq!(refused.exit().await.code(), Some(2));
    let refusal = read_log(&log);
    let word = refusal
        .lines()
        .find_map(|line| line.strip_prefix("Replay it with --replay-from "))
        .and_then(|command| command.strip_suffix('.'))
        .unwrap_or_else(|| panic!("The refusal must name the replay command: {refusal}"));
    let parsed = std::process::Command::new("sh")
        .args(["-c", &format!(r"printf '%s\0' {word}")])
        .output()
        .unwrap();
    assert!(parsed.status.success(), "{parsed:?}");
    let operand = std::ffi::OsStr::from_bytes(parsed.stdout.strip_suffix(&[0]).unwrap());
    assert_eq!(Path::new(operand), rebuilt_head);
    strict_replay(&mut after_rebuild, Path::new(operand)).await;
    after_rebuild.check(Some(&reference));
    after_rebuild.report();

    std::fs::rename(&rebuilt_head, s5.root.join("saved-head")).unwrap();
    let missing = format!(
        "The continuation claim in {torn} names {head}, but the directory {head} is missing.\n\
         Restore {head} to check whether this history can resume.",
        torn = torn.display(),
        head = rebuilt_head.display()
    );
    for flagged in [false, true] {
        let mut args = replay(&killed_copy);
        if flagged {
            args.push("--allow-incomplete-archive".into());
        }
        let child = Child::spawn(&s5, args, None);
        let log = child.log.clone();
        let replay_run = if flagged {
            Some(child.run().await)
        } else {
            None
        };
        assert_eq!(child.exit().await.code(), Some(2));
        let output = read_log(&log);
        let primary = if let Some(run) = replay_run {
            let archive = Archive::read(&run).await;
            let fatal = archive
                .rows("authorize_payment", RunJournalKind::Error)
                .find_map(|row| match &row.payload {
                    ChainPayload::Execution(ExecutionPayload::StageFatalRecorded(fatal)) => {
                        Some(fatal)
                    }
                    _ => None,
                })
                .expect("the effect recorded its stop");
            assert_eq!(
                fatal.reason,
                obzenflow_core::event::StageFatalReason::RecordingEnded
            );
            format!(
                "stage '{}' reached the end of its recording at input {}",
                fatal.stage_key,
                fatal.input_position.expect("the effect recorded an input")
            )
        } else {
            format!(
                "ObzenFlow cannot replay {}, because the run is interrupted and has no terminal \
                 record",
                killed_copy.display()
            )
        };
        assert!(
            output.contains(&primary) && output.contains(&missing),
            "{output}"
        );
        assert!(!output.contains("--resume-from "), "{output}");
    }

    for (name, killed) in [("S8", false), ("S8b", true)] {
        let scenario = Scenario::fresh(&name.to_lowercase());
        let mut never_read = History::new(name, &scenario);
        never_read.call_log = CallLogVerdict::Uncertified(CallLogLimit::NoFirstRunCall);
        std::fs::remove_file(scenario.store_input()).expect("replace the store input");
        assert!(std::process::Command::new("mkfifo")
            .arg(scenario.store_input())
            .status()
            .expect("mkfifo runs")
            .success());
        let child = Child::spawn(&scenario, Vec::new(), None);
        let failed_log = child.log.clone();
        let run = child.run().await;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(archive) = Archive::try_read(&run).await {
                if archive
                    .admitted()
                    .iter()
                    .any(|(order, _)| order.starts_with("W-"))
                {
                    break;
                }
            }
            assert!(
                Instant::now() < deadline,
                "{name}: web orders were never recorded"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if killed {
            child.signal(Signal::Kill);
        } else {
            std::fs::OpenOptions::new()
                .write(true)
                .open(scenario.store_input())
                .and_then(|mut fifo| fifo.write_all(b"store_orders: [\n"))
                .expect("feed malformed bytes to the held open");
        }
        assert!(
            !child.exit().await.success(),
            "{name}: the run does not complete"
        );
        never_read.record(&run, Ended::Interrupted { killed }).await;
        std::fs::remove_file(scenario.store_input()).expect("remove the FIFO");
        std::fs::write(scenario.store_input(), store_input()).expect("restore store orders");
        let web_calls = scenario
            .calls()
            .iter()
            .filter(|call| call.order_id().starts_with("W-"))
            .count();
        assert_eq!(web_calls, 0, "{name}: nothing is charged before the cut");
        let remedy = format!(
            "To continue this run, remove the cause of the failure. Then add --resume-from {}.",
            run.display()
        );
        assert_eq!(
            read_log(&failed_log).contains(&remedy),
            !killed,
            "{name}: only the failed run's output names its plain resume"
        );
        let resuming = Child::spawn(&scenario, resume(&run), None);
        let resumed_log = resuming.log.clone();
        let resumed = resuming.completed().await;
        let warning = format!(
            "ObzenFlow resumes {}, which failed. If the cause of that failure is still present, \
             this run fails in the same way.",
            run.display()
        );
        assert_eq!(
            read_log(&resumed_log).contains(&warning),
            !killed,
            "{name}: only the resume of the failed run prints the warning"
        );
        let opening = never_read
            .record(&resumed, Ended::Natural)
            .await
            .store_opening();
        assert!(
            opening.iter().any(|row| row == "query.answered"),
            "{name}: the resumed source reads before its first order: {opening:?}"
        );
        let web_calls_after: Vec<String> = scenario
            .calls()
            .iter()
            .filter(|call| call.order_id().starts_with("W-"))
            .map(|call| call.order_id().to_string())
            .collect();
        let distinct: BTreeSet<&String> = web_calls_after.iter().collect();
        assert_eq!(
            distinct.len(),
            web_calls_after.len(),
            "{name}: the resume charges each web order once"
        );
        never_read.check(Some(&reference));
        assert_eq!(
            never_read.archive(&run).rejections(),
            0,
            "{name}: nothing was read"
        );
        never_read.report();
    }

    let s9 = Scenario::narrow("s9");
    let mut kept = History::new("S9", &s9);
    let child = Child::spawn(&s9, Vec::new(), Some(Hold::Gateway("S-01".into())));
    let killed = child.run().await;
    cut(&killed, "S9", |archive| {
        archive.rejections() == 1
            && archive.store_read(FIRST_AFTER_INVALID)
            && s9.calls().iter().any(|call| call.order_id() == "S-01")
            && !archive
                .admitted()
                .iter()
                .any(|(order, _)| order == FIRST_AFTER_INVALID)
    })
    .await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    kept.record(&killed, Ended::Interrupted { killed: true })
        .await;
    let resumed = Child::spawn(&s9, resume(&killed), None).completed().await;
    let again = kept.record(&resumed, Ended::Natural).await;
    assert_eq!(
        again.rejections(),
        0,
        "S9: the rejection of S-BAD stays in the run that read past it"
    );
    let replayed = strict_replay(&mut kept, &resumed).await;
    for run in [&resumed, &replayed] {
        assert_rejection_shown_once(run, &killed);
    }
    kept.check(Some(&reference));
    kept.report();
}

fn assert_rejection_shown_once(run: &Path, first_run: &Path) {
    let rejected = shown_rejections(run);
    assert_eq!(rejected.len(), 1, "{}: {rejected:?}", run.display());
    assert_eq!(rejected[0]["run"]["flow_id"], json!(flow_id(first_run)));
    assert!(rejected[0].get("repeat_of").is_none());
    let journals = shown_journal_counts(run);
    let store = journals
        .lines()
        .find(|line| line.trim_start().starts_with("store_orders"))
        .expect("the store channel's counts");
    assert!(store.trim_end().ends_with(" 1 Validation"), "{store}");
}

fn shown_rejections(run: &Path) -> Vec<serde_json::Value> {
    show(run, &["--jsonl"])
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("one record per line"))
        .filter(|line| {
            line["record"]["envelope"]["provenance"]["event"]["event_type"]
                == "runtime.source.record_rejected"
        })
        .collect()
}

fn shown_journal_counts(run: &Path) -> String {
    show(run, &["--color", "never"])
        .split_once("\nJOURNALS\n")
        .expect("a journal summary")
        .1
        .to_string()
}

fn show(run: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
        .arg("show")
        .arg(run)
        .args(args)
        .output()
        .expect("obzenflow show runs");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).expect("show prints UTF-8")
}

fn flow_id(dir: &Path) -> String {
    let manifest: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("run_manifest.json")).expect("a manifest"))
            .expect("the manifest parses");
    manifest["flow_id"]
        .as_str()
        .expect("a flow id")
        .trim_start_matches("flow_")
        .to_string()
}

/// FLOWIP-084l B5: the HTTP rows. One lineage over the mixed store and HTTP
/// graph takes each cut in its own run, then stops gracefully; I7 strictly
/// replays that stopped archive.
#[tokio::test(flavor = "multi_thread")]
async fn durable_execution_contract_over_http() {
    let scenario = Scenario::over_http("http");
    let sender = Sender::new(&scenario);
    let mut history = History::new("HTTP", &scenario);
    let mut pool = http_ids().into_iter();

    let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Gateway(FIRST_CUT.into())));
    let first = child.run().await;
    sender.live().await;
    cut(&first, "H1", |archive| {
        scenario
            .calls()
            .iter()
            .any(|call| call.order_id() == FIRST_CUT)
            && !archive.outcomes().contains_key(FIRST_CUT)
    })
    .await;
    let uncommitted = sender.until_stalled(&first, &mut pool).await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    let at_kill = Archive::read(&first).await;
    assert!(
        at_kill.read_orders().contains(&uncommitted),
        "H1: the member of {uncommitted} is recorded"
    );
    assert!(
        at_kill
            .admitted()
            .iter()
            .all(|(order, _)| *order != uncommitted),
        "H1: {uncommitted} has no row"
    );
    history
        .record(&first, Ended::Interrupted { killed: true })
        .await;

    let held = pool.next().expect("an order to hold");
    let child = Child::spawn(&scenario, resume(&first), Some(Hold::Gateway(held.clone())));
    let second = child.run().await;
    sender.live().await;
    assert!(sender
        .resend_unknown(&second, &[&first])
        .await
        .contains(&uncommitted));
    let rebuilt: Vec<EventId> = Archive::read(&second)
        .await
        .admitted()
        .into_iter()
        .filter(|(order, _)| *order == uncommitted)
        .map(|(_, event_id)| event_id)
        .collect();
    let [rebuilt] = rebuilt[..] else {
        panic!("H2: {uncommitted} has one row, found {rebuilt:?}");
    };
    let retried = scenario
        .answers()
        .into_iter()
        .rev()
        .find(|sent| sent.order_id == uncommitted)
        .map(|sent| sent.answer);
    assert_eq!(
        retried,
        Some(Answer::Duplicate { event_id: rebuilt }),
        "H2: the retry of {uncommitted} names its rebuilt row"
    );
    sender.settle(&second, &held).await;
    until(&second, "H2", |archive| {
        scenario.calls().iter().any(|call| call.order_id() == held)
            && !archive.outcomes().contains_key(&held)
    })
    .await;
    let lost = sender.until_stalled(&second, &mut pool).await;
    std::fs::write(scenario.release(), b"").expect("release the held order");
    until(&second, "H2", |archive| {
        archive.admitted().iter().any(|(order, _)| *order == lost)
    })
    .await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    history
        .record(&second, Ended::Interrupted { killed: true })
        .await;

    let child = Child::spawn(&scenario, resume(&second), None);
    let third = child.run().await;
    sender.live().await;
    assert!(sender
        .resend_unknown(&third, &[&first, &second])
        .await
        .contains(&lost));
    assert_eq!(
        sender.send(&third, &uncommitted).await,
        Answer::Duplicate { event_id: rebuilt },
        "H3: the further retry of {uncommitted} names the same row"
    );
    let acknowledged = pool.next().expect("an order to acknowledge");
    sender.settle(&third, &acknowledged).await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    history
        .record(&third, Ended::Interrupted { killed: true })
        .await;

    // H4: the last resume refuses an invalid order, sends the rest and stops
    // once every outcome and receipt has committed.
    let child = Child::spawn(&scenario, resume(&third), None);
    let last = child.run().await;
    sender.live().await;
    assert!(sender
        .resend_unknown(&last, &[&first, &second, &third])
        .await
        .is_empty());
    assert_eq!(
        sender.resolve(&last, INVALID_HTTP_ORDER).await,
        Answer::Rejected {
            code: "validation_failed".into()
        }
    );
    for order in pool {
        sender.settle(&last, &order).await;
    }
    let valid = history.valid();
    until(&last, "H4", |archive| {
        let receipts: BTreeSet<String> = read_lines::<Receipt>(&scenario.receipts())
            .into_iter()
            .map(|receipt| receipt.order_id)
            .collect();
        archive.outcomes().keys().eq(valid.iter())
            && valid
                .iter()
                .filter(|order| decision(order) == AUTHORIZED)
                .all(|order| receipts.contains(order))
    })
    .await;
    child.signal(Signal::Term);
    assert!(
        child.exit().await.success(),
        "H4: a stopped run exits cleanly"
    );
    history.record(&last, Ended::Stopped).await;
    strict_replay(&mut history, &last).await;
    history.check(None);
    history.report();
}

fn strip_ansi(text: &str) -> String {
    let mut plain = String::with_capacity(text.len());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for code in chars.by_ref() {
                if code.is_ascii_alphabetic() {
                    break;
                }
            }
            continue;
        }
        plain.push(c);
    }
    plain
}

fn read_log(log: &Path) -> String {
    strip_ansi(&std::fs::read_to_string(log).expect("the child log is readable"))
}

fn inspected(run: &Path) -> String {
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
        .arg("inspect")
        .arg(run)
        .output()
        .expect("obzenflow inspect runs");
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).expect("inspect prints UTF-8")
}

fn inspected_verdict(text: &str, label: &str) -> String {
    let mut lines = text.lines().skip_while(|line| !line.starts_with(label));
    let first = lines
        .next()
        .unwrap_or_else(|| panic!("inspect prints {label}: {text}"));
    std::iter::once(&first[12..])
        .chain(
            lines
                .take_while(|line| line.starts_with("            "))
                .map(|line| &line[12..]),
        )
        .collect::<Vec<_>>()
        .join("\n")
}

fn inspected_verdicts(run: &Path) -> (String, String) {
    let text = inspected(run);
    (
        inspected_verdict(&text, "replay:"),
        inspected_verdict(&text, "resume:"),
    )
}

fn copy_run(run: &Path, into: &Scenario) -> PathBuf {
    let copy = into
        .journals()
        .join("flows")
        .join(run.file_name().expect("a run directory"));
    std::fs::create_dir_all(&copy).expect("create the copy");
    for entry in std::fs::read_dir(run).expect("read the run") {
        let entry = entry.expect("a run file");
        std::fs::copy(entry.path(), copy.join(entry.file_name())).expect("copy a run file");
    }
    std::fs::canonicalize(copy).expect("resolve the copy")
}

fn settled_input(row: &JournalRecord<ChainPayload>) -> Option<&EventId> {
    match &row.payload {
        ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
            if matches!(record.outcome, EffectOutcomePayload::Succeeded { .. }) =>
        {
            row.envelope.provenance.event.causality.parent_ids.first()
        }
        _ => None,
    }
}

fn delivered_keys<T: TypedPayload + DeserializeOwned, K: Clone>(
    archive: &Archive,
    upstream: &str,
    sink: &str,
    key: impl Fn(T) -> K,
) -> Vec<K> {
    let keys: BTreeMap<EventId, K> = archive
        .facts::<T>(upstream)
        .map(|(row, fact)| (*row.id(), key(fact)))
        .collect();
    archive
        .rows(sink, RunJournalKind::Data)
        .filter_map(|row| keys.get(settled_input(row)?).cloned())
        .collect()
}

fn verify_exit(baseline: &Path, candidate: &Path) -> (Option<i32>, String) {
    let verdict = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
        .args(["verify", "--baseline"])
        .arg(baseline)
        .arg("--candidate")
        .arg(candidate)
        .output()
        .expect("obzenflow verify runs");
    (
        verdict.status.code(),
        String::from_utf8_lossy(&verdict.stdout).into_owned(),
    )
}

fn run_files(run: &Path) -> BTreeSet<std::ffi::OsString> {
    std::fs::read_dir(run)
        .expect("read the run directory")
        .map(|entry| entry.expect("a run file").file_name())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_running_run_refuses_resume_and_replay() {
    let scenario = Scenario::fresh("still_running");
    let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Gateway(FIRST_CUT.into())));
    let running = first_cut(&scenario, &child, "still running").await;
    let files = run_files(&running);
    let runs = scenario.runs();
    let (inspected_replay, inspected_resume) = inspected_verdicts(&running);
    for (args, verb, inspected) in [
        (resume(&running), "resume", &inspected_resume),
        (replay(&running), "replay", &inspected_replay),
    ] {
        let refused = Child::spawn(&scenario, args, None);
        let log = refused.log.clone();
        assert_eq!(refused.exit().await.code(), Some(2), "the {verb} refuses");
        let refusal = std::fs::read_to_string(log).expect("the refusal is logged");
        assert!(
            refusal.contains(&format!(
                "ObzenFlow cannot {verb} {}, because the run still has a live writer.\nStop the \
                 run. Then {verb} it again.",
                running.display()
            )),
            "{refusal}"
        );
        assert!(
            inspected.starts_with("ObzenFlow cannot ") && refusal.contains(inspected.as_str()),
            "inspect's {verb} verdict {inspected:?} is the flow binary's refusal: {refusal}"
        );
        assert_eq!(scenario.runs(), runs, "the {verb} leaves no run directory");
        assert_eq!(
            run_files(&running),
            files,
            "the {verb} writes nothing into the running run"
        );
    }
    std::fs::write(scenario.release(), b"").expect("release the held order");
    assert!(child.exit().await.success(), "the running run completes");
}

mod then_live {
    use super::*;
    use obzenflow::flow::{join, merge};
    use obzenflow::middleware::rate_limit;
    use obzenflow::stages::{joins, merges};
    use obzenflow_core::event::payloads::execution_payload::{JoinPhaseFact, StageLifecycleFact};
    use obzenflow_core::StageKey;

    const ACCOUNTS: [&str; 4] = ["a-1", "a-2", "a-3", "a-4"];
    const ENTRIES: [(&str, &str); 5] = [
        ("a-1", "e-1"),
        ("a-2", "e-2"),
        ("a-3", "e-3"),
        ("a-4", "e-4"),
        ("a-1", "e-5"),
    ];

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Account {
        account_id: String,
    }
    impl TypedPayload for Account {
        const EVENT_TYPE: &'static str = "durable_contract.then_live.account";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Entry {
        account_id: String,
        note: String,
    }
    impl TypedPayload for Entry {
        const EVENT_TYPE: &'static str = "durable_contract.then_live.entry";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Posted {
        account_id: String,
        note: String,
    }
    impl TypedPayload for Posted {
        const EVENT_TYPE: &'static str = "durable_contract.then_live.posted";
    }

    #[derive(Clone, Debug)]
    struct AccountYaml;
    impl YamlDecoder for AccountYaml {
        type Output = Account;
        fn decode(&self, record: YamlRecord<'_>) -> Result<Account, YamlDecodeError> {
            record.deserialize()
        }
    }

    #[derive(Clone, Debug)]
    struct EntryYaml;
    impl YamlDecoder for EntryYaml {
        type Output = Entry;
        fn decode(&self, record: YamlRecord<'_>) -> Result<Entry, YamlDecodeError> {
            record.deserialize()
        }
    }

    fn accounts_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("accounts.yaml")
    }

    fn entries_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("entries.yaml")
    }

    fn slow_entries_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("slow_entries.yaml")
    }

    const QUEUED: [(&str, &str); 4] = [
        ("a-2", "q-1"),
        ("a-4", "q-2"),
        ("a-1", "q-3"),
        ("a-3", "q-4"),
    ];
    const LIVE: [(&str, &str); 2] = [("a-3", "l-1"), ("a-1", "l-2")];

    fn live_entries_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("live_entries.jsonl")
    }

    fn write_live_entries(scenario: &Scenario, entries: &[(&str, &str)]) {
        let staged = scenario.inputs.join("live_entries.staged");
        for (account, note) in entries {
            let entry = Entry {
                account_id: (*account).into(),
                note: (*note).into(),
            };
            append_line(&staged, &entry).expect("stage a live entry");
        }
        std::fs::rename(staged, live_entries_input(scenario)).expect("publish the live entries");
    }

    fn send_live_entries(path: PathBuf, sender: SourceSender<Entry>) {
        std::thread::spawn(move || {
            while !path.exists() {
                std::thread::sleep(Duration::from_millis(10));
            }
            for entry in read_lines::<Entry>(&path) {
                if sender.blocking_send(entry).is_err() {
                    return;
                }
            }
            Box::leak(Box::new(sender));
        });
    }

    fn write_entries<'a>(path: &Path, entries: impl IntoIterator<Item = (&'a str, &'a str)>) {
        let entries: String = entries
            .into_iter()
            .map(|(account, note)| format!("  - account_id: \"{account}\"\n    note: \"{note}\"\n"))
            .collect();
        std::fs::write(path, format!("entries:\n{entries}")).expect("write entries");
    }

    fn write_accounts(scenario: &Scenario, accounts: &[&str]) {
        let accounts: String = accounts
            .iter()
            .map(|account| format!("  - account_id: \"{account}\"\n"))
            .collect();
        std::fs::write(accounts_input(scenario), format!("accounts:\n{accounts}"))
            .expect("write accounts");
    }

    fn fresh(name: &str, graph: Graph) -> Scenario {
        let scenario = Scenario::for_graph(name, graph);
        write_accounts(&scenario, &ACCOUNTS);
        write_entries(&entries_input(&scenario), ENTRIES);
        scenario
    }

    const FAST_ENTRIES: usize = 60;
    const SLOW_ENTRIES: usize = 10;

    fn batch(prefix: &str, count: usize) -> Vec<(&'static str, String)> {
        (1..=count)
            .map(|n| (ACCOUNTS[n % ACCOUNTS.len()], format!("{prefix}-{n}")))
            .collect()
    }

    fn fresh_two_batch(name: &str) -> Scenario {
        let scenario = fresh(name, Graph::ThenLiveTwoBatch);
        for (input, entries) in [
            (entries_input(&scenario), batch("f", FAST_ENTRIES)),
            (slow_entries_input(&scenario), batch("s", SLOW_ENTRIES)),
        ] {
            write_entries(
                &input,
                entries
                    .iter()
                    .map(|(account, note)| (*account, note.as_str())),
            );
        }
        scenario
    }

    fn yaml<D: YamlDecoder>(decoder: D, path: PathBuf, pointer: &str) -> YamlSource<D> {
        YamlSource::builder(decoder)
            .path(path)
            .selection(YamlSelection::SequenceAt(pointer.into()))
            .batch_size(1)
            .build()
            .expect("the batch channel is configured")
    }

    const AUDITED: [&str; 2] = ["e-1", "e-2"];

    fn audit_ledger(scenario: &Scenario) -> PathBuf {
        scenario.root.join("audit-ledger.jsonl")
    }

    /// Records the key of each audit it performs.
    struct AuditLedger {
        path: PathBuf,
    }

    #[derive(Clone, Debug, Serialize)]
    struct AuditEntry {
        entry: Entry,
    }

    #[obzenflow::port]
    impl AuditLedger {
        #[effect(type = "durable_contract.then_live.audit", exactly_once)]
        fn audit(&self, request: &AuditEntry, key: &IdempotencyKey) -> Result<Entry, EffectError> {
            append_line(&self.path, &key.0)
                .map_err(|error| EffectError::Transport(error.to_string()))?;
            Ok(request.entry.clone())
        }
    }

    impl Keyed for AuditEntry {
        fn idempotency_key(&self) -> IdempotencyKey {
            IdempotencyKey(format!("audit:{}", self.entry.note))
        }
    }

    #[obzenflow::command]
    #[derive(Clone, Debug)]
    struct Vet {
        #[port]
        ledger: Port<AuditLedger>,
    }

    #[async_trait]
    impl EffectfulTransformHandler for Vet {
        type Input = Entry;
        type Output = Entry;

        async fn process(
            &self,
            entry: Entry,
            fx: &mut Effects<Self::Output, Self::AllowedEffects>,
        ) -> Result<StageCompletion<Self::Output>, HandlerError> {
            if AUDITED.contains(&entry.note.as_str()) {
                fx.call(AuditEntry { entry })
                    .await
                    .map_err(|error| HandlerError::Other(error.to_string()))?;
            } else {
                fx.emit(entry).await?;
            }
            Ok(fx.complete()?)
        }

        async fn drain(&mut self) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    #[derive(Clone)]
    struct AccountIngress;

    impl IngressDecoder for AccountIngress {
        type Output = Account;
    }

    #[derive(Clone)]
    struct EntryIngress;

    impl IngressDecoder for EntryIngress {
        type Output = Entry;
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let batch_accounts_input = yaml(AccountYaml, accounts_input(scenario), "/accounts");
        let batch_tx_input = yaml(EntryYaml, entries_input(scenario), "/entries");
        let (account_sender, live_accounts_input) = source_channel::<Account>(1);
        let (entry_sender, live_tx_input) = source_channel::<Entry>(1);
        Box::leak(Box::new(account_sender));
        send_live_entries(live_entries_input(scenario), entry_sender);
        let live_accounts_input = subscribe(AccountIngress).through(Port::to(live_accounts_input));
        let live_tx_input = subscribe(EntryIngress).through(Port::to(live_tx_input));
        let journals = scenario.journals();
        let graph = scenario.graph;
        let slow_tx_input = (graph == Graph::ThenLiveTwoBatch)
            .then(|| yaml(EntryYaml, slow_entries_input(scenario), "/entries"));
        let audit = AuditLedger {
            path: audit_ledger(scenario),
        };
        let vet = Vet {
            ledger: Port::to(audit),
        };
        FlowDefinition::materialize(move |_runtime_config| {
            let post_entry = joins::inner_then_live(
                |account: &Account| account.account_id.clone(),
                |entry: &Entry| entry.account_id.clone(),
                |_account: Account, entry: Entry| Posted {
                    account_id: entry.account_id,
                    note: entry.note,
                },
            );
            let ledger = DiscardSink::<Posted>::new();
            if graph == Graph::ThenLiveBatchStream {
                return Ok(flow! {
                    name: "durable_execution_contract_then_live",
                    journals: disk_journals(journals),

                    stages: {
                        batch_accounts = source!(Account with rate_limit(2.0) => batch_accounts_input);
                        batch_tx = source!(Entry with rate_limit(2.0) => batch_tx_input);
                        live_accounts = source!(Account => live_accounts_input);
                        accounts = merge!(Account => merges::then_live);
                        posted = join!(catalog accounts: Account, Entry -> Posted => post_entry);
                        ledger = sink!(Posted => ledger);
                    },

                    topology: {
                        batch_accounts |> accounts;
                        live_accounts |> accounts;
                        (accounts, batch_tx) |> posted;
                        posted |> ledger;
                    }
                });
            }
            if let Some(slow_tx_input) = slow_tx_input {
                return Ok(flow! {
                    name: "durable_execution_contract_then_live",
                    journals: disk_journals(journals),

                    stages: {
                        batch_accounts = source!(Account => batch_accounts_input);
                        batch_tx = source!(Entry => batch_tx_input);
                        batch_tx_slow = source!(Entry with rate_limit(2.0) => slow_tx_input);
                        live_accounts = source!(Account => live_accounts_input);
                        live_tx = source!(Entry => live_tx_input);
                        accounts = merge!(Account => merges::then_live);
                        transactions = merge!(Entry => merges::then_live);
                        posted = join!(catalog accounts: Account, Entry -> Posted => post_entry);
                        ledger = sink!(Posted => ledger);
                    },

                    topology: {
                        batch_accounts |> accounts;
                        live_accounts |> accounts;
                        batch_tx |> transactions;
                        batch_tx_slow |> transactions;
                        live_tx |> transactions;
                        (accounts, transactions) |> posted;
                        posted |> ledger;
                    }
                });
            }
            if graph == Graph::ThenLiveEffect {
                return Ok(flow! {
                    name: "durable_execution_contract_then_live",
                    journals: disk_journals(journals),

                    stages: {
                        batch_accounts = source!(Account with rate_limit(2.0) => batch_accounts_input);
                        batch_tx = source!(Entry with rate_limit(2.0) => batch_tx_input);
                        vet = effectful_transform!(Entry -> Entry => vet);
                        live_accounts = source!(Account => live_accounts_input);
                        live_tx = source!(Entry => live_tx_input);
                        accounts = merge!(Account => merges::then_live);
                        transactions = merge!(Entry => merges::then_live);
                        posted = join!(catalog accounts: Account, Entry -> Posted => post_entry);
                        ledger = sink!(Posted => ledger);
                    },

                    topology: {
                        batch_accounts |> accounts;
                        live_accounts |> accounts;
                        batch_tx |> vet;
                        vet |> transactions;
                        live_tx |> transactions;
                        (accounts, transactions) |> posted;
                        posted |> ledger;
                    }
                });
            }
            Ok(flow! {
                name: "durable_execution_contract_then_live",
                journals: disk_journals(journals),

                stages: {
                    batch_accounts = source!(Account with rate_limit(2.0) => batch_accounts_input);
                    batch_tx = source!(Entry with rate_limit(2.0) => batch_tx_input);
                    live_accounts = source!(Account => live_accounts_input);
                    live_tx = source!(Entry => live_tx_input);
                    accounts = merge!(Account => merges::then_live);
                    transactions = merge!(Entry => merges::then_live);
                    posted = join!(catalog accounts: Account, Entry -> Posted => post_entry);
                    ledger = sink!(Posted => ledger);
                },

                topology: {
                    batch_accounts |> accounts;
                    live_accounts |> accounts;
                    batch_tx |> transactions;
                    live_tx |> transactions;
                    (accounts, transactions) |> posted;
                    posted |> ledger;
                }
            })
        })
    }

    fn postings(archive: &Archive) -> Vec<String> {
        archive
            .facts::<Posted>("posted")
            .map(|(_, posted)| posted.note)
            .collect()
    }

    fn phases(archive: &Archive) -> Vec<JoinPhaseFact> {
        archive
            .rows("posted", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::JoinPhase(fact)) => Some(fact.clone()),
                _ => None,
            })
            .collect()
    }

    #[derive(Clone, Copy, Debug)]
    enum Cut {
        Hydrating,
        Enriching,
        Live,
        PastAudits,
    }

    impl Cut {
        fn holds(self, archive: &Archive) -> bool {
            let phases = phases(archive);
            match self {
                Self::PastAudits => {
                    phases.len() == 1
                        && archive.facts::<Entry>("vet").count() > AUDITED.len()
                        && archive.eof("batch_tx").is_none()
                }
                Self::Hydrating => {
                    archive.facts::<Account>("accounts").count() >= 1
                        && phases.is_empty()
                        && archive.eof("batch_accounts").is_none()
                }
                Self::Enriching => {
                    phases.len() == 1
                        && !postings(archive).is_empty()
                        && archive.eof("batch_tx").is_none()
                }
                Self::Live => phases.len() == 2,
            }
        }
    }

    async fn row(name: &str, graph: Graph, cut: Cut, generations: (u64, u64)) {
        let (scenario, killed) =
            kill_at_cut(name, || fresh(name, graph), |archive| cut.holds(archive)).await;

        let child = Child::spawn(&scenario, resume(&killed), None);
        let resumed = child.run().await;
        until(&resumed, name, |archive| {
            postings(archive).len() == ENTRIES.len() && phases(archive).len() == 2
        })
        .await;
        child.signal(Signal::Term);
        assert!(
            child.exit().await.success(),
            "{name}: the resumed run stops"
        );

        let archive = Archive::read(&resumed).await;
        let notes: Vec<String> = ENTRIES.iter().map(|(_, note)| (*note).into()).collect();
        assert_eq!(
            postings(&archive),
            notes,
            "{name}: each batch entry posts once"
        );
        assert_eq!(
            archive
                .facts::<Entry>("transactions")
                .map(|(_, entry)| entry.note)
                .collect::<Vec<_>>(),
            notes,
            "{name}: the merged entries"
        );
        assert_eq!(
            archive
                .facts::<Account>("accounts")
                .map(|(_, account)| account.account_id)
                .collect::<Vec<_>>(),
            ACCOUNTS,
            "{name}: the merged accounts"
        );
        assert_eq!(
            phases(&archive),
            [
                JoinPhaseFact::EnrichingEntered {
                    generation: generations.0,
                    ended_by: vec![StageKey::from("batch_accounts")],
                },
                JoinPhaseFact::LiveEntered {
                    generation: generations.1,
                    ended_by: vec![StageKey::from(if graph == Graph::ThenLiveEffect {
                        "vet"
                    } else {
                        "batch_tx"
                    })],
                },
            ],
            "{name}: one fact per transition, in the generation that made it"
        );
        if graph == Graph::ThenLiveEffect {
            assert_eq!(
                read_lines::<String>(&audit_ledger(&scenario)),
                AUDITED.map(|note| format!("audit:{note}")),
                "{name}: each audit runs once, sending its key"
            );
            assert_lineage_at_crossing(&archive, "vet", name);
        }

        remove_input(&accounts_input(&scenario));
        remove_input(&entries_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let verdict = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
            .args(["verify", "--baseline"])
            .arg(&resumed)
            .arg("--candidate")
            .arg(&replayed)
            .output()
            .expect("obzenflow verify runs");
        assert_eq!(
            verdict.status.code(),
            Some(0),
            "{name}: {}",
            String::from_utf8_lossy(&verdict.stdout)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_while_hydrating_resumes_into_the_batch() {
        row(
            "then_live_hydrating",
            Graph::ThenLive,
            Cut::Hydrating,
            (1, 1),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_while_enriching_resumes_the_batch_once() {
        row(
            "then_live_enriching",
            Graph::ThenLive,
            Cut::Enriching,
            (0, 1),
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_once_live_reconstructs_both_phases() {
        row("then_live_live", Graph::ThenLive, Cut::Live, (0, 0)).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_effect_stage_past_its_last_call_resumes_without_a_phase_refusal() {
        row(
            "then_live_effect",
            Graph::ThenLiveEffect,
            Cut::PastAudits,
            (0, 1),
        )
        .await;
    }

    fn passed_on(archive: &Archive, through: &str, producer: &str) -> Option<usize> {
        let eof = archive
            .rows(producer, RunJournalKind::Data)
            .find(|row| row.is_eof())
            .map(|row| *row.id())?;
        archive
            .rows(through, RunJournalKind::Data)
            .position(|row| *row.id() == eof)
    }

    fn completed(archive: &Archive, stage: &str) -> bool {
        archive.rows(stage, RunJournalKind::Data).any(|row| {
            matches!(
                row.payload,
                ChainPayload::Execution(ExecutionPayload::StageLifecycle(
                    StageLifecycleFact::Completed { .. }
                ))
            )
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_join_whose_stream_is_all_batch_resumes_to_a_drained_join() {
        let name = "then_live_batch_stream";
        let (scenario, killed) = kill_at_cut(
            name,
            || fresh(name, Graph::ThenLiveBatchStream),
            |archive| Cut::Enriching.holds(archive),
        )
        .await;

        let child = Child::spawn(&scenario, resume(&killed), None);
        let resumed = child.run().await;
        until(&resumed, name, |archive| completed(archive, "posted")).await;
        child.signal(Signal::Term);
        assert!(
            child.exit().await.success(),
            "{name}: the resumed run stops"
        );

        let archive = Archive::read(&resumed).await;
        let notes: Vec<String> = ENTRIES.iter().map(|(_, note)| (*note).into()).collect();
        assert_eq!(
            postings(&archive),
            notes,
            "{name}: each batch entry posts once"
        );
        assert_eq!(
            phases(&archive),
            [JoinPhaseFact::EnrichingEntered {
                generation: 0,
                ended_by: vec![StageKey::from("batch_accounts")],
            }],
            "{name}: the join has no live phase"
        );

        remove_input(&accounts_input(&scenario));
        remove_input(&entries_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_batch_producer_that_finished_before_the_kill_completes_the_merge_crossing() {
        let name = "then_live_two_batch";
        let scenario = fresh_two_batch(name);
        let cut = |archive: &Archive| {
            phases(archive).len() == 1
                && archive.eof("batch_tx").is_some()
                && archive.eof("batch_tx_slow").is_none()
                && passed_on(archive, "transactions", "batch_tx").is_none()
        };
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        until(&killed, name, cut).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        assert!(
            cut(&Archive::read(&killed).await),
            "{name}: the kill landed before the merge passed the fast producer's EOF on"
        );

        let child = Child::spawn(&scenario, resume(&killed), None);
        let resumed = child.run().await;
        until(&resumed, name, |archive| {
            postings(archive).len() == FAST_ENTRIES + SLOW_ENTRIES && phases(archive).len() == 2
        })
        .await;
        child.signal(Signal::Term);
        assert!(
            child.exit().await.success(),
            "{name}: the resumed run stops"
        );

        let archive = Archive::read(&resumed).await;
        let mut posted = postings(&archive);
        posted.sort();
        let mut notes: Vec<String> = batch("f", FAST_ENTRIES)
            .into_iter()
            .chain(batch("s", SLOW_ENTRIES))
            .map(|(_, note)| note)
            .collect();
        notes.sort();
        assert_eq!(posted, notes, "{name}: each batch entry posts once");
        assert_eq!(
            phases(&archive),
            [
                JoinPhaseFact::EnrichingEntered {
                    generation: 0,
                    ended_by: vec![StageKey::from("batch_accounts")],
                },
                JoinPhaseFact::LiveEntered {
                    generation: 1,
                    ended_by: vec![StageKey::from("batch_tx"), StageKey::from("batch_tx_slow")],
                },
            ],
            "{name}: both phase facts, in the generations that made them"
        );
        let merged: Vec<&JournalRecord<ChainPayload>> =
            archive.rows("transactions", RunJournalKind::Data).collect();
        let at = passed_on(&archive, "transactions", "batch_tx")
            .expect("the merge passes the fast producer's EOF on");
        let before = at.checked_sub(1).map(|index| &merged[index].payload);
        assert!(
            matches!(
                before,
                Some(ChainPayload::FlowControl(FlowControlPayload::CatchUpComplete {
                    generation,
                    ..
                })) if generation.0 == 1
            ),
            "{name}: the merge's marker sits right before the EOF that completed its crossing, \
             found {before:?}"
        );

        remove_input(&accounts_input(&scenario));
        remove_input(&entries_input(&scenario));
        remove_input(&slow_entries_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    fn notes(entries: &[(&str, &str)]) -> Vec<String> {
        entries.iter().map(|(_, note)| (*note).into()).collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn live_rows_across_resume_post_once() {
        let name = "then_live_live_rows";
        let scenario = fresh(name, Graph::ThenLive);
        write_live_entries(&scenario, &QUEUED);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        let held = |archive: &Archive| {
            archive.facts::<Entry>("live_tx").count() == QUEUED.len()
                && Cut::Enriching.holds(archive)
        };
        until(&killed, name, held).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        assert!(
            held(&Archive::read(&killed).await),
            "{name}: the kill landed while the merge held the queued rows"
        );
        remove_input(&live_entries_input(&scenario));

        let queued = notes(&[&ENTRIES[..], &QUEUED[..]].concat());
        let expected = notes(&[&ENTRIES[..], &QUEUED[..], &LIVE[..]].concat());
        let child = Child::spawn(&scenario, resume(&killed), None);
        let resumed = child.run().await;
        until(&resumed, name, |archive| {
            postings(archive).len() >= queued.len()
        })
        .await;
        write_live_entries(&scenario, &LIVE);
        until(&resumed, name, |archive| {
            postings(archive).len() >= expected.len()
        })
        .await;
        child.signal(Signal::Term);
        assert!(
            child.exit().await.success(),
            "{name}: the resumed run stops"
        );
        assert_eq!(
            postings(&Archive::read(&resumed).await),
            expected,
            "{name}: each live row posts once, after every batch row"
        );

        remove_input(&live_entries_input(&scenario));
        remove_input(&accounts_input(&scenario));
        remove_input(&entries_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn hold_past_ceiling_never_stalls() {
        let name = "then_live_hold";
        let scenario = fresh(name, Graph::ThenLive);
        write_accounts(&scenario, &[&ACCOUNTS[..], &["a-5", "a-6"]].concat());
        write_live_entries(&scenario, &QUEUED);
        let expected = notes(&[&ENTRIES[..], &QUEUED[..]].concat());
        let child = Child::spawn(&scenario, config_args(&short_stall_config(&scenario)), None);
        let run = child.run().await;
        until(&run, name, |archive| {
            postings(archive).len() >= expected.len()
        })
        .await;
        child.signal(Signal::Term);
        assert!(child.exit().await.success(), "{name}: the run stops");
        let archive = Archive::read(&run).await;
        assert_eq!(
            postings(&archive),
            expected,
            "{name}: each row posts once, batch first"
        );
        assert_no_stall_or_poison(&archive, name);
    }
}

mod concat {
    use super::*;
    use obzenflow::flow::merge;
    use obzenflow::middleware::rate_limit;
    use obzenflow::stages::merges;

    const EARLY: [&str; 4] = ["e-1", "e-2", "e-3", "e-4"];
    const LATE: [&str; 8] = ["l-1", "l-2", "l-3", "l-4", "l-5", "l-6", "l-7", "l-8"];

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Note {
        note: String,
    }
    impl TypedPayload for Note {
        const EVENT_TYPE: &'static str = "durable_contract.concat.note";
    }

    #[derive(Clone, Debug)]
    struct NoteYaml;
    impl YamlDecoder for NoteYaml {
        type Output = Note;
        fn decode(&self, record: YamlRecord<'_>) -> Result<Note, YamlDecodeError> {
            record.deserialize()
        }
    }

    fn input(scenario: &Scenario, producer: &str) -> PathBuf {
        scenario.inputs.join(format!("{producer}.yaml"))
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::Concat);
        for (producer, notes) in [("early", &EARLY[..]), ("late", &LATE[..])] {
            let rows: String = notes
                .iter()
                .map(|note| format!("  - note: \"{note}\"\n"))
                .collect();
            std::fs::write(input(&scenario, producer), format!("notes:\n{rows}"))
                .expect("write notes");
        }
        scenario
    }

    fn yaml(path: PathBuf) -> YamlSource<NoteYaml> {
        YamlSource::builder(NoteYaml)
            .path(path)
            .selection(YamlSelection::SequenceAt("/notes".into()))
            .batch_size(1)
            .build()
            .expect("the notes channel is configured")
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let early_input = yaml(input(scenario, "early"));
        let late_input = yaml(input(scenario, "late"));
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let collected = DiscardSink::<Note>::new();
            Ok(flow! {
                name: "durable_execution_contract_concat",
                journals: disk_journals(journals),

                stages: {
                    early = source!(Note with rate_limit(2.0) => early_input);
                    late = source!(Note with rate_limit(2.0) => late_input);
                    merged = merge!(first early: Note => merges::concat);
                    collected = sink!(Note => collected);
                },

                topology: {
                    early |> merged;
                    late |> merged;
                    merged |> collected;
                }
            })
        })
    }

    fn merged(archive: &Archive) -> Vec<String> {
        archive
            .facts::<Note>("merged")
            .map(|(_, note)| note.note)
            .collect()
    }

    #[derive(Clone, Copy, Debug)]
    enum Cut {
        FirstPhase,
        LastPhase,
    }

    impl Cut {
        fn holds(self, archive: &Archive) -> bool {
            let merged = merged(archive);
            match self {
                Self::FirstPhase => !merged.is_empty() && archive.eof("early").is_none(),
                Self::LastPhase => {
                    merged.iter().any(|note| note.starts_with("l-"))
                        && archive.eof("late").is_none()
                }
            }
        }
    }

    async fn row(name: &str, cut: Cut) {
        let (scenario, killed) =
            kill_at_cut(name, || fresh(name), |archive| cut.holds(archive)).await;

        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        let expected: Vec<String> = EARLY
            .iter()
            .chain(&LATE)
            .map(|note| (*note).into())
            .collect();
        assert_eq!(
            merged(&archive),
            expected,
            "{name}: every note passes the merge once, early before late"
        );
        let boundary = archive
            .rows("merged", RunJournalKind::Data)
            .position(|row| {
                matches!(&row.payload, ChainPayload::FlowControl(control)
                    if control.eof_kind() == Some(EofKind::Natural))
            })
            .expect("the merge passes on the first producer's natural EOF");
        let before: Vec<String> = archive
            .rows("merged", RunJournalKind::Data)
            .take(boundary)
            .filter(|row| row.event_type() == Note::event_type_name())
            .map(|row| {
                row.payload()["note"]
                    .as_str()
                    .unwrap_or_default()
                    .to_string()
            })
            .collect();
        assert_eq!(
            before, EARLY,
            "{name}: only early notes precede the boundary"
        );

        remove_input(&input(&scenario, "early"));
        remove_input(&input(&scenario, "late"));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_in_the_first_phase_resumes_both_phases_once() {
        row("concat_first_phase", Cut::FirstPhase).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_in_the_last_phase_resumes_it_once() {
        row("concat_last_phase", Cut::LastPhase).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replayed_merge_input_counts_no_duration() {
        let scenario = fresh("concat_replay_durations");
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        remove_input(&input(&scenario, "early"));
        remove_input(&input(&scenario, "late"));
        let replayed = Child::spawn(&scenario, replay(&run), None)
            .completed()
            .await;
        let live = Archive::read(&run).await;
        assert_eq!(
            live.own_durations("merged"),
            (EARLY.len() + LATE.len()) as u64,
            "the live merge records one duration for each forwarded note"
        );
        let replay = Archive::read(&replayed).await;
        assert_eq!(replay.own_durations("merged"), 0);
    }
}

mod as_of {
    use super::*;
    use obzenflow::flow::join;
    use obzenflow::middleware::rate_limit;
    use obzenflow::stages::joins::{self, AsOf};
    use obzenflow::stages::sources::{CsvDecoder, CsvSource};

    const RATES: &str = "currency,effective_minute,usd_per_unit\n\
                         EUR,0,0.9904\n\
                         GBP,0,1.1510\n\
                         EUR,60,0.9934\n\
                         GBP,60,1.1545\n\
                         EUR,120,0.9910\n";
    const CORRECTED: &str = "currency,effective_minute,usd_per_unit\n\
                             EUR,0,0.9904\n\
                             GBP,0,1.1510\n\
                             EUR,60,0.9999\n\
                             GBP,60,1.1545\n\
                             EUR,120,0.9910\n";
    const PAYMENTS: &str = "payment,currency,booked_minute\n\
                            p-1,EUR,10\n\
                            p-2,GBP,30\n\
                            p-3,EUR,60\n\
                            p-4,USD,70\n\
                            p-5,EUR,90\n\
                            p-6,GBP,100\n\
                            p-7,EUR,130\n";
    const LOADED: [(&str, Option<f64>); 7] = [
        ("p-1", Some(0.9904)),
        ("p-2", Some(1.1510)),
        ("p-3", Some(0.9934)),
        ("p-4", None),
        ("p-5", Some(0.9934)),
        ("p-6", Some(1.1545)),
        ("p-7", Some(0.9910)),
    ];
    const FIRST_PRICED_FROM_THE_CORRECTED_RATE: usize = 2;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Rate {
        currency: String,
        effective_minute: u32,
        usd_per_unit: f64,
    }
    impl TypedPayload for Rate {
        const EVENT_TYPE: &'static str = "durable_contract.as_of.rate";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Payment {
        payment: String,
        currency: String,
        booked_minute: u32,
    }
    impl TypedPayload for Payment {
        const EVENT_TYPE: &'static str = "durable_contract.as_of.payment";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Priced {
        payment: String,
        usd_per_unit: Option<f64>,
    }
    impl TypedPayload for Priced {
        const EVENT_TYPE: &'static str = "durable_contract.as_of.priced";
    }

    #[derive(Clone, Debug)]
    struct RateCsv;
    impl CsvDecoder for RateCsv {
        type Output = Rate;
    }

    #[derive(Clone, Debug)]
    struct PaymentCsv;
    impl CsvDecoder for PaymentCsv {
        type Output = Payment;
    }

    fn rates_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("rates.csv")
    }

    fn payments_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("payments.csv")
    }

    fn fresh(name: &str, graph: Graph) -> Scenario {
        let scenario = Scenario::for_graph(name, graph);
        std::fs::write(rates_input(&scenario), RATES).expect("write rates");
        std::fs::write(payments_input(&scenario), PAYMENTS).expect("write payments");
        scenario
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let (rates_pace, payments_pace) = match scenario.graph {
            Graph::AsOfPricing => (1000.0, 2.0),
            _ => (2.0, 1000.0),
        };
        let rates_feed = CsvSource::builder(RateCsv)
            .path(rates_input(scenario))
            .chunk_size(1)
            .build()
            .expect("the rates channel is configured");
        let payments_feed = CsvSource::builder(PaymentCsv)
            .path(payments_input(scenario))
            .chunk_size(1)
            .build()
            .expect("the payments channel is configured");
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let price = joins::left_as_of(
                |rate: &Rate| rate.currency.clone(),
                |rate: &Rate| rate.effective_minute,
                |payment: &Payment| payment.currency.clone(),
                |payment: &Payment| payment.booked_minute,
                |rate: AsOf<Rate>, payment: Payment| Priced {
                    payment: payment.payment,
                    usd_per_unit: match rate {
                        AsOf::Found(rate) => Some(rate.usd_per_unit),
                        AsOf::BeforeFirstVersion | AsOf::NoVersions => None,
                    },
                },
            );
            let priced = DiscardSink::<Priced>::new();
            Ok(flow! {
                name: "durable_execution_contract_as_of",
                journals: disk_journals(journals),

                stages: {
                    fx_rates = source!(Rate with rate_limit(rates_pace) => rates_feed);
                    payments = source!(Payment with rate_limit(payments_pace) => payments_feed);
                    price = join!(catalog fx_rates: Rate, Payment -> Priced => price);
                    priced = sink!(Priced => priced);
                },

                topology: {
                    (fx_rates, payments) |> price;
                    price |> priced;
                }
            })
        })
    }

    fn outcomes(archive: &Archive) -> Vec<(String, Option<f64>)> {
        archive
            .facts::<Priced>("price")
            .map(|(_, priced)| (priced.payment, priced.usd_per_unit))
            .collect()
    }

    #[derive(Clone, Copy, Debug)]
    enum Cut {
        RatesReading,
        Pricing,
    }

    impl Cut {
        fn graph(self) -> Graph {
            match self {
                Self::RatesReading => Graph::AsOfLoading,
                Self::Pricing => Graph::AsOfPricing,
            }
        }

        fn holds(self, archive: &Archive) -> bool {
            match self {
                Self::RatesReading => {
                    archive.facts::<Rate>("fx_rates").count() >= 1
                        && archive.eof("fx_rates").is_none()
                }
                Self::Pricing => {
                    let priced = outcomes(archive).len();
                    archive.eof("fx_rates") == Some(EofKind::Natural)
                        && (1..=FIRST_PRICED_FROM_THE_CORRECTED_RATE).contains(&priced)
                        && archive.eof("payments").is_none()
                }
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum Between {
        Nothing,
        CorrectOneRate,
    }

    async fn row(name: &str, cut: Cut, between: Between) {
        let (scenario, killed) = kill_at_cut(
            name,
            || fresh(name, cut.graph()),
            |archive| cut.holds(archive),
        )
        .await;
        if let Between::CorrectOneRate = between {
            std::fs::write(rates_input(&scenario), CORRECTED).expect("correct one rate");
        }

        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        let expected: Vec<(String, Option<f64>)> = LOADED
            .iter()
            .map(|(payment, rate)| ((*payment).to_owned(), *rate))
            .collect();
        assert_eq!(
            outcomes(&Archive::read(&resumed).await),
            expected,
            "{name}: each payment is priced once, at the rate the killed run loaded"
        );

        remove_input(&rates_input(&scenario));
        remove_input(&payments_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_rate_corrected_after_loading_leaves_the_resume_on_the_loaded_rates() {
        row(
            "as_of_corrected_after_loading",
            Cut::Pricing,
            Between::CorrectOneRate,
        )
        .await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_while_the_rates_load_resumes_without_a_second_version() {
        row("as_of_rates_reading", Cut::RatesReading, Between::Nothing).await;
    }
}

mod payment_demo {
    use super::*;
    use gateway_demo::domain::{PaymentAuthorizationUnavailable, TrafficPhase};
    use gateway_demo::fixtures;
    use gateway_demo::gateway::{AuthorizeRequest, PaymentGatewayPort, SimulatedProcessor};
    use obzenflow::application::{Banner, Presentation};
    use obzenflow::effects::EffectCursor;
    use obzenflow_core::event::payloads::execution_payload::RecoveryFact;
    use obzenflow_core::event::provenance::RetryAccounting;
    use obzenflow_core::metrics::ControlSurface;
    use std::collections::HashSet;

    const BANNER: &str = "Durable execution contract: payment demo";
    const FIRST_RECOVERY_PAUSE: Duration = Duration::from_millis(5_250);
    const GATEWAY_CALLS_PER_SECOND: f64 = 20.0;
    const METERED_GATEWAY_CALLS_PER_SECOND: f64 = 1.0;
    const ORDERS_PER_SECOND: f64 = 20.0;
    const UNAVAILABLE: &str = "unavailable";
    const WARMUP_ORDERS: usize = 8;
    const RECOVERY_ROUTES: [(&str, &str); 5] = [
        ("web-10490", AUTHORIZED),
        ("store-4481", DECLINED),
        ("web-10492", DECLINED),
        ("store-4482", AUTHORIZED),
        ("web-10493", AUTHORIZED),
    ];

    pub(super) fn presentation() -> Presentation {
        Presentation::new(Banner::new(BANNER))
    }

    struct HeldProcessor {
        processor: SimulatedProcessor,
        release: PathBuf,
    }

    #[async_trait]
    impl PaymentGatewayPort for HeldProcessor {
        async fn authorize(
            &self,
            request: &AuthorizeRequest,
            key: &IdempotencyKey,
            ctx: &EffectContext,
        ) -> Result<outcome![PaymentAuthorized | PaymentDeclined], EffectError> {
            let answer = self.processor.authorize(request, key, ctx).await;
            hold_until(&self.release).await;
            answer
        }
    }

    pub(super) fn build_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let calls = gateway_calls(scenario);
        let processor: Port<dyn PaymentGatewayPort> = match hold {
            Some(Hold::Processor) => Port::to(HeldProcessor {
                processor: SimulatedProcessor::open(&calls)
                    .expect("the processor's call log opens"),
                release: scenario.release(),
            }),
            _ => gateway_demo::gateway::simulated_processor(&calls),
        };
        let (web_orders, store_orders, first_recovery_pause, calls_per_second) =
            match scenario.graph {
                Graph::MeteredPaymentDemo => (
                    without_outage(fixtures::scripted_web_orders(WARMUP_ORDERS)),
                    without_outage(fixtures::scripted_store_orders(WARMUP_ORDERS)),
                    None,
                    METERED_GATEWAY_CALLS_PER_SECOND,
                ),
                _ => (
                    fixtures::scripted_web_orders(WARMUP_ORDERS),
                    fixtures::scripted_store_orders(WARMUP_ORDERS),
                    Some(FIRST_RECOVERY_PAUSE),
                    GATEWAY_CALLS_PER_SECOND,
                ),
            };
        gateway_demo::flow::assemble_flow(
            web_orders,
            store_orders,
            ORDERS_PER_SECOND,
            first_recovery_pause,
            calls_per_second,
            scenario.journals(),
            processor,
        )
    }

    fn without_outage(orders: Vec<CustomerOrderPlaced>) -> Vec<CustomerOrderPlaced> {
        orders
            .into_iter()
            .filter(|order| order.phase != TrafficPhase::Outage)
            .collect()
    }

    fn gateway_calls(scenario: &Scenario) -> PathBuf {
        scenario.root.join("gateway-calls.jsonl")
    }

    fn routes(archive: &Archive) -> BTreeMap<String, (TrafficPhase, &'static str)> {
        let stage = "authorize_payment";
        archive
            .facts::<PaymentAuthorized>(stage)
            .map(|(_, fact)| (fact.order_id, (fact.phase, AUTHORIZED)))
            .chain(
                archive
                    .facts::<PaymentDeclined>(stage)
                    .map(|(_, fact)| (fact.order_id, (fact.phase, DECLINED))),
            )
            .chain(
                archive
                    .facts::<PaymentAuthorizationUnavailable>(stage)
                    .map(|(_, fact)| (fact.order_id, (fact.phase, UNAVAILABLE))),
            )
            .collect()
    }

    fn manual_reviews(archive: &Archive) -> BTreeSet<String> {
        delivered_keys(
            archive,
            "authorize_payment",
            "manual_review",
            |fact: PaymentAuthorizationUnavailable| fact.order_id,
        )
        .into_iter()
        .collect()
    }

    fn breaker_or_policy_row(row: &JournalRecord<ChainPayload>) -> bool {
        let event_type = row.event_type();
        [
            "runtime.circuit_breaker.",
            "runtime.retry.",
            "runtime.rate_limiter.",
            "runtime.resilience.",
        ]
        .iter()
        .any(|prefix| event_type.as_str().starts_with(prefix))
    }

    fn settled_cursors(archive: &Archive) -> HashSet<EffectCursor> {
        archive
            .rows("authorize_payment", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) => {
                    Some(record.cursor.clone())
                }
                _ => None,
            })
            .collect()
    }

    fn waiting_cursors(archive: &Archive) -> HashSet<EffectCursor> {
        let settled = settled_cursors(archive);
        scheduled_cursors(archive, false)
            .into_iter()
            .filter(|cursor| !settled.contains(cursor))
            .collect()
    }

    fn scheduled_cursors(archive: &Archive, replayed: bool) -> HashSet<EffectCursor> {
        archive
            .rows("authorize_payment", RunJournalKind::Data)
            .filter(|row| row.authored().replay_context.is_some() == replayed)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::Recovery(
                    RecoveryFact::RetryScheduled { cursor, .. },
                )) => Some(cursor.clone()),
                _ => None,
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn payment_loop_killed_during_wait_resumes() {
        let name = "payment_wait";
        let scenario = Scenario::for_graph(name, Graph::PaymentDemo);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        until(&killed, name, |archive: &Archive| {
            !waiting_cursors(archive).is_empty()
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let at_kill = Archive::read(&killed).await;
        let waiting = waiting_cursors(&at_kill);
        assert_eq!(
            waiting.len(),
            1,
            "{name}: the killed archive keeps the waiting call's committed wait: {waiting:?}"
        );
        let (inspected_replay, inspected_resume) = inspected_verdicts(&killed);
        let refused = Child::spawn(&scenario, replay(&killed), None);
        let log = refused.log.clone();
        assert_eq!(
            refused.exit().await.code(),
            Some(2),
            "{name}: the plain replay refuses"
        );
        let log = read_log(&log);
        assert!(
            inspected_replay.starts_with("ObzenFlow cannot replay ")
                && log.contains(&inspected_replay),
            "{name}: inspect's replay verdict {inspected_replay:?} is the refusal: {log}"
        );
        assert_eq!(
            inspected_resume,
            format!("admitted: --resume-from {}", killed.display()),
            "{name}: inspect admits the resume that completes below"
        );

        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        let resumed_archive = Archive::read(&resumed).await;
        assert!(
            waiting.is_subset(&settled_cursors(&resumed_archive)),
            "{name}: the waiting call settles after the resume"
        );
        assert_eq!(
            retry_carried(&resumed_archive),
            retry_recorded(&resumed_archive),
            "{name}: the payment.authorize entry counts the recovery facts of the archive"
        );
        assert!(
            resumed_archive
                .rows("authorize_payment", RunJournalKind::Data)
                .filter(|row| matches!(
                    row.payload,
                    ChainPayload::Execution(ExecutionPayload::Recovery(_))
                ))
                .all(|row| {
                    row.envelope.provenance.event.recovery_unit.as_ref() == Some(&authorize_unit())
                }),
            "{name}: each recovery record of the resumed run carries its unit"
        );
        let check = verify_call_logs(
            &[killed.clone(), resumed.clone()],
            &[gateway_calls(&scenario)],
        )
        .expect("the lineage check runs");
        let CallLogCheck::Judged { logs, .. } = &check else {
            panic!("{name}: the killed and resumed runs name one lineage: {check:?}");
        };
        assert_eq!(logs[0].verdict, CallLogVerdict::Passed, "{name}: {logs:?}");

        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        let replay = Archive::read(&replayed).await;
        assert!(
            scheduled_cursors(&replay, false).is_empty(),
            "{name}: the replay schedules no retry of its own"
        );
        assert!(
            waiting.is_subset(&scheduled_cursors(&replay, true)),
            "{name}: the replay reproduces the waited call's committed wait"
        );
    }

    fn authorize_unit() -> ControlSurface {
        ControlSurface::of_call(
            obzenflow_core::event::context::StageType::Transform,
            &"payment.authorize".into(),
        )
    }

    fn retry_carried(archive: &Archive) -> RetryAccounting {
        archive
            .rows("authorize_payment", RunJournalKind::Data)
            .filter_map(|row| {
                row.authored()
                    .runtime
                    .as_ref()?
                    .accounting
                    .control_by_unit
                    .iter()
                    .find(|entry| entry.surface == authorize_unit())
                    .map(|counts| counts.retry.clone())
            })
            .last()
            .unwrap_or_default()
    }

    fn retry_recorded(archive: &Archive) -> RetryAccounting {
        let mut counts = RetryAccounting::default();
        for row in archive.rows("authorize_payment", RunJournalKind::Data) {
            if let ChainPayload::Execution(ExecutionPayload::Recovery(fact)) = &row.payload {
                counts.record(fact);
            }
        }
        counts
    }

    pub(super) fn metrics_config(scenario: &Scenario) -> PathBuf {
        let path = scenario.root.join("metrics.toml");
        std::fs::write(
            &path,
            "[metrics]\nenabled = true\n\n[runtime.observability]\nexport_interval_ms = 200\n",
        )
        .expect("write the configuration");
        path
    }

    #[cfg(feature = "prometheus")]
    pub(super) mod scraped {
        use super::*;
        use obzenflow_core::event::payloads::execution_payload::{
            CircuitBreakerFact, RateLimiterFact, RateLimiterMode,
        };

        fn scraped(name: &str) -> Scenario {
            served(name, Graph::MeteredPaymentDemo)
        }

        pub(crate) fn served(name: &str, graph: Graph) -> Scenario {
            let mut scenario = Scenario::for_graph(name, graph);
            scenario.http = Some(
                std::net::TcpListener::bind("127.0.0.1:0")
                    .and_then(|listener| listener.local_addr())
                    .expect("an ephemeral port")
                    .port(),
            );
            scenario
        }

        pub(crate) fn parked(mut args: Vec<String>) -> Vec<String> {
            args.extend(["--server-on-terminal".into(), "park".into()]);
            args
        }

        pub(crate) fn series(scrape: &str, family: &str, labels: &[&str]) -> Option<f64> {
            let prefix = format!("{family}{{");
            scrape
                .lines()
                .filter(|line| line.starts_with(&prefix))
                .find(|line| labels.iter().all(|label| line.contains(label)))
                .and_then(|line| line.rsplit(' ').next())
                .and_then(|value| value.parse().ok())
        }

        fn authorize_series(scrape: &str, family: &str) -> Option<f64> {
            let unit = [
                "stage=\"authorize_payment\"",
                "surface=\"effect\"",
                "effect_type=\"payment.authorize\"",
            ];
            series(scrape, family, &unit)
        }

        async fn scrape_parked(child: Child, scenario: &Scenario, name: &str) -> (PathBuf, String) {
            scrape_settled(child, scenario, name, |scrape| {
                authorize_series(scrape, "obzenflow_rate_limiter_delayed_total")
            })
            .await
        }

        pub(crate) async fn scrape_settled(
            child: Child,
            scenario: &Scenario,
            name: &str,
            measured: impl Fn(&str) -> Option<f64>,
        ) -> (PathBuf, String) {
            let run = child.run().await;
            let deadline = Instant::now() + Duration::from_secs(120);
            while !Archive::try_read(&run)
                .await
                .is_some_and(|archive| archive.outcome.is_some())
            {
                assert!(
                    Instant::now() < deadline,
                    "{name}: the run never completed\n{}",
                    log_tail(&child.log)
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let url = format!(
                "http://127.0.0.1:{}/metrics",
                scenario.http.expect("a scraped scenario")
            );
            let client = reqwest::Client::new();
            let mut previous = None;
            let scrape = loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                let text = match client.get(&url).send().await {
                    Ok(response) if response.status().is_success() => response.text().await.ok(),
                    _ => None,
                };
                if let Some(text) = text {
                    let current = measured(&text);
                    if current.is_some() && current == previous {
                        break text;
                    }
                    previous = current;
                }
                assert!(
                    Instant::now() < deadline,
                    "{name}: /metrics never settled\n{}",
                    log_tail(&child.log)
                );
            };
            child.signal(Signal::Kill);
            assert!(
                !child.exit().await.success(),
                "{name}: the kill stops the parked run"
            );
            (run, scrape)
        }

        fn waits(archive: &Archive) -> (u64, u64) {
            archive
                .rows("authorize_payment", RunJournalKind::Data)
                .filter_map(|row| match &row.payload {
                    ChainPayload::Execution(ExecutionPayload::RateLimiter(
                        RateLimiterFact::Delayed {
                            surface, delay_ms, ..
                        },
                    )) if *surface == authorize_unit() => Some(*delay_ms),
                    _ => None,
                })
                .fold((0, 0), |(count, total), delay| (count + 1, total + delay))
        }

        fn recorded_mode(archive: &Archive) -> f64 {
            let mode = archive
                .rows("authorize_payment", RunJournalKind::Data)
                .filter_map(|row| match &row.payload {
                    ChainPayload::Execution(ExecutionPayload::RateLimiter(
                        RateLimiterFact::ModeChange {
                            surface, mode_to, ..
                        },
                    )) if *surface == authorize_unit() => Some(*mode_to),
                    _ => None,
                })
                .last()
                .unwrap_or(RateLimiterMode::Normal);
            match mode {
                RateLimiterMode::Normal => 0.0,
                RateLimiterMode::Limiting => 1.0,
            }
        }

        async fn live_and_replay_scrapes(name: &str) -> (PathBuf, String, String) {
            let scenario = scraped(name);
            let (live, live_scrape) = scrape_parked(
                Child::spawn(&scenario, parked(Vec::new()), None),
                &scenario,
                name,
            )
            .await;
            let (_, replay_scrape) = scrape_parked(
                Child::spawn(&scenario, parked(replay(&live)), None),
                &scenario,
                name,
            )
            .await;
            (live, live_scrape, replay_scrape)
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn resume_scrape_counts_reproduced_waits() {
            let name = "payment_resume_scrape";
            let scenario = scraped(name);
            let child = Child::spawn(&scenario, Vec::new(), None);
            let killed = child.run().await;
            until(&killed, name, |archive: &Archive| waits(archive).0 > 0).await;
            child.signal(Signal::Kill);
            assert!(!child.exit().await.success(), "{name}: the kill lands");

            let (resumed, scrape) = scrape_parked(
                Child::spawn(&scenario, parked(resume(&killed)), None),
                &scenario,
                name,
            )
            .await;
            let (delayed, delay_ms) = waits(&Archive::read(&resumed).await);
            assert!(delayed > 0, "{name}: the resumed run waits at the limiter");
            let seconds = authorize_series(&scrape, "obzenflow_rate_limiter_delay_seconds_total")
                .expect("the resumed run publishes its delay");
            assert_eq!(
                authorize_series(&scrape, "obzenflow_rate_limiter_delayed_total"),
                Some(delayed as f64),
                "{name}: the delayed count is the reproduced waits plus the waits of the process"
            );
            assert!(
                (seconds - delay_ms as f64 / 1000.0).abs() < 1e-6,
                "{name}: the delay {seconds} is the {delay_ms} ms of the archive's waits"
            );
        }

        fn reproduced_and_made_attempts(archive: &Archive) -> (usize, usize) {
            let (reproduced, made): (Vec<_>, Vec<_>) = archive
                .rows("authorize_payment", RunJournalKind::Data)
                .filter(|row| {
                    matches!(
                        &row.payload,
                        ChainPayload::Execution(ExecutionPayload::CircuitBreaker(
                            CircuitBreakerFact::AttemptSettled { surface, .. },
                        )) if *surface == authorize_unit()
                    )
                })
                .map(|row| row.authored())
                .partition(|event| event.replay_context.is_some());
            (reproduced.len(), made.len())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn resume_scrape_omits_reproduced_calls() {
            let name = "payment_resume_calls";
            let scenario = scraped(name);
            let child = Child::spawn(&scenario, Vec::new(), None);
            let killed = child.run().await;
            until(&killed, name, |archive: &Archive| {
                reproduced_and_made_attempts(archive).1 > 1
            })
            .await;
            child.signal(Signal::Kill);
            assert!(!child.exit().await.success(), "{name}: the kill lands");

            let (resumed, scrape) = scrape_parked(
                Child::spawn(&scenario, parked(resume(&killed)), None),
                &scenario,
                name,
            )
            .await;

            let (reproduced, made) = reproduced_and_made_attempts(&Archive::read(&resumed).await);
            assert!(
                reproduced > 0,
                "{name}: the resume reproduces the calls of the killed run"
            );
            let ended: f64 = ["succeeded", "failed"]
                .iter()
                .filter_map(|outcome| {
                    series(
                        &scrape,
                        "obzenflow_effect_duration_seconds_count",
                        &[
                            "stage=\"authorize_payment\"",
                            &format!("outcome=\"{outcome}\""),
                        ],
                    )
                })
                .sum();
            assert_eq!(
                ended, made as f64,
                "{name}: the families count the calls of the resumed process:\n{scrape}"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn replay_scrape_returns_zero_calls() {
            let (_, live_scrape, replay_scrape) =
                live_and_replay_scrapes("payment_replay_calls").await;
            let totals = |scrape: &str| -> Vec<f64> {
                scrape
                    .lines()
                    .filter(|line| line.starts_with("obzenflow_effect_calls_total{"))
                    .map(|line| line.rsplit(' ').next().unwrap().parse().unwrap())
                    .collect()
            };
            assert!(
                totals(&live_scrape).iter().any(|total| *total > 0.0),
                "the live run counts its calls:\n{live_scrape}"
            );
            let replayed = totals(&replay_scrape);
            assert_eq!(replayed.len(), totals(&live_scrape).len());
            assert!(
                replayed.iter().all(|total| *total == 0.0),
                "the replay makes no call:\n{replay_scrape}"
            );
        }

        const UNIT_ACTIVITY_FAMILIES: [&str; 4] = [
            "obzenflow_circuit_breaker_probe_in_progress",
            "obzenflow_circuit_breaker_waiting",
            "obzenflow_rate_limiter_waiting",
            "obzenflow_retry_waiting",
        ];

        fn unit_activity_lines(scrape: &str) -> Vec<&str> {
            scrape
                .lines()
                .filter(|line| {
                    UNIT_ACTIVITY_FAMILIES.iter().any(|family| {
                        line.strip_prefix(family)
                            .is_some_and(|rest| rest.starts_with('{'))
                    })
                })
                .collect()
        }

        async fn scrapes_while_running(
            child: &Child,
            run: &Path,
            scenario: &Scenario,
            name: &str,
        ) -> Vec<String> {
            let url = format!(
                "http://127.0.0.1:{}/metrics",
                scenario.http.expect("a scraped scenario")
            );
            let client = reqwest::Client::new();
            let deadline = Instant::now() + Duration::from_secs(120);
            let mut scrapes = Vec::new();
            loop {
                let complete = Archive::try_read(run)
                    .await
                    .is_some_and(|archive| archive.outcome.is_some());
                if let Ok(response) = client.get(&url).send().await {
                    if let Ok(text) = response.text().await {
                        scrapes.push(text);
                    }
                }
                if complete {
                    return scrapes;
                }
                assert!(
                    Instant::now() < deadline,
                    "{name}: the run never completed\n{}",
                    log_tail(&child.log)
                );
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn unit_activity_families_replay_omitted() {
            let name = "payment_unit_activity";
            let scenario = scraped(name);
            let live_child = Child::spawn(&scenario, parked(Vec::new()), None);
            let live = live_child.run().await;
            let live_scrapes = scrapes_while_running(&live_child, &live, &scenario, name).await;
            live_child.signal(Signal::Kill);
            assert!(!live_child.exit().await.success(), "{name}: the kill lands");
            assert!(
                live_scrapes.iter().any(|scrape| scrape.lines().any(|line| {
                    line.starts_with("obzenflow_rate_limiter_waiting{")
                        && line.contains("stage=\"authorize_payment\"")
                })),
                "{name}: the live run exports the limiter wait of authorize_payment"
            );

            let replay_child = Child::spawn(&scenario, parked(replay(&live)), None);
            let replayed = replay_child.run().await;
            let replay_scrapes =
                scrapes_while_running(&replay_child, &replayed, &scenario, name).await;
            replay_child.signal(Signal::Kill);
            assert!(
                !replay_child.exit().await.success(),
                "{name}: the kill lands"
            );

            let exported: Vec<&str> = replay_scrapes
                .iter()
                .flat_map(|scrape| unit_activity_lines(scrape))
                .collect();
            assert!(
                exported.is_empty(),
                "{name}: the replay exports no unit activity: {exported:?}"
            );
        }

        fn stage_policy<'a>(scrape: &'a str, stage: &str) -> Option<&'a str> {
            let stage = format!("stage=\"{stage}\"");
            scrape
                .lines()
                .filter(|line| line.starts_with("obzenflow_stage_heartbeat_policy{"))
                .find(|line| line.contains(&stage))
                .and_then(|line| line.split("policy=\"").nth(1))
                .and_then(|rest| rest.split('"').next())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn resumed_stage_crossing_exports_active_policy() {
            let name = "payment_resume_policy";
            let scenario = scraped(name);
            let child = Child::spawn(&scenario, Vec::new(), None);
            let killed = child.run().await;
            until(&killed, name, |archive: &Archive| waits(archive).0 > 0).await;
            child.signal(Signal::Kill);
            assert!(!child.exit().await.success(), "{name}: the kill lands");

            let (_, scrape) = scrape_parked(
                Child::spawn(&scenario, parked(resume(&killed)), None),
                &scenario,
                name,
            )
            .await;

            assert_eq!(
                stage_policy(&scrape, "authorize_payment"),
                Some("active"),
                "{name}: the stage that crossed to live exports its live policy:\n{scrape}"
            );
        }

        async fn studio_frames_parked(
            child: Child,
            scenario: &Scenario,
            name: &str,
        ) -> (PathBuf, Vec<(String, serde_json::Value)>) {
            let run = child.run().await;
            let deadline = Instant::now() + Duration::from_secs(120);
            while !Archive::try_read(&run)
                .await
                .is_some_and(|archive| archive.outcome.is_some())
            {
                assert!(
                    Instant::now() < deadline,
                    "{name}: the run never completed\n{}",
                    log_tail(&child.log)
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let url = format!(
                "http://127.0.0.1:{}/api/flow/events",
                scenario.http.expect("a scraped scenario")
            );
            let mut response = reqwest::Client::new()
                .get(&url)
                .header("Last-Event-ID", "jr1:{}")
                .send()
                .await
                .expect("the Studio stream answers");
            assert!(
                response.status().is_success(),
                "{name}: the Studio stream opens"
            );
            let mut buffer = String::new();
            let mut frames: Vec<(String, serde_json::Value)> = Vec::new();
            loop {
                let ended = frames.iter().any(|(event, body)| {
                    event == "flow_lifecycle"
                        && [
                            "flow_completed",
                            "flow_drained",
                            "flow_failed",
                            "flow_cancelled",
                        ]
                        .contains(&body["event_type"].as_str().unwrap_or_default())
                });
                let wait = if ended {
                    Duration::from_secs(3)
                } else {
                    deadline.saturating_duration_since(Instant::now())
                };
                match tokio::time::timeout(wait, response.chunk()).await {
                    Ok(Ok(Some(chunk))) => buffer.push_str(&String::from_utf8_lossy(&chunk)),
                    Ok(Ok(None)) => break,
                    Ok(Err(error)) => panic!("{name}: the Studio stream fails: {error}"),
                    Err(_) if ended => break,
                    Err(_) => panic!(
                        "{name}: the Studio stream never sent the end of the flow\n{}",
                        log_tail(&child.log)
                    ),
                }
                while let Some(end) = buffer.find("\n\n") {
                    let block: String = buffer.drain(..end + 2).collect();
                    let event = block
                        .lines()
                        .find_map(|line| line.strip_prefix("event:"))
                        .map(|event| event.trim().to_owned());
                    let data = block
                        .lines()
                        .find_map(|line| line.strip_prefix("data:"))
                        .map(str::trim);
                    if let (Some(event), Some(data)) = (event, data) {
                        frames.push((
                            event,
                            serde_json::from_str(data).expect("a Studio frame holds JSON"),
                        ));
                    }
                }
            }
            child.signal(Signal::Kill);
            assert!(
                !child.exit().await.success(),
                "{name}: the kill stops the parked run"
            );
            (run, frames)
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn resume_crossing_streams_one_catch_up_phase() {
            let name = "payment_resume_phase";
            let scenario = scraped(name);
            let child = Child::spawn(&scenario, Vec::new(), None);
            let killed = child.run().await;
            until(&killed, name, |archive: &Archive| waits(archive).0 > 0).await;
            child.signal(Signal::Kill);
            assert!(!child.exit().await.success(), "{name}: the kill lands");

            let (resumed, frames) = studio_frames_parked(
                Child::spawn(&scenario, parked(resume(&killed)), None),
                &scenario,
                name,
            )
            .await;
            let authorize = Archive::read(&resumed)
                .await
                .rows("authorize_payment", RunJournalKind::Data)
                .next()
                .expect("authorize_payment writes rows")
                .envelope
                .provenance
                .event
                .flow_context
                .stage_id
                .to_string();
            let crossings = frames
                .iter()
                .filter(|(event, body)| {
                    event == "stage_phase"
                        && body["phase"] == "catch_up_completed"
                        && body["stage_id"] == authorize.as_str()
                })
                .count();
            assert_eq!(
                crossings, 1,
                "{name}: the stream sends one crossing of authorize_payment"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn replay_retry_frame_keeps_unit() {
            let name = "payment_replay_retry_unit";
            let scenario = served(name, Graph::PaymentDemo);
            let live = Child::spawn(&scenario, Vec::new(), None).completed().await;
            let (_, frames) = studio_frames_parked(
                Child::spawn(&scenario, parked(replay(&live)), None),
                &scenario,
                name,
            )
            .await;
            let retries: Vec<&serde_json::Value> = frames
                .iter()
                .filter(|(event, body)| {
                    event == "middleware_lifecycle" && body["middleware"] == "retry"
                })
                .map(|(_, body)| body)
                .collect();
            assert!(
                !retries.is_empty(),
                "{name}: the replay streams the reproduced retry facts"
            );
            assert!(
                retries
                    .iter()
                    .all(|body| body["unit"] == "authorize_payment"
                        && body["surface"] == "effect"
                        && body["effect_type"] == "payment.authorize"),
                "{name}: each retry frame names the unit of the call: {retries:?}"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn replay_scrape_omits_window_gauge() {
            let (_, live_scrape, replay_scrape) =
                live_and_replay_scrapes("payment_replay_window").await;
            assert!(
                authorize_series(&live_scrape, "obzenflow_rate_limiter_window_utilization")
                    .is_some(),
                "the live run publishes its window gauge:\n{live_scrape}"
            );
            assert!(
                !replay_scrape.contains("obzenflow_rate_limiter_window_utilization{"),
                "a replay publishes no window gauge:\n{replay_scrape}"
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn replay_limiter_mode_returns_recorded() {
            let (live, _, replay_scrape) = live_and_replay_scrapes("payment_replay_mode").await;
            assert_eq!(
                authorize_series(&replay_scrape, "obzenflow_rate_limiter_mode"),
                Some(recorded_mode(&Archive::read(&live).await))
            );
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn replay_scrape_delay_matches_live() {
            let (_, live_scrape, replay_scrape) =
                live_and_replay_scrapes("payment_replay_delay").await;
            let delay = |scrape: &str| {
                authorize_series(scrape, "obzenflow_rate_limiter_delay_seconds_total")
                    .expect("the run publishes its delay")
            };
            assert!(
                delay(&live_scrape) > 0.0,
                "the live run waits at the limiter"
            );
            assert!(
                (delay(&live_scrape) - delay(&replay_scrape)).abs() < 1e-6,
                "the live delay {} is the replay delay {}",
                delay(&live_scrape),
                delay(&replay_scrape)
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replay_cancelled_payment_names_resume() {
        let name = "payment_cancelled";
        let scenario = Scenario::for_graph(name, Graph::PaymentDemo);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let cancelled = child.run().await;
        let outage_begun = |archive: &Archive| {
            let routes = routes(archive);
            archive.eof("web_orders") == Some(EofKind::Natural)
                && archive.eof("store_orders") == Some(EofKind::Natural)
                && routes.len() == WARMUP_ORDERS
                && routes
                    .values()
                    .all(|(phase, _)| *phase == TrafficPhase::Warmup)
        };
        until(&cancelled, name, outage_begun).await;
        child.signal(Signal::Interrupt);
        assert!(
            child.exit().await.success(),
            "{name}: a Ctrl-C exits cleanly"
        );
        let at_cancel = obzenflow_infra::journal::disk::replay_archive::DiskReplayArchive::open(
            cancelled.clone(),
            false,
        )
        .await
        .expect("the cancelled run opens");
        assert_eq!(
            at_cancel.status(),
            obzenflow_core::journal::ArchiveStatus::Cancelled,
            "{name}: Ctrl-C cancels the run"
        );
        let settled = routes(&Archive::read(&cancelled).await).len();
        let calls = read_lines::<GatewayCall>(&gateway_calls(&scenario)).len();

        let replaying = Child::spawn(&scenario, replay(&cancelled), None);
        let log = replaying.log.clone();
        assert!(
            !replaying.exit().await.success(),
            "{name}: the replay stops where the recording ends"
        );
        let log = read_log(&log);
        let head = std::fs::canonicalize(&cancelled).expect("the cancelled run resolves");
        assert!(
            log.contains(&format!(
                "replay of {} stopped: stage 'authorize_payment' reached the end of its \
                 recording at input ",
                cancelled.display()
            )) && log.contains(&format!(
                "Resume {} to complete the work of this run.",
                head.display()
            )),
            "{name}: the stop names the stage and the resume: {log}"
        );
        assert!(
            !log.contains("missing recorded effect"),
            "{name}: an intact cancelled archive is not corruption: {log}"
        );
        assert_eq!(
            read_lines::<GatewayCall>(&gateway_calls(&scenario)).len(),
            calls,
            "{name}: the replay calls no gateway"
        );

        let resumed = Child::spawn(&scenario, resume(&cancelled), None)
            .completed()
            .await;
        assert!(
            routes(&Archive::read(&resumed).await).len() > settled,
            "{name}: the resume settles the orders the cancel left"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_payment_loop_killed_during_the_outage_routes_as_the_demo_does() {
        let name = "payment_loop";
        let scenario = Scenario::for_graph(name, Graph::PaymentDemo);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        let outage_begun = |archive: &Archive| {
            let routes = routes(archive);
            archive.eof("web_orders") == Some(EofKind::Natural)
                && archive.eof("store_orders") == Some(EofKind::Natural)
                && routes.len() == WARMUP_ORDERS
                && routes
                    .values()
                    .all(|(phase, _)| *phase == TrafficPhase::Warmup)
        };
        until(&killed, name, outage_begun).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let at_kill = Archive::read(&killed).await;
        assert!(
            outage_begun(&at_kill),
            "{name}: the kill landed as the outage began"
        );
        let reviewed_before = manual_reviews(&at_kill);

        let child = Child::spawn(&scenario, resume(&killed), None);
        let log = child.log.clone();
        let resumed = child.completed().await;
        let archive = Archive::read(&resumed).await;
        let routes = routes(&archive);
        for (order, route) in RECOVERY_ROUTES {
            assert_eq!(
                routes.get(order).map(|(_, routed)| *routed),
                Some(route),
                "{name}: {order} routes as in the uninterrupted demo"
            );
        }
        let check = verify_call_logs(
            &[killed.clone(), resumed.clone()],
            &[gateway_calls(&scenario)],
        )
        .expect("the lineage check runs");
        let CallLogCheck::Judged { logs, .. } = &check else {
            panic!("{name}: the killed and resumed runs name one lineage: {check:?}");
        };
        assert_eq!(logs[0].verdict, CallLogVerdict::Passed, "{name}: {logs:?}");
        let phases: BTreeMap<String, TrafficPhase> = fixtures::scripted_web_orders(WARMUP_ORDERS)
            .into_iter()
            .chain(fixtures::scripted_store_orders(WARMUP_ORDERS))
            .map(|order| (order.order_id, order.phase))
            .collect();
        let calls: Vec<GatewayCall> = read_lines(&gateway_calls(&scenario));
        let mut outage_decisions = BTreeMap::<&str, usize>::new();
        for call in &calls {
            if phases[call.order_id()] == TrafficPhase::Outage {
                *outage_decisions.entry(call.order_id()).or_default() +=
                    usize::from(call.result == CallResult::Decided);
            }
        }
        assert_eq!(
            outage_decisions
                .values()
                .filter(|decided| **decided == 0)
                .count(),
            1,
            "{name}: one outage order decides nothing: {outage_decisions:?}"
        );
        assert!(
            outage_decisions.values().all(|decided| *decided <= 1),
            "{name}: every other outage order is decided once: {outage_decisions:?}"
        );
        for (order, _) in RECOVERY_ROUTES {
            let decided = calls
                .iter()
                .filter(|call| call.order_id() == order && call.result == CallResult::Decided)
                .count();
            assert_eq!(decided, 1, "{name}: {order} is decided once");
        }
        let log = read_log(&log);
        let observed: BTreeSet<String> = log
            .lines()
            .filter(|line| line.contains("manual-review record written to console"))
            .filter_map(|line| line.split("order_id=").nth(1))
            .filter_map(|rest| rest.split_whitespace().next())
            .map(str::to_string)
            .collect();
        let first: BTreeSet<String> = manual_reviews(&archive)
            .difference(&reviewed_before)
            .cloned()
            .collect();
        assert!(
            !first.is_empty(),
            "{name}: the resume makes first manual-review deliveries"
        );
        assert_eq!(
            observed, first,
            "{name}: the observer sees exactly the first deliveries"
        );
        assert_lineage_at_crossing(&archive, "authorize_payment", name);
        let (rebuilt, _) = around_crossing(&archive, "authorize_payment");
        assert!(
            !rebuilt.is_empty(),
            "{name}: the resume rebuilds the recorded outage"
        );

        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        let replay = Archive::read(&replayed).await;
        let unmarked: Vec<String> = replay
            .rows("authorize_payment", RunJournalKind::Data)
            .filter(|row| is_action_row(row) || breaker_or_policy_row(row))
            .filter(|row| row.authored().replay_context.is_none())
            .map(|row| row.event_type().to_string())
            .collect();
        assert!(
            unmarked.is_empty(),
            "{name}: every effect, breaker, recovery and limiter row of the replay carries \
             replay_context: {unmarked:?}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resume_unfinished_payment_feeds_refused() {
        let name = "payment_early_stop";
        let scenario = Scenario::for_graph(name, Graph::PaymentDemo);
        let early = |archive: &Archive| {
            archive.facts::<CustomerOrderPlaced>("web_orders").count() >= 2
                && archive.eof("web_orders").is_none()
        };

        let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Processor));
        let killed = child.run().await;
        until(&killed, name, |archive| {
            early(archive) && !read_lines::<GatewayCall>(&gateway_calls(&scenario)).is_empty()
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        assert_eq!(
            Archive::read(&killed).await.eof("web_orders"),
            None,
            "{name}: the kill lands before web_orders ends"
        );
        let runs = scenario.runs();
        let (inspected_replay, inspected_resume) = inspected_verdicts(&killed);
        let refused = Child::spawn(&scenario, resume(&killed), Some(Hold::Processor));
        let log = refused.log.clone();
        assert_eq!(
            refused.exit().await.code(),
            Some(2),
            "{name}: the resume refuses"
        );
        let log = read_log(&log);
        assert!(
            inspected_resume.starts_with("ObzenFlow cannot resume ")
                && log.contains(&inspected_resume),
            "{name}: inspect's resume verdict {inspected_resume:?} is the refusal: {log}"
        );
        let refusal = log
            .lines()
            .find(|line| {
                line.starts_with(&format!(
                    "ObzenFlow cannot resume {}, because ",
                    killed.display()
                ))
            })
            .unwrap_or_else(|| panic!("{name}: the refusal prints: {log}"));
        assert!(
            refusal.contains("'web_orders'")
                && refusal.ends_with("only the stopped process held that input."),
            "{refusal}"
        );
        assert!(
            !log.contains(BANNER),
            "{name}: no banner precedes the refusal"
        );
        assert!(
            !log.contains("Flow failed"),
            "{name}: the refusal prints alone: {log}"
        );
        assert_eq!(scenario.runs(), runs, "{name}: no run directory");
        let (_, source_refusal) = log
            .split_once(&format!(
                "ObzenFlow cannot resume {}, because ",
                killed.display()
            ))
            .expect("the refusal prints");
        let source_refusal = source_refusal.trim_end();

        let refused = Child::spawn(&scenario, replay(&killed), Some(Hold::Processor));
        let log = refused.log.clone();
        assert_eq!(
            refused.exit().await.code(),
            Some(2),
            "{name}: the replay refuses"
        );
        let log = read_log(&log);
        assert!(
            inspected_replay.starts_with("ObzenFlow cannot replay ")
                && log.contains(&inspected_replay),
            "{name}: inspect's replay verdict {inspected_replay:?} is the refusal: {log}"
        );
        let (_, replay_refusal) = log
            .split_once(&format!(
                "ObzenFlow cannot replay {}, because ",
                killed.display()
            ))
            .unwrap_or_else(|| panic!("{name}: the replay refusal prints: {log}"));
        assert!(
            !replay_refusal.contains("--resume-from"),
            "{name}: the replay refusal offers no resume: {replay_refusal}"
        );
        assert!(
            replay_refusal.trim_end().ends_with(&format!(
                "ObzenFlow cannot resume {}, because {source_refusal}",
                killed.display()
            )),
            "{name}: the replay refusal ends with the source refusal: {replay_refusal}"
        );

        let mut flagged = replay(&killed);
        flagged.push("--allow-incomplete-archive".into());
        let stopped = Child::spawn(&scenario, flagged, Some(Hold::Processor));
        let log = stopped.log.clone();
        assert_eq!(
            stopped.exit().await.code(),
            Some(2),
            "{name}: the flagged replay stops"
        );
        let log = read_log(&log);
        let head = std::fs::canonicalize(&killed).expect("the killed run resolves");
        assert!(
            log.contains(&format!(
                "a replay never executes an effect.\nObzenFlow cannot resume {}, because \
                 {source_refusal}",
                head.display()
            )),
            "{name}: the replay stop prints the source refusal: {log}"
        );

        let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Processor));
        let log = child.log.clone();
        let stopped = child.run().await;
        until(&stopped, name, early).await;
        child.signal(Signal::Interrupt);
        until(&stopped, name, |archive| {
            archive
                .rows("web_orders", RunJournalKind::Data)
                .any(|row| row.event_type() == "supervisor.stage.web_orders.cancelled")
        })
        .await;
        std::fs::write(scenario.release(), b"").expect("release the held answers");
        assert!(
            child.exit().await.success(),
            "{name}: a Ctrl-C exits cleanly"
        );
        assert_ne!(
            Archive::read(&stopped).await.eof("web_orders"),
            Some(EofKind::Natural),
            "{name}: the stop lands before web_orders ends"
        );
        let log = read_log(&log);
        let (_, footer) = log.split_once(BANNER).expect("the banner prints");
        assert!(
            footer.contains("payment_gateway_resilience_demo stopped."),
            "{footer}"
        );
        assert!(footer.contains("--replay-from"), "{footer}");
        assert!(
            !footer.contains("--resume-from"),
            "{name}: the footer offers only replay: {footer}"
        );
    }
}

mod two_effects {
    use super::*;

    const ORDERS: [&str; 3] = ["T-01", "T-02", "T-03"];
    const INTERRUPTED: &str = "T-02";
    const AMOUNT_CENTS: u64 = 2_000;
    const FIXED_AMOUNT_CENTS: u64 = 2_500;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct ChargeOrder {
        order_id: String,
    }
    impl TypedPayload for ChargeOrder {
        const EVENT_TYPE: &'static str = "durable_contract.two_effects.order";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Authorized {
        order_id: String,
    }
    impl TypedPayload for Authorized {
        const EVENT_TYPE: &'static str = "durable_contract.two_effects.authorized";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Captured {
        order_id: String,
        amount_cents: u64,
    }
    impl TypedPayload for Captured {
        const EVENT_TYPE: &'static str = "durable_contract.two_effects.captured";
    }

    #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
    struct LedgerCall {
        order_id: String,
        call: String,
        amount_cents: u64,
        key: String,
    }

    fn ledger(scenario: &Scenario) -> PathBuf {
        scenario.root.join("two-effect-ledger.jsonl")
    }

    fn input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("orders.yaml")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::TwoEffects);
        let orders: String = ORDERS
            .iter()
            .map(|order| format!("  - order_id: \"{order}\"\n"))
            .collect();
        std::fs::write(input(&scenario), format!("orders:\n{orders}")).expect("write orders");
        scenario
    }

    #[derive(Clone, Debug)]
    struct ChargeOrderYaml;
    impl YamlDecoder for ChargeOrderYaml {
        type Output = ChargeOrder;
        fn decode(&self, record: YamlRecord<'_>) -> Result<ChargeOrder, YamlDecodeError> {
            record.deserialize()
        }
    }

    fn record_call(ledger: &Path, call: LedgerCall) -> Result<(), EffectError> {
        append_line(ledger, &call).map_err(|error| EffectError::Transport(error.to_string()))
    }

    /// The ledger both requests write to, one system answering both.
    struct ChargeLedger {
        path: PathBuf,
    }

    #[derive(Clone, Debug, Serialize)]
    struct AuthorizeCharge {
        order_id: String,
    }

    #[derive(Clone, Debug, Serialize)]
    struct CaptureCharge {
        order_id: String,
        amount_cents: u64,
    }

    #[obzenflow::port]
    impl ChargeLedger {
        #[effect(type = "durable_contract.two_effects.authorize", exactly_once)]
        fn authorize(
            &self,
            request: &AuthorizeCharge,
            key: &IdempotencyKey,
        ) -> Result<Authorized, EffectError> {
            record_call(
                &self.path,
                LedgerCall {
                    order_id: request.order_id.clone(),
                    call: "authorize".into(),
                    amount_cents: 0,
                    key: key.0.clone(),
                },
            )?;
            Ok(Authorized {
                order_id: request.order_id.clone(),
            })
        }

        #[effect(type = "durable_contract.two_effects.capture", exactly_once)]
        fn capture(
            &self,
            request: &CaptureCharge,
            key: &IdempotencyKey,
        ) -> Result<Captured, EffectError> {
            record_call(
                &self.path,
                LedgerCall {
                    order_id: request.order_id.clone(),
                    call: "capture".into(),
                    amount_cents: request.amount_cents,
                    key: key.0.clone(),
                },
            )?;
            Ok(Captured {
                order_id: request.order_id.clone(),
                amount_cents: request.amount_cents,
            })
        }
    }

    impl Keyed for AuthorizeCharge {
        fn idempotency_key(&self) -> IdempotencyKey {
            IdempotencyKey(format!("authorize:{}", self.order_id))
        }
    }

    impl Keyed for CaptureCharge {
        fn idempotency_key(&self) -> IdempotencyKey {
            IdempotencyKey(format!("capture:{}", self.order_id))
        }
    }

    #[obzenflow::command]
    #[derive(Clone, Debug)]
    struct Charge {
        #[port]
        ledger: Port<ChargeLedger>,
        hold: Option<String>,
        release: PathBuf,
        fix: bool,
    }

    #[async_trait]
    impl EffectfulTransformHandler for Charge {
        type Input = ChargeOrder;
        type Output = obzenflow::schema::outcome![Authorized | Captured];

        async fn process(
            &self,
            order: ChargeOrder,
            fx: &mut Effects<Self::Output, Self::AllowedEffects>,
        ) -> Result<StageCompletion<Self::Output>, HandlerError> {
            fx.call(AuthorizeCharge {
                order_id: order.order_id.clone(),
            })
            .await
            .map_err(|error| HandlerError::Other(error.to_string()))?;
            if self.hold.as_deref() == Some(order.order_id.as_str()) {
                hold_until(&self.release).await;
            }
            let amount_cents = if self.fix && order.order_id == INTERRUPTED {
                FIXED_AMOUNT_CENTS
            } else {
                AMOUNT_CENTS
            };
            fx.call(CaptureCharge {
                order_id: order.order_id,
                amount_cents,
            })
            .await
            .map_err(|error| HandlerError::Other(error.to_string()))?;
            Ok(fx.complete()?)
        }

        async fn drain(&mut self) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    pub(super) fn build_flow(scenario: &Scenario, hold: Option<Hold>, fix: bool) -> FlowDefinition {
        let orders_input = YamlSource::builder(ChargeOrderYaml)
            .path(input(scenario))
            .selection(YamlSelection::SequenceAt("/orders".into()))
            .batch_size(1)
            .build()
            .expect("the order channel is configured");
        let charge_ledger = ChargeLedger {
            path: ledger(scenario),
        };
        let charge = Charge {
            ledger: Port::to(charge_ledger),
            hold: match hold {
                Some(Hold::BetweenEffects(order)) => Some(order),
                _ => None,
            },
            release: scenario.release(),
            fix,
        };
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let captured = DiscardSink::<Captured>::new();
            Ok(flow! {
                name: "durable_execution_contract_two_effects",
                journals: disk_journals(journals),

                stages: {
                    orders = source!(ChargeOrder => orders_input);
                    charge = effectful_transform!(
                        ChargeOrder -> { Authorized, Captured } => charge
                    );
                    captured = sink!(Captured => captured);
                },

                topology: {
                    orders |> charge;
                    charge |> captured;
                }
            })
        })
    }

    fn fact_order<T: TypedPayload + DeserializeOwned>(
        row: &JournalRecord<ChainPayload>,
        order_id: impl Fn(T) -> String,
    ) -> Option<String> {
        (row.event_type() == T::event_type_name())
            .then(|| order_id(serde_json::from_value(row.payload()).expect("a typed fact")))
    }

    async fn row(name: &str, fix: bool) {
        let scenario = fresh(name);
        let child = Child::spawn(
            &scenario,
            Vec::new(),
            Some(Hold::BetweenEffects(INTERRUPTED.into())),
        );
        let killed = child.run().await;
        until(&killed, name, |archive| {
            archive
                .facts::<Authorized>("charge")
                .any(|(_, authorized)| authorized.order_id == INTERRUPTED)
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");

        let resumed = Child::spawn_with(&scenario, resume(&killed), None, fix)
            .completed()
            .await;
        let calls: Vec<LedgerCall> = read_lines(&ledger(&scenario));
        for order in ORDERS {
            for call in ["authorize", "capture"] {
                assert_eq!(
                    calls
                        .iter()
                        .filter(|recorded| recorded.order_id == order && recorded.call == call)
                        .map(|recorded| recorded.key.as_str())
                        .collect::<Vec<_>>(),
                    [format!("{call}:{order}")],
                    "{name}: {order}'s {call} runs once, sending its key"
                );
            }
        }
        let interrupted_capture = calls
            .iter()
            .find(|recorded| recorded.order_id == INTERRUPTED && recorded.call == "capture")
            .expect("the interrupted order is captured");
        assert_eq!(
            interrupted_capture.amount_cents,
            if fix {
                FIXED_AMOUNT_CENTS
            } else {
                AMOUNT_CENTS
            },
            "{name}: the capture runs live under the resumed build"
        );

        let archive = Archive::read(&resumed).await;
        assert_lineage_at_crossing(&archive, "charge", name);
        let (rebuilt, live) = around_crossing(&archive, "charge");
        assert!(
            rebuilt
                .iter()
                .filter_map(|row| fact_order(row, |fact: Authorized| fact.order_id))
                .any(|order| order == INTERRUPTED),
            "{name}: the interrupted authorization reproduces before the crossing"
        );
        assert_eq!(
            live.iter()
                .find_map(|row| fact_order(row, |fact: Captured| fact.order_id)),
            Some(INTERRUPTED.to_string()),
            "{name}: the interrupted capture is the first live outcome"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_between_two_effects_runs_the_second_once() {
        row("two_effects", false).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fix_to_the_interrupted_input_resumes_without_a_refusal() {
        row("two_effects_fixed", true).await;
    }
}

mod emit_only {
    use super::*;
    use obzenflow::middleware::rate_limit;

    const TICKS: u64 = 12;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Tick {
        n: u64,
    }
    impl TypedPayload for Tick {
        const EVENT_TYPE: &'static str = "durable_contract.emit_only.tick";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Stamped {
        n: u64,
    }
    impl TypedPayload for Stamped {
        const EVENT_TYPE: &'static str = "durable_contract.emit_only.stamped";
    }

    fn input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("ticks.yaml")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::EmitOnly);
        let ticks: String = (1..=TICKS).map(|n| format!("  - n: {n}\n")).collect();
        std::fs::write(input(&scenario), format!("ticks:\n{ticks}")).expect("write ticks");
        scenario
    }

    #[derive(Clone, Debug)]
    struct TickYaml;
    impl YamlDecoder for TickYaml {
        type Output = Tick;
        fn decode(&self, record: YamlRecord<'_>) -> Result<Tick, YamlDecodeError> {
            record.deserialize()
        }
    }

    #[obzenflow::command]
    #[derive(Clone, Debug)]
    struct Stamp;

    #[async_trait]
    impl EffectfulTransformHandler for Stamp {
        type Input = Tick;
        type Output = Stamped;

        async fn process(
            &self,
            tick: Tick,
            fx: &mut Effects<Self::Output, Self::AllowedEffects>,
        ) -> Result<StageCompletion<Self::Output>, HandlerError> {
            fx.emit(Stamped { n: tick.n }).await?;
            Ok(fx.complete()?)
        }

        async fn drain(&mut self) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let ticks_input = YamlSource::builder(TickYaml)
            .path(input(scenario))
            .selection(YamlSelection::SequenceAt("/ticks".into()))
            .batch_size(1)
            .build()
            .expect("the tick channel is configured");
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let stamped = DiscardSink::<Stamped>::new();
            Ok(flow! {
                name: "durable_execution_contract_emit_only",
                journals: disk_journals(journals),

                stages: {
                    ticks = source!(Tick with {
                        rate_limit(5.0).burst_capacity(1.0)
                    } => ticks_input);
                    stamp = effectful_transform!(Tick -> Stamped => Stamp);
                    stamped = sink!(Stamped => stamped);
                },

                topology: {
                    ticks |> stamp;
                    stamp |> stamped;
                }
            })
        })
    }

    fn stamped(archive: &Archive) -> Vec<u64> {
        archive
            .facts::<Stamped>("stamp")
            .map(|(_, stamped)| stamped.n)
            .collect()
    }

    fn crossings(archive: &Archive) -> Vec<usize> {
        let mut actions = 0;
        let mut positions = Vec::new();
        for row in archive.rows("stamp", RunJournalKind::Data) {
            if matches!(
                &row.payload,
                ChainPayload::FlowControl(FlowControlPayload::CatchUpComplete { .. })
            ) {
                positions.push(actions);
            } else if is_action_row(row) {
                actions += 1;
            }
        }
        positions
    }

    fn live_after_crossing(archive: &Archive) -> usize {
        crossings(archive).first().map_or(0, |crossing| {
            stamped(archive).len().saturating_sub(*crossing)
        })
    }

    async fn killed_when(
        scenario: &Scenario,
        args: Vec<String>,
        name: &str,
        holds: impl Fn(&Archive) -> bool,
    ) -> PathBuf {
        let child = Child::spawn(scenario, args, None);
        let run = child.run().await;
        until(&run, name, |archive| holds(archive)).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        run
    }

    fn mid_run(archive: &Archive) -> bool {
        (3..TICKS as usize).contains(&stamped(archive).len())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_emit_only_stage_resumes_a_resume_killed_after_its_crossing() {
        let name = "emit_only";
        let scenario = fresh(name);
        let first = killed_when(&scenario, Vec::new(), name, mid_run).await;
        let torn = killed_when(&scenario, resume(&first), name, |archive| {
            live_after_crossing(archive) >= 1 && stamped(archive).len() < TICKS as usize
        })
        .await;
        let head = Child::spawn(&scenario, resume(&torn), None)
            .completed()
            .await;
        let archive = Archive::read(&head).await;
        assert_eq!(
            stamped(&archive),
            (1..=TICKS).collect::<Vec<_>>(),
            "{name}: every tick is stamped once, in order"
        );
        assert_eq!(
            crossings(&archive).len(),
            2,
            "{name}: the head re-authors the torn run's crossing, then crosses itself"
        );

        remove_input(&input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&head), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&head, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        assert_eq!(
            crossings(&Archive::read(&replayed).await),
            crossings(&archive),
            "{name}: the replay re-authors each crossing where it was recorded"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_emit_only_resume_of_a_resume_needs_no_original_archive() {
        let name = "emit_only_namespace";
        let scenario = fresh(name);
        let first = killed_when(&scenario, Vec::new(), name, mid_run).await;
        let namespace = Archive::read(&first).await.manifest()["flow_id"].clone();
        let rebuilt = killed_when(&scenario, resume(&first), name, |archive| {
            archive.reconstruction_completed()
                && live_after_crossing(archive) >= 1
                && stamped(archive).len() < TICKS as usize
        })
        .await;
        std::fs::remove_dir_all(&first).expect("delete the original archive");
        let head = Child::spawn(&scenario, resume(&rebuilt), None)
            .completed()
            .await;
        let archive = Archive::read(&head).await;
        assert_eq!(
            stamped(&archive),
            (1..=TICKS).collect::<Vec<_>>(),
            "{name}: every tick is stamped once, in order"
        );
        assert_eq!(
            archive.manifest()["recorded_flow_id"],
            namespace,
            "{name}: the head mints in the original run's namespace"
        );
    }
}

mod rejected_call {
    use super::*;
    use obzenflow::journal::EffectOutcomePayload;
    use obzenflow_core::event::status::processing_status::ErrorKind;

    const ORDERS: [&str; 3] = ["Q-01", "Q-02", "Q-03"];
    const UNREACHABLE: &str = "Q-02";

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct QuoteOrder {
        order_id: String,
    }
    impl TypedPayload for QuoteOrder {
        const EVENT_TYPE: &'static str = "durable_contract.rejected_call.order";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Quoted {
        order_id: String,
    }
    impl TypedPayload for Quoted {
        const EVENT_TYPE: &'static str = "durable_contract.rejected_call.quoted";
    }

    fn desk_log(scenario: &Scenario) -> PathBuf {
        scenario.root.join("quote-desk.jsonl")
    }

    fn input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("quotes.yaml")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::RejectedCall);
        let orders: String = ORDERS
            .iter()
            .map(|order| format!("  - order_id: \"{order}\"\n"))
            .collect();
        std::fs::write(input(&scenario), format!("orders:\n{orders}")).expect("write orders");
        scenario
    }

    #[derive(Clone, Debug)]
    struct QuoteOrderYaml;
    impl YamlDecoder for QuoteOrderYaml {
        type Output = QuoteOrder;
        fn decode(&self, record: YamlRecord<'_>) -> Result<QuoteOrder, YamlDecodeError> {
            record.deserialize()
        }
    }

    /// Logs the key of each quote request that reaches it.
    struct QuoteDesk {
        path: PathBuf,
    }

    #[derive(Clone, Debug, Serialize)]
    struct RequestQuote {
        order_id: String,
    }

    #[obzenflow::port]
    impl QuoteDesk {
        #[effect(type = "durable_contract.rejected_call.quote", exactly_once)]
        fn quote(
            &self,
            request: &RequestQuote,
            key: &IdempotencyKey,
        ) -> Result<Quoted, EffectError> {
            append_line(&self.path, &key.0)
                .map_err(|error| EffectError::Transport(error.to_string()))?;
            if request.order_id == UNREACHABLE {
                return Err(EffectError::Transport(
                    "the quote desk refused the connection".into(),
                ));
            }
            Ok(Quoted {
                order_id: request.order_id.clone(),
            })
        }
    }

    impl Keyed for RequestQuote {
        fn idempotency_key(&self) -> IdempotencyKey {
            IdempotencyKey(format!("quote:{}", self.order_id))
        }
    }

    #[obzenflow::command]
    #[derive(Clone, Debug)]
    struct Quote {
        #[port]
        desk: Port<QuoteDesk>,
    }

    #[async_trait]
    impl EffectfulTransformHandler for Quote {
        type Input = QuoteOrder;
        type Output = Quoted;

        async fn process(
            &self,
            order: QuoteOrder,
            fx: &mut Effects<Self::Output, Self::AllowedEffects>,
        ) -> Result<StageCompletion<Self::Output>, HandlerError> {
            fx.call(RequestQuote {
                order_id: order.order_id,
            })
            .await?;
            Ok(fx.complete()?)
        }

        async fn drain(&mut self) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let orders_input = YamlSource::builder(QuoteOrderYaml)
            .path(input(scenario))
            .selection(YamlSelection::SequenceAt("/orders".into()))
            .batch_size(1)
            .build()
            .expect("the order channel is configured");
        let quote = Quote {
            desk: Port::to(QuoteDesk {
                path: desk_log(scenario),
            }),
        };
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let quoted = DiscardSink::<Quoted>::new();
            Ok(flow! {
                name: "durable_execution_contract_rejected_call",
                journals: disk_journals(journals),

                stages: {
                    orders = source!(QuoteOrder => orders_input);
                    quote = effectful_transform!(QuoteOrder -> Quoted => quote);
                    quoted = sink!(Quoted => quoted);
                },

                topology: {
                    orders |> quote;
                    quote |> quoted;
                }
            })
        })
    }

    fn rejections(archive: &Archive) -> Vec<(ErrorKind, String, serde_json::Value)> {
        archive
            .rows("quote", RunJournalKind::Error)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageProcessingFailed(failure)) => {
                    Some((
                        failure.kind.clone(),
                        failure.detail.clone(),
                        failure.input.payload.clone(),
                    ))
                }
                _ => None,
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_strict_replay_records_a_failed_calls_rejection_once_with_its_kind() {
        let name = "rejected_call";
        let scenario = fresh(name);
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let keys = ORDERS.map(|order| format!("quote:{order}"));
        assert_eq!(read_lines::<String>(&desk_log(&scenario)), keys);
        let live = Archive::read(&run).await;
        let recorded = rejections(&live);
        assert_eq!(
            recorded,
            [(
                ErrorKind::Remote,
                recorded[0].1.clone(),
                json!({ "order_id": UNREACHABLE })
            )],
            "{name}: the call error's own kind is recorded"
        );
        assert!(
            live.rows("quote", RunJournalKind::Data).any(|row| {
                row.envelope.provenance.event.processing.status.is_success()
                    && matches!(
                        &row.payload,
                        ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                            if matches!(record.outcome, EffectOutcomePayload::Failed { .. })
                    )
            }),
            "{name}: the failed call's record is unmarked"
        );

        remove_input(&input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&run), None)
            .completed()
            .await;
        assert_eq!(
            read_lines::<String>(&desk_log(&scenario)),
            keys,
            "{name}: the replay calls nothing"
        );
        let (code, report) = verify_exit(&run, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        assert_eq!(
            rejections(&Archive::read(&replayed).await),
            recorded,
            "{name}: the replay records the same kind and detail"
        );
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
            .arg("show")
            .arg(&replayed)
            .arg("--jsonl")
            .output()
            .expect("obzenflow show runs");
        assert!(output.status.success());
        let listed = String::from_utf8(output.stdout)
            .expect("show prints UTF-8")
            .lines()
            .filter(|line| line.contains("\"runtime.stage.processing_failed\""))
            .count();
        assert_eq!(
            listed, 1,
            "{name}: show of the replay lists the rejection once"
        );
    }
}

mod refused_catalog_row {
    use super::*;
    use obzenflow::flow::join;
    use obzenflow::stages::joins::{JoinReferenceView, TypedJoinHandler};
    use obzenflow::stages::sources::{CsvDecoder, CsvSource};
    use obzenflow_core::event::status::processing_status::ErrorKind;

    const CUSTOMERS: &str = "customer_id,plan\n\
                             C-1,pro\n\
                             C-2,\n\
                             C-3,free\n";
    const TICKETS: &str = "ticket,customer_id\n\
                           T-1,C-1\n\
                           T-2,C-2\n\
                           T-3,C-3\n";

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Customer {
        customer_id: String,
        plan: String,
    }
    impl TypedPayload for Customer {
        const EVENT_TYPE: &'static str = "durable_contract.refused_catalog_row.customer";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Ticket {
        ticket: String,
        customer_id: String,
    }
    impl TypedPayload for Ticket {
        const EVENT_TYPE: &'static str = "durable_contract.refused_catalog_row.ticket";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Routed {
        ticket: String,
        plan: Option<String>,
    }
    impl TypedPayload for Routed {
        const EVENT_TYPE: &'static str = "durable_contract.refused_catalog_row.routed";
    }

    #[derive(Clone, Debug)]
    struct CustomerCsv;
    impl CsvDecoder for CustomerCsv {
        type Output = Customer;
    }

    #[derive(Clone, Debug)]
    struct TicketCsv;
    impl CsvDecoder for TicketCsv {
        type Output = Ticket;
    }

    #[derive(Clone, Debug)]
    struct Route;

    impl TypedJoinHandler for Route {
        type State = ();
        type ReferenceKey = String;
        type Reference = Customer;
        type Stream = Ticket;
        type Output = Routed;

        fn initial_state(&self) -> Self::State {}

        fn admit_reference(&self, customer: &Customer) -> Result<String, HandlerError> {
            if customer.plan.is_empty() {
                return Err(HandlerError::Validation(format!(
                    "customer {} has no plan",
                    customer.customer_id
                )));
            }
            Ok(customer.customer_id.clone())
        }

        fn process_stream(
            &self,
            _state: &mut Self::State,
            customers: &mut JoinReferenceView<'_, String, Customer>,
            ticket: Ticket,
        ) -> Result<Vec<Routed>, HandlerError> {
            let plan = customers
                .select(&ticket.customer_id)
                .map(|customer| customer.plan);
            Ok(vec![Routed {
                ticket: ticket.ticket,
                plan,
            }])
        }
    }

    fn customers_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("customers.csv")
    }

    fn tickets_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("tickets.csv")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::RefusedCatalogRow);
        std::fs::write(customers_input(&scenario), CUSTOMERS).expect("write customers");
        std::fs::write(tickets_input(&scenario), TICKETS).expect("write tickets");
        scenario
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        let customers_feed = CsvSource::builder(CustomerCsv)
            .path(customers_input(scenario))
            .build()
            .expect("the customer channel is configured");
        let tickets_feed = CsvSource::builder(TicketCsv)
            .path(tickets_input(scenario))
            .build()
            .expect("the ticket channel is configured");
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let route = Route;
            let routed = DiscardSink::<Routed>::new();
            Ok(flow! {
                name: "durable_execution_contract_refused_catalog_row",
                journals: disk_journals(journals),

                stages: {
                    customers = source!(Customer => customers_feed);
                    tickets = source!(Ticket => tickets_feed);
                    route = join!(catalog customers: Customer, Ticket -> Routed => route);
                    routed = sink!(Routed => routed);
                },

                topology: {
                    (customers, tickets) |> route;
                    route |> routed;
                }
            })
        })
    }

    fn refusals(archive: &Archive) -> Vec<(ErrorKind, String, serde_json::Value)> {
        archive
            .rows("route", RunJournalKind::Error)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageProcessingFailed(failure)) => {
                    Some((
                        failure.kind.clone(),
                        failure.detail.clone(),
                        failure.input.payload.clone(),
                    ))
                }
                _ => None,
            })
            .collect()
    }

    fn outcomes(archive: &Archive) -> Vec<(String, Option<String>)> {
        archive
            .facts::<Routed>("route")
            .map(|(_, routed)| (routed.ticket, routed.plan))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_strict_replay_records_a_refused_catalog_row_once() {
        let name = "refused_catalog_row";
        let scenario = fresh(name);
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let live = Archive::read(&run).await;
        let recorded = refusals(&live);
        assert_eq!(
            recorded,
            [(
                ErrorKind::Validation,
                "customer C-2 has no plan".to_string(),
                json!({ "customer_id": "C-2", "plan": "" })
            )],
            "{name}: the join records the refused catalog row and keeps reading"
        );
        assert_eq!(
            outcomes(&live),
            [
                ("T-1".to_string(), Some("pro".to_string())),
                ("T-2".to_string(), None),
                ("T-3".to_string(), Some("free".to_string())),
            ],
            "{name}: the ticket keyed to the refused row finds no match"
        );

        remove_input(&customers_input(&scenario));
        remove_input(&tickets_input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&run), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&run, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        assert_eq!(
            refusals(&Archive::read(&replayed).await),
            recorded,
            "{name}: the replay records the same kind and detail"
        );
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_obzenflow"))
            .arg("show")
            .arg(&replayed)
            .arg("--jsonl")
            .output()
            .expect("obzenflow show runs");
        assert!(output.status.success());
        let listed = String::from_utf8(output.stdout)
            .expect("show prints UTF-8")
            .lines()
            .filter(|line| line.contains("\"runtime.stage.processing_failed\""))
            .count();
        assert_eq!(
            listed, 1,
            "{name}: show of the replay lists the refused row once"
        );
    }
}

mod flash_sale {
    use super::*;
    use flash_sale_demo::domain::{ReservationConfirmed, SoldOut};

    const INPUTS: usize = 6;

    pub(super) fn config(scenario: &Scenario) -> PathBuf {
        scenario.root.join("obzenflow.toml")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::FlashSale);
        std::fs::write(
            config(&scenario),
            "[runtime.backpressure.flow]\nmode = \"enforce\"\nwindow = 64\n\
             stall_timeout_ms = 30000\n\n[app.allocation]\ncapacity_per_sku = 1\n\n\
             [app.warehouse]\nreserve_latency_ms = 0\nreservations = \"available\"\n\
             reservation_pace_ms = 300\n",
        )
        .expect("write the configuration");
        scenario
    }

    pub(super) fn build_flow(scenario: &Scenario) -> FlowDefinition {
        flash_sale_demo::flow::settings_flow(
            flash_sale_demo::flow::scripted_inputs(),
            scenario.journals(),
        )
    }

    fn settled(archive: &Archive) -> usize {
        archive
            .rows("allocate_stock", RunJournalKind::Data)
            .filter(|row| row.consumes_data_credit())
            .count()
    }

    fn confirmations(archive: &Archive) -> Vec<(String, u64)> {
        archive
            .facts::<ReservationConfirmed>("reservation_desk")
            .map(|(_, confirmed)| (confirmed.order_id.to_string(), confirmed.confirmation))
            .collect()
    }

    fn crossed(archive: &Archive) -> bool {
        archive
            .rows("allocate_stock", RunJournalKind::Data)
            .any(|row| {
                matches!(
                    &row.payload,
                    ChainPayload::FlowControl(FlowControlPayload::CatchUpComplete { .. })
                )
            })
    }

    async fn killed_when(
        scenario: &Scenario,
        args: Vec<String>,
        name: &str,
        holds: impl Fn(&Archive) -> bool,
    ) -> PathBuf {
        let child = Child::spawn(scenario, args, None);
        let run = child.run().await;
        until(&run, name, |archive| holds(archive)).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        run
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_reservation_desk_keeps_its_confirmations_across_resumes() {
        let name = "flash_sale";
        let scenario = fresh(name);
        let killed = killed_when(&scenario, Vec::new(), name, |archive| {
            archive.eof("allocation_inputs") == Some(EofKind::Natural)
                && archive.eof("phone_reservations") == Some(EofKind::Natural)
                && (1..INPUTS).contains(&settled(archive))
        })
        .await;
        let again = fresh("flash_sale_again");
        let killed_copy = copy_run(&killed, &again);

        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        assert_eq!(
            settled(&archive),
            INPUTS,
            "{name}: every input settles once"
        );
        assert!(
            archive
                .facts::<SoldOut>("allocate_stock")
                .all(|(row, _)| row.authored().effect_provenance.is_none()),
            "{name}: a sold-out order settles without a warehouse call"
        );
        assert_lineage_at_crossing(&archive, "allocate_stock", name);
        let issued = confirmations(&archive);
        assert_eq!(
            issued.len(),
            5,
            "{name}: three phone and two online reservations"
        );

        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        assert_eq!(
            confirmations(&Archive::read(&replayed).await),
            issued,
            "{name}: the replay keeps every confirmation number"
        );

        let torn = killed_when(&again, resume(&killed_copy), name, |archive| {
            crossed(archive) && settled(archive) < INPUTS
        })
        .await;
        let before_kill = confirmations(&Archive::read(&torn).await);
        let head = Child::spawn(&again, resume(&torn), None).completed().await;
        let finished = confirmations(&Archive::read(&head).await);
        assert!(
            finished.starts_with(&before_kill),
            "{name}: every confirmation issued before the kill stays: {before_kill:?} then \
             {finished:?}"
        );
        assert_eq!(
            finished.len(),
            5,
            "{name}: the head confirms every reservation"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_refused_resume_continues_with_plain_resume_from() {
        let name = "flash_sale_refused";
        let scenario = fresh(name);
        let killed = killed_when(&scenario, Vec::new(), name, |archive| {
            archive.eof("allocation_inputs") == Some(EofKind::Natural)
                && archive.eof("phone_reservations") == Some(EofKind::Natural)
                && (2..INPUTS).contains(&settled(archive))
        })
        .await;
        let recorded = std::fs::read_to_string(config(&scenario)).expect("read the configuration");
        std::fs::write(
            config(&scenario),
            recorded.replace("capacity_per_sku = 1", "capacity_per_sku = 2"),
        )
        .expect("raise the capacity");

        let child = Child::spawn(&scenario, resume(&killed), None);
        let refused = child.run().await;
        let log = child.log.clone();
        assert!(
            !child.exit().await.success(),
            "{name}: the raised capacity refuses the resume"
        );
        let output = read_log(&log);
        let remedy = output
            .lines()
            .find(|line| line.starts_with("To continue this run, make the build"))
            .unwrap_or_else(|| panic!("{name}: the failure names its remedy: {output}"));
        let dir_name = |run: &Path| run.file_name().unwrap().to_string_lossy().into_owned();
        assert!(
            remedy.contains(&format!("{}. Then add --resume-from ", dir_name(&killed)))
                && remedy.ends_with(&format!("{}.", dir_name(&refused))),
            "{name}: {remedy}"
        );

        std::fs::write(config(&scenario), recorded).expect("restore the capacity");
        let resumed = Child::spawn(&scenario, resume(&refused), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        assert_eq!(
            settled(&archive),
            INPUTS,
            "{name}: every input settles once"
        );
        assert_lineage_at_crossing(&archive, "allocate_stock", name);
        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(resumed.join("run_manifest.json")).expect("read the manifest"),
        )
        .expect("parse the manifest");
        assert_eq!(
            manifest["replay"]["allow_incomplete_archive"],
            serde_json::json!(false),
            "{name}: the remedy run records no override"
        );
    }
}

mod lagging {
    use super::*;
    use obzenflow::flow::transform;
    use obzenflow::middleware::{
        rate_limit, typed_effect_observer, ObserverResult, TypedEffectObserver,
    };
    use obzenflow::stages::sinks::ConsoleSink;
    use obzenflow::stages::transforms::TypedTransformHandler;

    const ITEMS: u64 = 8;
    const BANNER: &str = "Durable execution contract: unordered fan-in";

    pub(super) fn presentation() -> obzenflow::application::Presentation {
        obzenflow::application::Presentation::new(obzenflow::application::Banner::new(BANNER))
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Item {
        n: u64,
    }
    impl TypedPayload for Item {
        const EVENT_TYPE: &'static str = "durable_contract.lagging.item";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Combined {
        n: u64,
    }
    impl TypedPayload for Combined {
        const EVENT_TYPE: &'static str = "durable_contract.lagging.combined";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Written {
        n: u64,
    }

    fn input(scenario: &Scenario, file: &str) -> PathBuf {
        scenario.inputs.join(file)
    }

    fn written(scenario: &Scenario) -> PathBuf {
        scenario.root.join("written.jsonl")
    }

    fn observed(scenario: &Scenario) -> PathBuf {
        scenario.root.join("observed.jsonl")
    }

    fn write_items(path: &Path, items: impl Iterator<Item = u64>) {
        let rows: String = items.map(|n| format!("  - n: {n}\n")).collect();
        std::fs::write(path, format!("items:\n{rows}")).expect("write items");
    }

    fn fresh(name: &str, graph: Graph) -> Scenario {
        let scenario = Scenario::for_graph(name, graph);
        match graph {
            Graph::UnorderedFanIn => {
                write_items(&input(&scenario, "left.yaml"), 1..=ITEMS / 2);
                write_items(&input(&scenario, "right.yaml"), ITEMS / 2 + 1..=ITEMS);
            }
            _ => write_items(&input(&scenario, "items.yaml"), 1..=ITEMS),
        }
        scenario
    }

    #[derive(Clone, Debug)]
    struct ItemYaml;
    impl YamlDecoder for ItemYaml {
        type Output = Item;
        fn decode(&self, record: YamlRecord<'_>) -> Result<Item, YamlDecodeError> {
            record.deserialize()
        }
    }

    fn items(path: PathBuf) -> YamlSource<ItemYaml> {
        YamlSource::builder(ItemYaml)
            .path(path)
            .selection(YamlSelection::SequenceAt("/items".into()))
            .batch_size(1)
            .build()
            .expect("the item channel is configured")
    }

    struct WrittenFile {
        path: PathBuf,
    }

    #[obzenflow::port]
    impl WrittenFile {
        #[effect(type = "durable_contract.lagging.write", at_least_once, records = reply)]
        async fn write(&self, written: &Written) -> Result<(), EffectError> {
            append_line(&self.path, written)
                .map_err(|error| EffectError::Execution(error.to_string()))
        }
    }

    fn written_for(item: &Item) -> Written {
        Written { n: item.n }
    }

    struct Observed {
        path: PathBuf,
    }

    impl TypedEffectObserver for Observed {
        type Input = Item;

        fn on_delivered(&self, item: &Item) -> ObserverResult {
            append_line(&self.path, &item.n)?;
            Ok(())
        }
    }

    pub(super) fn rate_limited_flow(scenario: &Scenario) -> FlowDefinition {
        let items_input = items(input(scenario, "items.yaml"));
        let recording = perform(written_for).through(Port::to(WrittenFile {
            path: written(scenario),
        }));
        let observer = Observed {
            path: observed(scenario),
        };
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_rate_limited_sink",
                journals: disk_journals(journals),

                stages: {
                    items = source!(Item => items_input);
                    deliver = sink!(Item with {
                        rate_limit(4.0).burst_capacity(1.0),
                        typed_effect_observer("observed", observer)
                    } => recording);
                },

                topology: {
                    items |> deliver;
                }
            })
        })
    }

    #[derive(Clone, Debug)]
    struct Combine;
    impl TypedTransformHandler for Combine {
        type Input = Item;
        type Output = Combined;

        fn process(&self, item: Item) -> Result<Combined, HandlerError> {
            Ok(Combined { n: item.n })
        }
    }

    pub(super) fn fan_in_flow(scenario: &Scenario) -> FlowDefinition {
        let left_input = items(input(scenario, "left.yaml"));
        let right_input = items(input(scenario, "right.yaml"));
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let print = ConsoleSink::new(|combined: &Combined| format!("item {}", combined.n));
            Ok(flow! {
                name: "durable_execution_contract_unordered_fan_in",
                journals: disk_journals(journals),

                stages: {
                    left = source!(Item => left_input);
                    right = source!(Item => right_input);
                    combine = transform!(Item -> Combined => Combine);
                    print = sink!(
                        Combined with { rate_limit(4.0).burst_capacity(1.0) } => print
                    );
                },

                topology: {
                    left |> combine;
                    right |> combine;
                    combine |> print;
                }
            })
        })
    }

    fn deliveries(archive: &Archive, sink: &str) -> usize {
        archive
            .rows(sink, RunJournalKind::Data)
            .filter(|row| settled_input(row).is_some())
            .count()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resumed_limited_sink_writes_unsettled_items() {
        let name = "rate_limited_sink";
        let scenario = fresh(name, Graph::RateLimitedSink);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        until(&killed, name, |archive| {
            archive.eof("items") == Some(EofKind::Natural)
                && (2..ITEMS as usize).contains(&deliveries(archive, "deliver"))
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let at_kill = Archive::read(&killed).await;
        let settled: BTreeSet<u64> =
            delivered_keys(&at_kill, "items", "deliver", |item: Item| item.n)
                .into_iter()
                .collect();
        let written_before = read_lines::<Written>(&written(&scenario)).len();
        let observed_before = read_lines::<u64>(&observed(&scenario)).len();

        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        let mut writes: Vec<u64> = read_lines::<Written>(&written(&scenario))
            .into_iter()
            .skip(written_before)
            .map(|write| write.n)
            .collect();
        writes.sort_unstable();
        let unsettled: Vec<u64> = (1..=ITEMS).filter(|n| !settled.contains(n)).collect();
        assert_eq!(
            writes, unsettled,
            "{name}: the resumed run writes exactly the items its recording left unsettled"
        );
        assert_eq!(
            read_lines::<u64>(&observed(&scenario))
                .into_iter()
                .skip(observed_before)
                .collect::<BTreeSet<_>>(),
            unsettled.iter().copied().collect::<BTreeSet<_>>(),
            "{name}: observers run for exactly the resumed run's calls"
        );

        let archive = Archive::read(&resumed).await;
        let inputs: BTreeMap<EventId, u64> = archive
            .facts::<Item>("items")
            .map(|(row, item)| (*row.id(), item.n))
            .collect();
        let rows: Vec<_> = archive.rows("deliver", RunJournalKind::Data).collect();
        let last_redelivery = rows
            .iter()
            .rposition(|row| {
                settled_input(row)
                    .and_then(|input| inputs.get(input))
                    .is_some_and(|n| settled.contains(n))
            })
            .expect("the resume re-commits the settled prefix");
        let limiter_rows: Vec<usize> = rows
            .iter()
            .enumerate()
            .filter(|(_, row)| {
                row.event_type()
                    .as_str()
                    .starts_with("runtime.rate_limiter.")
            })
            .map(|(position, _)| position)
            .collect();
        assert!(
            !limiter_rows.is_empty(),
            "{name}: the first deliveries pass the limiter"
        );
        let recorded_limiter_rows: BTreeSet<EventId> = at_kill
            .rows("deliver", RunJournalKind::Data)
            .filter(|row| {
                row.event_type()
                    .as_str()
                    .starts_with("runtime.rate_limiter.")
            })
            .map(|row| *row.id())
            .collect();
        assert!(
            limiter_rows
                .iter()
                .filter(|position| !recorded_limiter_rows.contains(rows[**position].id()))
                .all(|position| *position > last_redelivery),
            "{name}: re-committed calls add no limiter evidence of their own"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resumed_fan_in_sink_prints_unsettled_items() {
        let name = "unordered_fan_in";
        let scenario = fresh(name, Graph::UnorderedFanIn);
        let child = Child::spawn(&scenario, Vec::new(), None);
        let killed = child.run().await;
        until(&killed, name, |archive| {
            archive.eof("left") == Some(EofKind::Natural)
                && archive.eof("right") == Some(EofKind::Natural)
                && (1..ITEMS as usize).contains(&deliveries(archive, "print"))
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let settled: BTreeSet<u64> = delivered_keys(
            &Archive::read(&killed).await,
            "combine",
            "print",
            |combined: Combined| combined.n,
        )
        .into_iter()
        .collect();

        let child = Child::spawn(&scenario, resume(&killed), None);
        let log = child.log.clone();
        child.completed().await;
        let log = read_log(&log);
        let (_, after_banner) = log.split_once(BANNER).expect("the banner prints");
        assert!(
            !after_banner.contains("[replay]"),
            "{name}: a resume prints nothing it does not call: {log}"
        );
        let printed: BTreeSet<u64> = after_banner
            .lines()
            .filter_map(|line| line.strip_prefix("item "))
            .map(|n| n.parse().expect("an item number"))
            .collect();
        assert_eq!(
            printed,
            (1..=ITEMS).filter(|n| !settled.contains(n)).collect(),
            "{name}: the resumed sink prints exactly the items its recording left unsettled"
        );
    }
}

mod ai_digest {
    use super::*;
    use crate::fake_ai::{last_user_message, FakeChatModels, LoggedCall};
    use obzenflow::ai::{
        self, AiOutcome, AiRole, ChatCompletion, ChatCompletionReply, ChatRequestSpec, Chunk,
        Partials,
    };
    use obzenflow::flow::ai;
    use obzenflow::stages::sinks::{CsvProjection, CsvSink};
    use obzenflow::stages::sources::{SourceRead, TypedFiniteSourceHandler};
    use obzenflow_core::ai::{
        AiMapReduceGroupingEnded, AiMapReduceMapInput, AiMapReduceTaggedPartial,
    };

    const ITEMS: u64 = 12;
    const OPEN_AFTER: u64 = 10;
    const HELD: &str = "sum [5, 7]";
    const MODEL_A: &str = "[ai.models]\nmodel = \"model-a\"\n";
    const MODEL_B: &str = "[ai.models]\nmodel = \"model-b\"\n";
    const ALLOW_TOTALS_REBUILD: &str = "[runtime.stages.totals]\nrebuild = \"allowed\"\n";

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Item {
        value: u64,
    }
    impl TypedPayload for Item {
        const EVENT_TYPE: &'static str = "durable_contract.ai.item";
    }

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Sum {
        total: u64,
    }
    impl TypedPayload for Sum {
        const EVENT_TYPE: &'static str = "durable_contract.ai.sum";
    }

    #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
    struct KeyTotal {
        key: u64,
        total: u64,
    }
    impl TypedPayload for KeyTotal {
        const EVENT_TYPE: &'static str = "durable_contract.ai.key_total";
    }

    #[derive(Clone, Debug)]
    struct TotalRow;

    impl CsvProjection for TotalRow {
        type Input = KeyTotal;
        type Row = KeyTotal;
        fn project(&self, total: KeyTotal) -> Result<KeyTotal, HandlerError> {
            Ok(total)
        }
    }

    fn parity(item: &Item) -> u64 {
        item.value % 2
    }

    #[derive(Clone, Copy)]
    struct SumMap;

    impl AiRole<Chunk<Item>> for SumMap {
        type Effect = ChatCompletion;
        type Out = Sum;

        fn prepare(&self, chunk: &Chunk<Item>) -> Result<ChatRequestSpec, HandlerError> {
            let values = chunk.iter().map(|item| item.value).collect::<Vec<_>>();
            Ok(ChatRequestSpec::new("Sum.", format!("sum {values:?}")))
        }

        fn interpret(
            &self,
            chunk: Chunk<Item>,
            call: AiOutcome<ChatCompletionReply>,
        ) -> Result<Sum, HandlerError> {
            if call.unavailable().is_some() {
                return Ok(Sum { total: 0 });
            }
            call.replied()?;
            Ok(Sum {
                total: chunk.iter().map(|item| item.value).sum(),
            })
        }
    }

    #[derive(Clone, Copy)]
    struct SumReduce;

    impl AiRole<Partials<Item, Sum>> for SumReduce {
        type Effect = ChatCompletion;
        type Out = KeyTotal;

        fn prepare(&self, input: &Partials<Item, Sum>) -> Result<ChatRequestSpec, HandlerError> {
            Ok(ChatRequestSpec::new(
                "Reduce.",
                format!("reduce key {}", parity(&input.items()[0])),
            ))
        }

        fn interpret(
            &self,
            input: Partials<Item, Sum>,
            call: AiOutcome<ChatCompletionReply>,
        ) -> Result<KeyTotal, HandlerError> {
            call.replied()?;
            Ok(KeyTotal {
                key: parity(&input.items()[0]),
                total: input.partials().iter().map(|partial| partial.total).sum(),
            })
        }
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct NextItem(u64);

    #[obzenflow::port]
    #[async_trait]
    trait ItemsInput {
        #[query(type = "durable_contract.ai.items_read")]
        async fn read(
            &self,
            from: &NextItem,
            ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Item, NextItem>, obzenflow::queries::QueryError>;
    }

    #[derive(Clone, Debug)]
    struct Items {
        holds_after: Option<u64>,
        release: PathBuf,
    }

    #[async_trait]
    impl ItemsInput for Items {
        async fn read(
            &self,
            from: &NextItem,
            _ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Item, NextItem>, obzenflow::queries::QueryError> {
            if self.holds_after.is_some_and(|after| from.0 >= after) && !self.release.exists() {
                return Ok(FiniteRead::Batch {
                    records: Vec::new(),
                    next: from.clone(),
                });
            }
            if from.0 >= ITEMS {
                return Ok(FiniteRead::EndOfInput);
            }
            Ok(FiniteRead::Batch {
                records: vec![Item { value: from.0 + 1 }],
                next: NextItem(from.0 + 1),
            })
        }
    }

    struct ItemRows(Port<dyn ItemsInput>);

    impl TypedFiniteSourceHandler for ItemRows {
        type Output = Item;

        fn read(&self) -> SourceRead<Item> {
            SourceRead::finite(self.0.clone(), NextItem(0), Ok)
        }
    }

    pub(super) fn build_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let items = ItemRows(Port::to(Items {
            holds_after: match hold {
                Some(Hold::AiSourceAfter(after)) => Some(after),
                _ => None,
            },
            release: scenario.release(),
        }));
        let journals = scenario.journals();
        let totals_file = scenario.root.join("totals.csv");
        FlowDefinition::materialize(move |_| {
            let digest = ai::map(SumMap)
                .key_by(parity)
                .chunks(2)
                .reduce(SumReduce)
                .on_eof();
            let totals = CsvSink::builder(TotalRow)
                .path(totals_file.clone())
                .build()
                .expect("the totals file is configured");
            Ok(flow! {
                name: "durable_execution_contract_ai_digest",
                journals: disk_journals(journals),

                stages: {
                    items = source!(Item => items);
                    digest = ai!(Item -> KeyTotal => digest);
                    totals = sink!(KeyTotal => totals);
                },

                topology: {
                    items |> digest;
                    digest |> totals;
                }
            })
        })
    }

    pub(super) fn models(scenario: &Scenario, hold: Option<&Hold>) -> FakeChatModels {
        let models = match hold {
            Some(Hold::AiCall(held)) => {
                let held = held.clone();
                FakeChatModels::hanging_when(
                    std::sync::Arc::new(tokio::sync::Notify::new()),
                    move |request| last_user_message(request) == held,
                    "ok",
                )
            }
            _ => FakeChatModels::replying(|_| "ok".to_string()),
        };
        models.with_call_log(call_log(scenario))
    }

    pub(super) fn config(scenario: &Scenario) -> PathBuf {
        scenario.root.join("obzenflow.toml")
    }

    fn configure(scenario: &Scenario, ai: &str) {
        std::fs::write(config(scenario), ai).expect("write the configuration");
    }

    fn call_log(scenario: &Scenario) -> PathBuf {
        scenario.root.join("ai-call-log.jsonl")
    }

    fn calls(scenario: &Scenario) -> Vec<LoggedCall> {
        read_lines(&call_log(scenario))
    }

    fn map_calls(scenario: &Scenario) -> Vec<(String, String, String)> {
        calls(scenario)
            .into_iter()
            .filter(|call| call.prompt.starts_with("sum "))
            .map(|call| (call.endpoint, call.model, call.prompt))
            .collect()
    }

    fn reduce_calls(scenario: &Scenario) -> BTreeSet<(String, String, String)> {
        calls(scenario)
            .into_iter()
            .filter(|call| call.prompt.starts_with("reduce "))
            .map(|call| (call.endpoint, call.model, call.prompt))
            .collect()
    }

    fn decoded<'a, T: TypedPayload + 'a>(
        archive: &'a Archive,
        stage: &'a str,
    ) -> impl Iterator<Item = T> + 'a {
        archive
            .rows(stage, RunJournalKind::Data)
            .filter_map(|row| T::from_event(&row.authored()))
    }

    fn groups(archive: &Archive) -> Vec<(String, u64, Vec<u64>)> {
        let mut groups = decoded::<AiMapReduceMapInput<Item>>(archive, "digest__chunk")
            .map(|input| {
                (
                    input.key.map(|key| key.to_string()).unwrap_or_default(),
                    input.group.get(),
                    input.items.iter().map(|item| item.value).collect(),
                )
            })
            .collect::<Vec<_>>();
        groups.sort();
        groups
    }

    fn totals(archive: &Archive) -> Vec<KeyTotal> {
        let mut totals = decoded::<KeyTotal>(archive, "digest__reduce").collect::<Vec<_>>();
        totals.sort();
        totals
    }

    fn partials(archive: &Archive) -> usize {
        decoded::<AiMapReduceTaggedPartial<Item, Sum>>(archive, "digest__map").count()
    }

    fn row(endpoint: &str, model: &str, prompt: &str) -> (String, String, String) {
        (endpoint.into(), model.into(), prompt.into())
    }

    async fn strict_replay(scenario: &Scenario, archive: &Path, name: &str) {
        configure(scenario, "");
        let before = calls(scenario);
        let replayed = Child::spawn(scenario, replay(archive), None)
            .completed()
            .await;
        assert_eq!(
            calls(scenario),
            before,
            "{name}: a strict replay calls no model"
        );
        let (code, report) = verify_exit(archive, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_without_model_config_completes() {
        let scenario = Scenario::for_graph("rebuild_without_model_config", Graph::AiDigest);
        configure(&scenario, MODEL_A);
        let recorded = Child::spawn(&scenario, Vec::new(), None).completed().await;
        configure(&scenario, ALLOW_TOTALS_REBUILD);
        let before = calls(&scenario);
        let rebuilt = Child::spawn(&scenario, rebuild(&recorded, &["totals"]), None)
            .completed()
            .await;
        assert_eq!(calls(&scenario), before, "a rebuild calls no model");
        assert_eq!(
            totals(&Archive::read(&rebuilt).await),
            totals(&Archive::read(&recorded).await)
        );
    }

    async fn open_groups_survive(name: &str, signal: Signal) {
        let control = Scenario::for_graph(&format!("{name}_control"), Graph::AiDigest);
        configure(&control, MODEL_A);
        let uninterrupted =
            Archive::read(&Child::spawn(&control, Vec::new(), None).completed().await).await;

        let scenario = Scenario::for_graph(name, Graph::AiDigest);
        configure(&scenario, MODEL_A);
        let child = Child::spawn(&scenario, Vec::new(), Some(Hold::AiSourceAfter(OPEN_AFTER)));
        let interrupted = child.run().await;
        until(&interrupted, name, |archive| partials(archive) == 4).await;
        let stops_cleanly = matches!(signal, Signal::Term);
        child.signal(signal);
        assert_eq!(
            child.exit().await.success(),
            stops_cleanly,
            "{name}: the signal lands"
        );
        let stopped = Archive::read(&interrupted).await;
        assert_eq!(
            groups(&stopped).len(),
            4,
            "{name}: no open group closes early"
        );
        assert_eq!(
            decoded::<AiMapReduceGroupingEnded>(&stopped, "digest__chunk").count(),
            0,
            "{name}: a signal is not the end of input"
        );
        assert!(
            totals(&stopped).is_empty(),
            "{name}: no window reduces early"
        );

        let resumed = Child::spawn(&scenario, resume(&interrupted), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        assert_eq!(
            groups(&archive),
            groups(&uninterrupted),
            "{name}: resume numbers each key's groups as the uninterrupted run does"
        );
        assert_eq!(totals(&archive), totals(&uninterrupted));
        assert_lineage_at_crossing(&archive, "digest__map", name);
        let prompts = calls(&scenario)
            .into_iter()
            .map(|call| call.prompt)
            .collect::<Vec<_>>();
        assert_eq!(
            prompts.len(),
            prompts.iter().collect::<BTreeSet<_>>().len(),
            "{name}: no committed call repeats: {prompts:?}"
        );
        assert_eq!(
            prompts.len(),
            8,
            "{name}: six map calls and two reduce calls"
        );

        strict_replay(&scenario, &resumed, name).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_kill_with_open_groups_for_two_keys_resumes_and_replays() {
        open_groups_survive("ai_open_groups_kill", Signal::Kill).await;
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_stop_with_open_groups_for_two_keys_resumes_and_replays() {
        open_groups_survive("ai_open_groups_term", Signal::Term).await;
    }

    async fn kill_during_held_call(scenario: &Scenario, name: &str) -> PathBuf {
        let child = Child::spawn(scenario, Vec::new(), Some(Hold::AiCall(HELD.into())));
        let killed = child.run().await;
        until(&killed, name, |_| {
            calls(scenario).iter().any(|call| call.prompt == HELD)
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        killed
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_in_doubt_call_resumes_under_its_recorded_model_and_new_calls_take_the_configured_one(
    ) {
        let name = "ai_in_doubt_model_change";
        let scenario = Scenario::for_graph(name, Graph::AiDigest);
        configure(&scenario, MODEL_A);
        let killed = kill_during_held_call(&scenario, name).await;

        configure(&scenario, MODEL_B);
        let resumed = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        assert_eq!(
            map_calls(&scenario),
            [
                row("ollama", "model-a", "sum [1, 3]"),
                row("ollama", "model-a", "sum [2, 4]"),
                row("ollama", "model-a", HELD),
                row("ollama", "model-a", HELD),
                row("ollama", "model-b", "sum [6, 8]"),
                row("ollama", "model-b", "sum [9, 11]"),
                row("ollama", "model-b", "sum [10, 12]"),
            ],
            "{name}: the in-doubt call repeats under the model that started it"
        );
        assert_eq!(
            reduce_calls(&scenario),
            BTreeSet::from([
                row("ollama", "model-b", "reduce key 0"),
                row("ollama", "model-b", "reduce key 1"),
            ])
        );
        let archive = Archive::read(&resumed).await;
        assert_eq!(
            totals(&archive),
            [
                KeyTotal { key: 0, total: 42 },
                KeyTotal { key: 1, total: 36 }
            ]
        );
        assert_eq!(
            archive.manifest()["stages"]["digest__map"]["ai_models"]
                .as_array()
                .expect("the map member's models")
                .iter()
                .map(|spec| spec["model"].as_str().expect("a model"))
                .collect::<Vec<_>>(),
            ["model-b", "model-a"],
            "{name}: the configured model, then the one the archive recorded"
        );

        strict_replay(&scenario, &resumed, name).await;
    }
}

fn sink_group_config(scenario: &Scenario, size: usize) -> Vec<String> {
    let path = scenario.root.join(format!("sink-{size}.toml"));
    std::fs::write(
        &path,
        format!("[runtime.sink_batches.flow]\nsize = {size}\nmax_wait_ms = 30000\n"),
    )
    .unwrap();
    vec!["--config".into(), path.display().to_string()]
}

mod at_most_once {
    use super::*;
    use obzenflow::effects::RetryDisposition;

    const NOTICES: [&str; 4] = ["N-01", "N-02", "N-03", "N-04"];
    const REFUSED: &str = "N-02";
    const HELD: &str = "N-03";

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct ShipmentNotice {
        notice_id: String,
    }
    impl TypedPayload for ShipmentNotice {
        const EVENT_TYPE: &'static str = "durable_contract.at_most_once.notice";
    }

    #[derive(Clone, Debug, Serialize)]
    struct NoticeRequest {
        notice_id: String,
    }

    fn partner_log(scenario: &Scenario) -> PathBuf {
        scenario.root.join("partner-notices.jsonl")
    }

    fn input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("notices.yaml")
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::AtMostOnce);
        let notices: String = NOTICES
            .iter()
            .map(|notice| format!("  - notice_id: \"{notice}\"\n"))
            .collect();
        std::fs::write(input(&scenario), format!("notices:\n{notices}")).expect("write notices");
        scenario
    }

    #[derive(Clone, Debug)]
    struct NoticeYaml;
    impl YamlDecoder for NoticeYaml {
        type Output = ShipmentNotice;
        fn decode(&self, record: YamlRecord<'_>) -> Result<ShipmentNotice, YamlDecodeError> {
            record.deserialize()
        }
    }

    struct PartnerNotices {
        log: PathBuf,
        hold: Option<String>,
        release: PathBuf,
    }

    #[obzenflow::port]
    impl PartnerNotices {
        #[effect(
            type = "durable_contract.at_most_once.notify",
            at_most_once,
            records = reply
        )]
        async fn notify(&self, request: &NoticeRequest) -> Result<(), EffectError> {
            if request.notice_id == REFUSED {
                return Err(EffectError::unavailable(
                    "partner-notices",
                    "partner_busy",
                    "the partner refused the notice before acting on it",
                ));
            }
            append_line(&self.log, &request.notice_id)
                .map_err(|error| EffectError::Transport(error.to_string()))?;
            if self.hold.as_deref() == Some(request.notice_id.as_str()) {
                hold_until(&self.release).await;
            }
            Ok(())
        }
    }

    fn notice_request(notice: &ShipmentNotice) -> NoticeRequest {
        NoticeRequest {
            notice_id: notice.notice_id.clone(),
        }
    }

    pub(super) fn build_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let notices_input = YamlSource::builder(NoticeYaml)
            .path(input(scenario))
            .selection(YamlSelection::SequenceAt("/notices".into()))
            .batch_size(1)
            .build()
            .expect("the notice channel is configured");
        let notify = perform(notice_request).through(Port::to(PartnerNotices {
            log: partner_log(scenario),
            hold: match hold {
                Some(Hold::PartnerNotice(notice)) => Some(notice),
                _ => None,
            },
            release: scenario.release(),
        }));
        let retry_notice = obzenflow::middleware::retry()
            .fixed_delay(Duration::from_millis(1))
            .max_attempts(2);
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_at_most_once",
                journals: disk_journals(journals),

                stages: {
                    notices = source!(ShipmentNotice => notices_input);
                    partner = sink!(ShipmentNotice with retry_notice => notify);
                },

                topology: {
                    notices |> partner;
                }
            })
        })
    }

    fn start_ordinals(archive: &Archive) -> Vec<u32> {
        archive
            .rows("partner", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectAttemptStarted(start)) => {
                    Some(start.attempt.get())
                }
                _ => None,
            })
            .collect()
    }

    fn settlements(archive: &Archive) -> BTreeMap<String, &'static str> {
        let notices: BTreeMap<EventId, String> = archive
            .facts::<ShipmentNotice>("notices")
            .map(|(row, notice)| (*row.id(), notice.notice_id))
            .collect();
        archive
            .rows("partner", RunJournalKind::Data)
            .filter_map(|row| {
                let settled = match &row.payload {
                    ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) => {
                        match &record.outcome {
                            EffectOutcomePayload::Failed {
                                retry: RetryDisposition::Retryable,
                                ..
                            } => "refused",
                            EffectOutcomePayload::Failed { .. } => "failed",
                            _ => "succeeded",
                        }
                    }
                    ChainPayload::Execution(ExecutionPayload::EffectRecoveryAbandoned(_)) => {
                        "abandoned"
                    }
                    _ => return None,
                };
                let input = row.envelope.provenance.event.causality.parent_ids.first()?;
                Some((notices.get(input)?.clone(), settled))
            })
            .collect()
    }

    fn check(name: &str, history: &[String], settled: &BTreeMap<String, &'static str>) {
        let acted: BTreeSet<&String> = history.iter().collect();
        assert_eq!(
            acted.len(),
            history.len(),
            "{name}: a notice was acted on twice: {history:?}"
        );
        for (notice, settlement) in settled {
            match (*settlement, acted.contains(notice)) {
                ("succeeded", true) | ("abandoned", _) | ("refused", false) => {}
                (settlement, acted) => panic!(
                    "{name}: {notice} settled {settlement}; the partner acted on it: {acted}"
                ),
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_interruption_abandons_started_notice() {
        let scenario = fresh("grouped_partner");
        let cfg = sink_group_config(&scenario, 4);
        let child = Child::spawn(
            &scenario,
            cfg.clone(),
            Some(Hold::PartnerNotice(NOTICES[0].into())),
        );
        let run = child.run().await;
        until(&run, "first grouped notice", |_| {
            read_lines::<String>(&partner_log(&scenario)) == [NOTICES[0]]
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let interrupted = Archive::read(&run).await;
        assert_eq!(start_ordinals(&interrupted), [1]);
        assert!(settlements(&interrupted).is_empty());
        let resumed = Child::spawn(&scenario, [resume(&run), cfg].concat(), None)
            .completed()
            .await;
        let acted = read_lines::<String>(&partner_log(&scenario));
        assert_eq!(acted, ["N-01", "N-03", "N-04"]);
        let settled = settlements(&Archive::read(&resumed).await);
        assert_eq!(
            settled,
            BTreeMap::from([
                ("N-01".into(), "abandoned"),
                ("N-02".into(), "refused"),
                ("N-03".into(), "succeeded"),
                ("N-04".into(), "succeeded")
            ])
        );
        check("grouped_partner", &acted, &settled);
        let candidate = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        assert_eq!(read_lines::<String>(&partner_log(&scenario)), acted);
        let (code, report) = verify_exit(&resumed, &candidate);
        assert_eq!(code, Some(0), "{report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partner_rebuild_at_most_once_refused() {
        let scenario = fresh("partner_rebuild");
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let acted = read_lines::<String>(&partner_log(&scenario));
        let runs = scenario.runs();
        let config = scenario.root.join("allowed-partner.toml");
        std::fs::write(&config, "[runtime.stages.partner]\nrebuild = \"allowed\"\n").unwrap();
        let child = Child::spawn(
            &scenario,
            [rebuild(&run, &["partner"]), config_args(&config)].concat(),
            None,
        );
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        assert_eq!(
            scenario.runs(),
            runs,
            "the refusal creates no run directory"
        );
        assert_eq!(
            read_lines::<String>(&partner_log(&scenario)),
            acted,
            "the partner receives no call"
        );
        let output = read_log(&log);
        assert!(
            output.contains("because its port method declares at_most_once.")
                && output.contains("Restore the destination of 'partner' from a copy."),
            "{output}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn at_most_once_resume_abandons_held_call() {
        let name = "at_most_once";
        let scenario = fresh(name);
        let history = || read_lines::<String>(&partner_log(&scenario));
        let child = Child::spawn(
            &scenario,
            Vec::new(),
            Some(Hold::PartnerNotice(HELD.into())),
        );
        let run = child.run().await;
        until(&run, name, |_| {
            history().iter().any(|notice| notice == HELD)
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let interrupted = Archive::read(&run).await;
        assert_eq!(
            start_ordinals(&interrupted),
            [1, 1, 2, 1],
            "{name}: the refused notice starts a second physical attempt"
        );
        assert_eq!(
            settlements(&interrupted),
            BTreeMap::from([("N-01".into(), "succeeded"), ("N-02".into(), "refused")]),
            "{name}: the held notice has a start and no outcome"
        );

        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        let acted = history();
        assert_eq!(
            acted,
            ["N-01", "N-03", "N-04"],
            "{name}: the resume never acts on the held notice again"
        );
        let settled = settlements(&Archive::read(&resumed).await);
        assert_eq!(
            settled,
            BTreeMap::from([
                ("N-01".into(), "succeeded"),
                ("N-02".into(), "refused"),
                ("N-03".into(), "abandoned"),
                ("N-04".into(), "succeeded"),
            ]),
            "{name}: every notice settles once"
        );
        check(name, &acted, &settled);

        remove_input(&input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        assert_eq!(history(), acted, "{name}: the replay calls nothing");
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
        assert_eq!(settlements(&Archive::read(&replayed).await), settled);
    }
}

mod csv_register {
    use super::*;
    use obzenflow::middleware::{
        validate_attachment_request, EffectAttemptOutcome, EffectPolicy,
        MiddlewareAttachmentRequest, MiddlewareContext, MiddlewareDeclaration, MiddlewareFactory,
        MiddlewareFactoryError, MiddlewareFactoryResult, MiddlewareMaterializationContext,
        MiddlewareOverrideKey, MiddlewareSurfaceAttachment, MiddlewareSurfaceKind, PolicyAdmission,
    };
    use obzenflow::stages::sinks::{CsvProjection, CsvSink};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    const ENTRIES: [&str; 4] = ["R-01", "R-02", "R-03", "R-04"];

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct LedgerEntry {
        entry_id: String,
    }
    impl TypedPayload for LedgerEntry {
        const EVENT_TYPE: &'static str = "durable_contract.csv_register.entry";
    }

    #[derive(Clone, Debug)]
    struct EntryRow;
    impl CsvProjection for EntryRow {
        type Input = LedgerEntry;
        type Row = LedgerEntry;
        fn project(&self, entry: LedgerEntry) -> Result<LedgerEntry, HandlerError> {
            Ok(entry)
        }
    }

    fn register_file(scenario: &Scenario) -> PathBuf {
        scenario.root.join("register.csv")
    }

    fn input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("entries.yaml")
    }

    fn side_input(scenario: &Scenario, side: &str) -> PathBuf {
        scenario.inputs.join(format!("{side}.yaml"))
    }

    fn write_entries(path: &Path, entries: &[&str]) {
        let entries: String = entries
            .iter()
            .map(|entry| format!("  - entry_id: \"{entry}\"\n"))
            .collect();
        std::fs::write(path, format!("entries:\n{entries}")).expect("write entries");
    }

    fn fresh(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::CsvRegister);
        write_entries(&input(&scenario), &ENTRIES);
        scenario
    }

    fn fresh_fan_in(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::CsvRegisterFanIn);
        write_entries(&side_input(&scenario, "left"), &ENTRIES[..2]);
        write_entries(&side_input(&scenario, "right"), &ENTRIES[2..]);
        scenario
    }

    #[derive(Clone, Debug)]
    struct EntryYaml {
        hold: Option<(String, PathBuf)>,
    }

    impl YamlDecoder for EntryYaml {
        type Output = LedgerEntry;
        fn decode(&self, record: YamlRecord<'_>) -> Result<LedgerEntry, YamlDecodeError> {
            let entry: LedgerEntry = record.deserialize()?;
            if let Some((_, release)) = self
                .hold
                .as_ref()
                .filter(|(held, _)| *held == entry.entry_id)
            {
                tokio::task::block_in_place(|| {
                    while !release.exists() {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                });
            }
            Ok(entry)
        }
    }

    struct HoldAfterWrite {
        hold: Option<(usize, PathBuf)>,
    }

    impl MiddlewareFactory for HoldAfterWrite {
        fn label(&self) -> &'static str {
            "hold_after_write"
        }

        fn override_key(&self) -> MiddlewareOverrideKey {
            MiddlewareOverrideKey::of::<Self>(self.label())
        }

        fn declaration(&self) -> MiddlewareDeclaration {
            MiddlewareDeclaration::control(self.label(), vec![MiddlewareSurfaceKind::Effect])
        }

        fn materialize(
            &self,
            request: MiddlewareAttachmentRequest<'_>,
            context: &MiddlewareMaterializationContext<'_>,
        ) -> MiddlewareFactoryResult<MiddlewareSurfaceAttachment> {
            validate_attachment_request(&self.declaration(), &request).map_err(|error| {
                MiddlewareFactoryError::materialization_failed(
                    self.label(),
                    &context.config.name,
                    error,
                )
            })?;
            Ok(MiddlewareSurfaceAttachment::effect(Arc::new(
                HoldAfterWritePolicy {
                    hold: self.hold.clone(),
                    writes: AtomicUsize::new(0),
                },
            )))
        }
    }

    struct HoldAfterWritePolicy {
        hold: Option<(usize, PathBuf)>,
        writes: AtomicUsize,
    }

    #[async_trait]
    impl EffectPolicy for HoldAfterWritePolicy {
        fn label(&self) -> &'static str {
            "hold_after_write"
        }

        async fn admit(&self, _context: &mut MiddlewareContext) -> PolicyAdmission {
            PolicyAdmission::Admit
        }

        fn observe(&self, _attempt: &EffectAttemptOutcome<'_>, _context: &mut MiddlewareContext) {
            let write = self.writes.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some((_, release)) = self.hold.as_ref().filter(|(ordinal, _)| *ordinal == write)
            {
                tokio::task::block_in_place(|| {
                    while !release.exists() {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                });
            }
        }
    }

    fn entries_source(path: PathBuf, hold: Option<(String, PathBuf)>) -> YamlSource<EntryYaml> {
        YamlSource::builder(EntryYaml { hold })
            .path(path)
            .selection(YamlSelection::SequenceAt("/entries".into()))
            .batch_size(1)
            .build()
            .expect("the entry channel is configured")
    }

    fn write_hold(scenario: &Scenario, hold: Option<Hold>) -> HoldAfterWrite {
        HoldAfterWrite {
            hold: match hold {
                Some(Hold::RegisterWrite(write)) => Some((write, scenario.release())),
                _ => None,
            },
        }
    }

    fn register_parts(
        scenario: &Scenario,
        hold: Option<Hold>,
    ) -> (CsvSink<EntryRow>, HoldAfterWrite) {
        let register_csv = CsvSink::builder(EntryRow)
            .path(register_file(scenario))
            .build()
            .expect("the register is configured");
        (register_csv, write_hold(scenario, hold))
    }

    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    struct EntryTotal {
        entries: u64,
    }
    impl TypedPayload for EntryTotal {
        const EVENT_TYPE: &'static str = "durable_contract.csv_register.total";
    }

    #[derive(Clone, Debug)]
    struct TotalRow;
    impl CsvProjection for TotalRow {
        type Input = EntryTotal;
        type Row = EntryTotal;
        fn project(&self, total: EntryTotal) -> Result<EntryTotal, HandlerError> {
            Ok(total)
        }
    }

    #[derive(Clone, Debug)]
    struct CountEntries;
    impl Accumulator for CountEntries {
        type State = EntryTotal;
        type Input = LedgerEntry;
        type Output = EntryTotal;

        fn initial_state(&self) -> EntryTotal {
            EntryTotal::default()
        }

        fn accumulate(&self, total: &mut EntryTotal, _entry: LedgerEntry) {
            total.entries += 1;
        }

        fn outputs(&self, total: &EntryTotal) -> Vec<EntryTotal> {
            vec![total.clone()]
        }
    }

    pub(super) fn total_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let entries_input = entries_source(input(scenario), None);
        let total_csv = CsvSink::builder(TotalRow)
            .path(register_file(scenario))
            .build()
            .expect("the register is configured");
        let hold_after_write = write_hold(scenario, hold);
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let counter = StatefulWithEmission::new(CountEntries, OnEOF);
            Ok(flow! {
                name: "durable_execution_contract_csv_register_total",
                journals: disk_journals(journals),

                stages: {
                    entries = source!(LedgerEntry => entries_input);
                    totals = stateful!(LedgerEntry -> EntryTotal => counter);
                    register = sink!(EntryTotal with hold_after_write => total_csv);
                },

                topology: {
                    entries |> totals;
                    totals |> register;
                }
            })
        })
    }

    pub(super) fn fan_in_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let left_input = entries_source(side_input(scenario, "left"), None);
        let right_input = entries_source(side_input(scenario, "right"), None);
        let (register_csv, hold_after_write) = register_parts(scenario, hold);
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_csv_register_fan_in",
                journals: disk_journals(journals),

                stages: {
                    left = source!(LedgerEntry => left_input);
                    right = source!(LedgerEntry => right_input);
                    register = sink!(LedgerEntry with hold_after_write => register_csv);
                },

                topology: {
                    left |> register;
                    right |> register;
                }
            })
        })
    }

    pub(super) fn build_flow(scenario: &Scenario, hold: Option<Hold>) -> FlowDefinition {
        let entry_hold = match &hold {
            Some(Hold::Entry(entry)) => Some((entry.clone(), scenario.release())),
            _ => None,
        };
        let entries_input = entries_source(input(scenario), entry_hold);
        let (register_csv, hold_after_write) = register_parts(scenario, hold);
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_csv_register",
                journals: disk_journals(journals),

                stages: {
                    entries = source!(LedgerEntry => entries_input);
                    register = sink!(LedgerEntry with hold_after_write => register_csv);
                },

                topology: {
                    entries |> register;
                }
            })
        })
    }

    const ORDERS: [&str; 4] = ["O-1", "O-2", "O-3", "O-4"];

    #[derive(Clone, Debug)]
    struct PaymentRow;
    impl CsvProjection for PaymentRow {
        type Input = PaymentAuthorized;
        type Row = Receipt;
        fn project(&self, payment: PaymentAuthorized) -> Result<Receipt, HandlerError> {
            Ok(Receipt {
                order_id: payment.order_id,
                authorization_id: payment.authorization_id,
            })
        }
    }

    #[obzenflow::command]
    #[derive(Clone, Debug)]
    struct Pay {
        #[port]
        gateway: Port<Gateway>,
        fix: bool,
    }

    #[async_trait]
    impl EffectfulTransformHandler for Pay {
        type Input = CustomerOrderPlaced;
        type Output = obzenflow::schema::outcome![PaymentAuthorized | PaymentDeclined];

        async fn process(
            &self,
            order: CustomerOrderPlaced,
            fx: &mut Effects<Self::Output, Self::AllowedEffects>,
        ) -> Result<StageCompletion<Self::Output>, HandlerError> {
            fx.call(AuthorizationRequest {
                order: order.clone(),
            })
            .await
            .map_err(|error| HandlerError::Other(error.to_string()))?;
            if self.fix {
                fx.call(AuthorizationRequest { order })
                    .await
                    .map_err(|error| HandlerError::Other(error.to_string()))?;
            }
            Ok(fx.complete()?)
        }

        async fn drain(&mut self) -> Result<(), HandlerError> {
            Ok(())
        }
    }

    fn payment_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("orders.yaml")
    }

    fn fresh_payments(name: &str) -> Scenario {
        fresh_payment_graph(name, Graph::PaymentRegister)
    }

    fn fresh_payment_graph(name: &str, graph: Graph) -> Scenario {
        let scenario = Scenario::for_graph(name, graph);
        let orders: String = ORDERS
            .iter()
            .map(|order| order_yaml(order, "Web", "1000", "Valid"))
            .collect();
        std::fs::write(payment_input(&scenario), format!("orders:\n{orders}"))
            .expect("write the orders");
        scenario
    }

    pub(super) fn payment_flow(
        scenario: &Scenario,
        hold: Option<Hold>,
        fix: bool,
    ) -> FlowDefinition {
        let orders_input = orders(payment_input(scenario), "/orders");
        let pay = Pay {
            gateway: Port::to(Gateway {
                calls: CallLog::open(scenario.ledger()).expect("the gateway's call log opens"),
                hold: match &hold {
                    Some(Hold::Gateway(order)) => Some(order.clone()),
                    _ => None,
                },
                release: scenario.release(),
            }),
            fix,
        };
        let register_csv = CsvSink::builder(PaymentRow)
            .path(register_file(scenario))
            .build()
            .expect("the register is configured");
        let hold_after_write = HoldAfterWrite {
            hold: match hold {
                Some(Hold::RegisterWrite(write)) => Some((write, scenario.release())),
                _ => None,
            },
        };
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_payment_register",
                journals: disk_journals(journals),

                stages: {
                    orders = source!(CustomerOrderPlaced => orders_input);
                    authorize_payment = effectful_transform!(
                        CustomerOrderPlaced -> { PaymentAuthorized, PaymentDeclined } => pay
                    );
                    register = sink!(PaymentAuthorized with hold_after_write => register_csv);
                },

                topology: {
                    orders |> authorize_payment;
                    authorize_payment |> register;
                }
            })
        })
    }

    pub(super) fn receipts_flow(scenario: &Scenario, fix: bool) -> FlowDefinition {
        let orders_input = orders(payment_input(scenario), "/orders");
        let pay = Pay {
            gateway: Port::to(Gateway {
                calls: CallLog::open(scenario.ledger()).expect("the gateway's call log opens"),
                hold: None,
                release: scenario.release(),
            }),
            fix: false,
        };
        let register_csv = CsvSink::builder(PaymentRow)
            .path(register_file(scenario))
            .build()
            .expect("the register is configured");
        let request: fn(&PaymentAuthorized) -> Receipt =
            if fix { renamed_receipt } else { receipt_for };
        let receipt_file = perform(request).through(Port::to(ReceiptFile {
            path: scenario.receipts(),
        }));
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_payment_receipts",
                journals: disk_journals(journals),

                stages: {
                    orders = source!(CustomerOrderPlaced => orders_input);
                    authorize_payment = effectful_transform!(
                        CustomerOrderPlaced -> { PaymentAuthorized, PaymentDeclined } => pay
                    );
                    register = sink!(PaymentAuthorized => register_csv);
                    receipts = sink!(PaymentAuthorized => receipt_file);
                },

                topology: {
                    orders |> authorize_payment;
                    authorize_payment |> register;
                    authorize_payment |> receipts;
                }
            })
        })
    }

    fn payment_rows(orders: &[&str]) -> String {
        orders
            .iter()
            .fold("authorization_id,order_id\n".to_string(), |rows, order| {
                rows + &format!("AUTH-{order},{order}\n")
            })
    }

    fn gateway_calls(scenario: &Scenario) -> Vec<GatewayCall> {
        read_lines(&scenario.ledger())
    }

    fn decided(scenario: &Scenario) -> BTreeMap<String, usize> {
        let mut decided = BTreeMap::new();
        for call in gateway_calls(scenario) {
            if call.result == CallResult::Decided {
                *decided.entry(call.order_id().to_string()).or_default() += 1;
            }
        }
        decided
    }

    fn held_resume_config(scenario: &Scenario) -> Vec<String> {
        let path = scenario.root.join("held-resume.toml");
        std::fs::write(
            &path,
            format!(
                "[runtime]\nshutdown_timeout_secs = 1\n\n[runtime.sink_batches.flow]\nsize = 1\n\
                 max_wait_ms = 30000\n\n{ALLOW_REGISTER_REBUILD}"
            ),
        )
        .unwrap();
        vec!["--config".into(), path.display().to_string()]
    }

    const ALLOW_REGISTER_REBUILD: &str = "[runtime.stages.register]\nrebuild = \"allowed\"\n";

    fn allowed_register_config(scenario: &Scenario, size: usize) -> Vec<String> {
        let path = scenario.root.join(format!("allowed-register-{size}.toml"));
        std::fs::write(
            &path,
            format!(
                "[runtime.sink_batches.flow]\nsize = {size}\nmax_wait_ms = 30000\n\n\
                 {ALLOW_REGISTER_REBUILD}"
            ),
        )
        .unwrap();
        vec!["--config".into(), path.display().to_string()]
    }

    async fn kill_held_payment(scenario: &Scenario, size: usize, held: &str) -> PathBuf {
        let child = Child::spawn(
            scenario,
            sink_group_config(scenario, size),
            Some(Hold::Gateway(held.into())),
        );
        let killed = child.run().await;
        until(&killed, "held payment", |archive| {
            appended(archive) == 2
                && gateway_calls(scenario)
                    .iter()
                    .any(|call| call.order_id() == held)
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        killed
    }

    fn last_register_length(archive: &Archive) -> u64 {
        archive
            .rows("register", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) => {
                    match &record.outcome {
                        EffectOutcomePayload::Succeeded { output } => output["length"].as_u64(),
                        _ => None,
                    }
                }
                _ => None,
            })
            .last()
            .expect("the history records a register write")
    }

    fn appended(archive: &Archive) -> usize {
        archive
            .rows("register", RunJournalKind::Data)
            .filter(|row| settled_input(row).is_some())
            .count()
    }

    fn rows(entries: &[&str]) -> String {
        entries
            .iter()
            .fold("entry_id\n".to_string(), |rows, entry| rows + entry + "\n")
    }

    fn damage_files(scenario: &Scenario) -> Vec<PathBuf> {
        let mut files: Vec<PathBuf> = std::fs::read_dir(&scenario.root)
            .expect("read the scenario")
            .map(|entry| entry.expect("a scenario file").path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "damage")
            })
            .collect();
        files.sort();
        files
    }

    #[cfg(feature = "prometheus")]
    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_scrape_counts_delivered_calls() {
        use super::payment_demo::scraped::{parked, scrape_settled, series, served};
        let name = "register_rebuild_calls";
        let scenario = served(name, Graph::CsvRegister);
        write_entries(&input(&scenario), &ENTRIES);
        let unserved = Scenario {
            http: None,
            ..scenario.clone()
        };
        let recorded = Child::spawn(&unserved, Vec::new(), None).completed().await;
        let config = scenario.root.join("metered-rebuild.toml");
        std::fs::write(
            &config,
            format!(
                "[metrics]\nenabled = true\n\n[runtime.observability]\nexport_interval_ms = 200\n\n\
                 [runtime.sink_batches.flow]\nsize = 1\nmax_wait_ms = 30000\n\n\
                 {ALLOW_REGISTER_REBUILD}"
            ),
        )
        .unwrap();
        let mut args = rebuild(&recorded, &["register"]);
        args.extend(["--config".into(), config.display().to_string()]);
        let delivered = |scrape: &str| {
            series(
                scrape,
                "obzenflow_effect_calls_total",
                &["stage=\"register\"", "outcome=\"succeeded\""],
            )
        };

        let (_, scrape) = scrape_settled(
            Child::spawn(&scenario, parked(args), None),
            &scenario,
            name,
            delivered,
        )
        .await;

        assert_eq!(delivered(&scrape), Some(ENTRIES.len() as f64), "{scrape}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn grouped_register_interruption_recovers_rows() {
        let scenario = fresh("grouped_register");
        let file = || std::fs::read_to_string(register_file(&scenario)).unwrap_or_default();
        let config = sink_group_config(&scenario, 256);
        let held = rows(&ENTRIES);
        let child = Child::spawn(&scenario, config.clone(), Some(Hold::RegisterWrite(1)));
        let run = child.run().await;
        until(&run, "group write before records", |archive| {
            file() == held && appended(archive) == 0
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        assert_eq!(appended(&Archive::read(&run).await), 0);
        let resumed = Child::spawn(&scenario, [resume(&run), config].concat(), None)
            .completed()
            .await;
        assert_eq!(file(), held);
        let damage = damage_files(&scenario);
        assert_eq!(damage.len(), 1);
        assert_eq!(std::fs::read_to_string(&damage[0]).unwrap(), held);
        let archive = Archive::read(&resumed).await;
        let records: Vec<_> = archive
            .rows("register", RunJournalKind::Data)
            .filter(|r| settled_input(r).is_some())
            .collect();
        assert_eq!(records.len(), ENTRIES.len());
        let parents: BTreeSet<_> = records
            .iter()
            .map(|row| row.envelope.provenance.event.causality.parent_ids[0])
            .collect();
        assert_eq!(parents.len(), ENTRIES.len());
        let frames: BTreeSet<_> = records
            .iter()
            .map(|row| {
                row.envelope
                    .provenance
                    .journal
                    .journal_group_id
                    .as_deref()
                    .unwrap()
            })
            .collect();
        assert_eq!(frames.len(), 1);
        remove_input(&input(&scenario));
        let candidate = Child::spawn(
            &scenario,
            [replay(&resumed), sink_group_config(&scenario, 64)].concat(),
            None,
        )
        .completed()
        .await;
        assert_eq!(file(), held);
        assert_eq!(damage_files(&scenario), damage);
        let (code, report) = verify_exit(&resumed, &candidate);
        assert_eq!(code, Some(0), "{report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resumed_held_emission_counts_no_latency() {
        let name = "latency_resumed_held_emission";
        let scenario = Scenario::for_graph(name, Graph::CsvRegisterTotal);
        write_entries(&input(&scenario), &ENTRIES);
        let file = || std::fs::read_to_string(register_file(&scenario)).unwrap_or_default();
        let child = Child::spawn(&scenario, Vec::new(), Some(Hold::RegisterWrite(1)));
        let run = child.run().await;
        until(&run, name, |archive| {
            file().lines().count() == 2 && appended(archive) == 0
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let total = |archive: &Archive| {
            archive
                .rows("totals", RunJournalKind::Data)
                .find(|row| row.event_type() == EntryTotal::event_type_name())
                .expect("the accumulation emits its total")
                .authored()
        };
        let held = total(&Archive::read(&run).await);
        assert!(
            held.correlation_payload().is_some(),
            "the live emission starts a journey"
        );
        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        let resumed = Archive::read(&resumed).await;
        let recomputed = total(&resumed);
        assert_ne!(
            recomputed.id, held.id,
            "the resume computes the emission again"
        );
        assert!(recomputed.correlation_payload().is_none());
        assert_eq!(resumed.own_deliveries("register"), 1);
        assert_eq!(resumed.own_samples("register"), 0);
    }

    fn sorted_rows(content: &str) -> Vec<&str> {
        let mut rows: Vec<&str> = content.lines().skip(1).collect();
        rows.sort_unstable();
        rows
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn fan_in_group_interruption_recovers_rows() {
        let scenario = fresh_fan_in("fan_in_group");
        let file = || std::fs::read_to_string(register_file(&scenario)).unwrap_or_default();
        let config = sink_group_config(&scenario, ENTRIES.len());
        let child = Child::spawn(&scenario, config.clone(), Some(Hold::RegisterWrite(1)));
        let run = child.run().await;
        until(&run, "fan-in group write before records", |archive| {
            let written = file();
            written.ends_with('\n') && sorted_rows(&written) == ENTRIES && appended(archive) == 0
        })
        .await;
        let held = file();
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let killed = Archive::read(&run).await;
        assert_eq!(appended(&killed), 0);
        let resumed = Child::spawn(&scenario, [resume(&run), config].concat(), None)
            .completed()
            .await;
        assert_eq!(file(), held);
        let damage = damage_files(&scenario);
        assert_eq!(damage.len(), 1);
        assert_eq!(std::fs::read_to_string(&damage[0]).unwrap(), held);
        let archive = Archive::read(&resumed).await;
        let parents: BTreeSet<_> = archive
            .rows("register", RunJournalKind::Data)
            .filter(|row| settled_input(row).is_some())
            .map(|row| row.envelope.provenance.event.causality.parent_ids[0])
            .collect();
        assert_eq!(parents.len(), ENTRIES.len());
        let recorded = killed.decision_rows("register");
        let rows = archive.decision_rows("register");
        assert!(
            rows.iter().zip(&recorded).all(|(row, then)| row == then),
            "the resume's decision rows {rows:?} depart from {recorded:?}"
        );
        remove_input(&side_input(&scenario, "left"));
        remove_input(&side_input(&scenario, "right"));
        let candidate = Child::spawn(
            &scenario,
            [replay(&resumed), sink_group_config(&scenario, 64)].concat(),
            None,
        )
        .completed()
        .await;
        assert_eq!(file(), held);
        assert_eq!(damage_files(&scenario), damage);
        let (code, report) = verify_exit(&resumed, &candidate);
        assert_eq!(code, Some(0), "{report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn group_size_change_replay_matches() {
        let scenario = fresh("group_size_change");
        let baseline = Child::spawn(&scenario, sink_group_config(&scenario, 2), None)
            .completed()
            .await;
        let archive = Archive::read(&baseline).await;
        let mut frames = BTreeMap::new();
        for row in archive
            .rows("register", RunJournalKind::Data)
            .filter(|r| settled_input(r).is_some())
        {
            let frame = row
                .envelope
                .provenance
                .journal
                .journal_group_id
                .as_ref()
                .unwrap();
            *frames.entry(frame).or_insert(0) += 1;
        }
        assert_eq!(frames.values().copied().collect::<Vec<_>>(), [2, 2]);
        let file = register_file(&scenario);
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
        std::fs::rename(&file, scenario.root.join("live.csv")).unwrap();
        remove_input(&input(&scenario));
        let candidate = Child::spawn(
            &scenario,
            [replay(&baseline), sink_group_config(&scenario, 64)].concat(),
            None,
        )
        .completed()
        .await;
        let (code, report) = verify_exit(&baseline, &candidate);
        assert_eq!(code, Some(0), "{report}");
        assert!(!file.exists());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn csv_register_resume_sets_tail_aside() {
        check_register_cut("csv_register", 3).await;
    }

    async fn refuse_changed_register(name: &str) -> (Scenario, PathBuf) {
        let scenario = fresh(name);
        let file = register_file(&scenario);
        let child = Child::spawn(
            &scenario,
            sink_group_config(&scenario, 1),
            Some(Hold::RegisterWrite(3)),
        );
        let run = child.run().await;
        let held = rows(&ENTRIES[..3]);
        until(&run, name, |archive| {
            appended(archive) == 2 && std::fs::read_to_string(&file).unwrap_or_default() == held
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let changed = held.replace("R-01", "X-01");
        std::fs::write(&file, &changed).unwrap();

        let child = Child::spawn(
            &scenario,
            [resume(&run), sink_group_config(&scenario, 4)].concat(),
            None,
        );
        let refused = child.run().await;
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        assert_eq!(std::fs::read_to_string(&file).unwrap(), changed);
        let output = read_log(&log);
        let remedy = output
            .lines()
            .find(|line| line.starts_with("To continue this run, make the build"))
            .unwrap_or_else(|| panic!("missing recovery instructions: {output}"));
        assert!(
            remedy.contains(&flow_id(&run)) && remedy.ends_with(&format!("{}.", flow_id(&refused))),
            "{remedy}"
        );
        (scenario, refused)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn changed_register_stops_resume() {
        let (_, refused) = refuse_changed_register("changed_register").await;
        let archive = Archive::read(&refused).await;
        let records: Vec<_> = archive
            .rows("register", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) => Some(record),
                _ => None,
            })
            .collect();
        assert_eq!(records.len(), 2);
        assert!(records
            .iter()
            .all(|record| matches!(record.outcome, EffectOutcomePayload::Succeeded { .. })));
        let errors: Vec<_> = archive.rows("register", RunJournalKind::Error).collect();
        let fatal = errors
            .iter()
            .find_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageFatalRecorded(fatal)) => Some(fatal),
                _ => None,
            })
            .expect("register refusal in the error journal");
        assert_eq!(
            fatal.reason,
            obzenflow_core::event::StageFatalReason::DestinationChanged
        );
        assert_eq!(fatal.input_position, Some(3));
        assert!(errors
            .iter()
            .all(|row| row.event_type() != "runtime.stage.processing_failed"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn restored_register_resume_completes() {
        let (scenario, refused) = refuse_changed_register("restored_register").await;
        let file = register_file(&scenario);
        std::fs::write(&file, rows(&ENTRIES[..2])).unwrap();
        let resumed = Child::spawn(&scenario, resume(&refused), None)
            .completed()
            .await;
        assert_eq!(std::fs::read_to_string(file).unwrap(), rows(&ENTRIES));
        assert_eq!(appended(&Archive::read(&resumed).await), ENTRIES.len());
    }

    fn run_files(run: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        std::fs::read_dir(run)
            .expect("read the run directory")
            .map(|entry| entry.expect("the run directory lists a file").path())
            .filter(|path| path.is_file())
            .map(|path| {
                let bytes = std::fs::read(&path).expect("read a run file");
                (path, bytes)
            })
            .collect()
    }

    async fn refuse_removed_register(scenario: &Scenario) -> (PathBuf, PathBuf) {
        let file = register_file(scenario);
        let child = Child::spawn(
            scenario,
            sink_group_config(scenario, 1),
            Some(Hold::RegisterWrite(3)),
        );
        let killed = child.run().await;
        until(&killed, "removed register", |archive| {
            appended(archive) == 2
                && std::fs::read_to_string(&file).unwrap_or_default() == rows(&ENTRIES[..3])
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        std::fs::remove_file(&file).unwrap();
        let child = Child::spawn(
            scenario,
            [resume(&killed), allowed_register_config(scenario, 4)].concat(),
            None,
        );
        let refused = child.run().await;
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        let output = read_log(&log);
        let remedy = output
            .lines()
            .find(|line| line.starts_with("To continue this run, make the build"))
            .unwrap_or_else(|| panic!("the output contains no recovery line: {output}"));
        assert!(
            remedy.contains(&format!(
                " To restore the destination of register, you can also start the flow with \
                 --rebuild-from {} --stage register. Then add --resume-from {}.",
                refused.display(),
                refused.display()
            )),
            "the footer contains the restore and the rebuild with no flag: {remedy}"
        );
        assert!(!remedy.contains("--allow-incomplete-archive"), "{remedy}");
        (killed, refused)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuilt_register_resume_completes() {
        let scenario = fresh_payments("rebuilt_register");
        let file = register_file(&scenario);
        let held = ORDERS[3];
        let killed = kill_held_payment(&scenario, 2, held).await;
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS[..2])
        );
        std::fs::remove_file(&file).unwrap();
        let child = Child::spawn(
            &scenario,
            [resume(&killed), held_resume_config(&scenario)].concat(),
            Some(Hold::Gateway(held.into())),
        );
        let refused = child.run().await;
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        let output = read_log(&log);
        let remedy = output
            .lines()
            .find(|line| line.starts_with("To continue this run, make the build"))
            .unwrap_or_else(|| panic!("the output contains no recovery line: {output}"));
        assert!(
            remedy.contains(&format!(
                " To restore the destination of register, you can also start the flow with \
                 --rebuild-from {} --stage register. Then add --resume-from {}.",
                refused.display(),
                refused.display()
            )),
            "the footer contains the restore and the rebuild with no flag: {remedy}"
        );
        assert!(!remedy.contains("--allow-incomplete-archive"), "{remedy}");

        let recorded_files = [run_files(&killed), run_files(&refused)];
        let calls = gateway_calls(&scenario).len();
        let child = Child::spawn(
            &scenario,
            [
                rebuild(&refused, &["register"]),
                allowed_register_config(&scenario, 4),
            ]
            .concat(),
            None,
        );
        let rebuilt = child.run().await;
        let log = child.log.clone();
        assert!(child.exit().await.success(), "{}", log_tail(&log));
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS[..2]),
            "the rebuild writes the history's two recorded rows"
        );
        assert_eq!(
            gateway_calls(&scenario).len(),
            calls,
            "the rebuild makes no payment"
        );
        let archive = Archive::read(&rebuilt).await;
        assert_eq!(archive.status(), "cancelled (recording_ended)");
        assert!(
            archive.sinks_caught_up_follows("register"),
            "sinks_caught_up follows the last register write that the held register made"
        );
        assert_eq!(
            archive
                .facts::<PaymentAuthorized>("authorize_payment")
                .count(),
            3
        );
        assert_eq!(
            archive.eof("authorize_payment"),
            Some(EofKind::Truncated),
            "the held payment stage ends its output with a truncated end"
        );
        let manifest = archive.manifest();
        assert_eq!(
            manifest["recorded_flow_id"],
            Archive::read(&killed).await.manifest()["recorded_flow_id"],
            "the rebuild makes its identities in the namespace of the recorded run"
        );
        assert_eq!(
            manifest["rebuild"]["stages"],
            serde_json::json!(["register"])
        );
        assert_eq!(
            [run_files(&killed), run_files(&refused)],
            recorded_files,
            "the rebuild writes nothing to the recorded runs"
        );
        let output = read_log(&log);
        assert!(
            output.contains(
                "The rebuild made 2 successful calls to the system of register again. Each call \
                 had the recorded request hash and got the recorded reply."
            ),
            "{output}"
        );

        let resumed = Child::spawn(&scenario, resume(&refused), None)
            .completed()
            .await;
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS)
        );
        let check = verify_call_logs(
            &[killed.clone(), refused.clone(), rebuilt.clone(), resumed],
            &[scenario.ledger()],
        )
        .expect("the lineage check runs");
        let CallLogCheck::Judged { logs, .. } = &check else {
            panic!("the four runs name one lineage: {check:?}");
        };
        assert_eq!(
            logs[0].verdict,
            CallLogVerdict::Passed,
            "the rebuild makes no call to the gateway: {logs:?}"
        );
        assert!(
            damage_files(&scenario).is_empty(),
            "the rebuild and the resume move no bytes into a damage file"
        );
        assert_eq!(
            decided(&scenario),
            ORDERS
                .iter()
                .map(|order| (order.to_string(), 1))
                .collect::<BTreeMap<_, _>>(),
            "the gateway authorizes each payment once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_torn_resume_matches_history_prefix() {
        let scenario = fresh_payments("torn_rebuild");
        let file = register_file(&scenario);
        let held = ORDERS[2];
        let killed = kill_held_payment(&scenario, 1, held).await;
        let recorded = std::fs::read(&file).unwrap();
        assert_eq!(
            recorded.len() as u64,
            last_register_length(&Archive::read(&killed).await)
        );
        let child = Child::spawn_with(&scenario, resume(&killed), None, true);
        let torn = child.run().await;
        assert!(!child.exit().await.success());
        let torn_archive = Archive::read(&torn).await;
        assert!(
            torn_archive.status().starts_with("failed"),
            "{}",
            torn_archive.status()
        );
        assert!(
            !torn_archive.reconstruction_completed(),
            "the resume stops during its catch-up"
        );
        std::fs::remove_file(&file).unwrap();
        let rebuilt = Child::spawn(
            &scenario,
            [
                rebuild(&torn, &["register"]),
                allowed_register_config(&scenario, 1),
            ]
            .concat(),
            None,
        )
        .completed()
        .await;
        assert_eq!(
            std::fs::read(&file).unwrap(),
            recorded,
            "the register file contains the bytes of the last write that the history recorded"
        );
        assert_eq!(
            Archive::read(&rebuilt).await.status(),
            "cancelled (recording_ended)"
        );
        Child::spawn(&scenario, resume(&torn), None)
            .completed()
            .await;
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS)
        );
        assert!(
            damage_files(&scenario).is_empty(),
            "the resume finds the recorded length and SHA-256"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_held_upstream_short_sink_fails() {
        let scenario = fresh_payments("held_upstream");
        let file = register_file(&scenario);
        let killed = kill_held_payment(&scenario, 1, ORDERS[2]).await;
        std::fs::remove_file(&file).unwrap();
        let calls = gateway_calls(&scenario).len();
        let child = Child::spawn_with(
            &scenario,
            [
                rebuild(&killed, &["register"]),
                allowed_register_config(&scenario, 1),
            ]
            .concat(),
            None,
            true,
        );
        let rebuilt = child.run().await;
        let log = child.log.clone();
        assert!(
            !child.exit().await.success(),
            "the rebuild stops without a signal from the test"
        );
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS[..1]),
            "the register makes again only the call of the input before the held input"
        );
        assert_eq!(gateway_calls(&scenario).len(), calls);
        let archive = Archive::read(&rebuilt).await;
        assert_eq!(
            archive
                .facts::<PaymentAuthorized>("authorize_payment")
                .count(),
            1
        );
        assert_eq!(archive.eof("authorize_payment"), Some(EofKind::Truncated));
        assert!(
            archive.status().starts_with("failed"),
            "{}",
            archive.status()
        );
        let fatal = archive
            .rows("register", RunJournalKind::Error)
            .find_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageFatalRecorded(fatal)) => {
                    Some(fatal.reason)
                }
                _ => None,
            });
        assert_eq!(
            fatal,
            Some(obzenflow_core::event::StageFatalReason::UnusedEffectHistory),
            "{}",
            log_tail(&log)
        );
        let output = read_log(&log);
        assert!(
            output.contains(
                "The rebuild made 1 successful call to the system of register again before it \
                 stopped."
            ),
            "{}",
            log_tail(&log)
        );
        assert!(!output.contains("contains only"), "{}", log_tail(&log));
    }

    async fn sigterm_after_held_payment(
        scenario: &Scenario,
        killed: &Path,
        fix: bool,
    ) -> (PathBuf, PathBuf, ExitStatus) {
        let child = Child::spawn_with(
            scenario,
            [
                rebuild(killed, &["register"]),
                allowed_register_config(scenario, 1),
            ]
            .concat(),
            Some(Hold::RegisterWrite(1)),
            fix,
        );
        let rebuilt = child.run().await;
        until(&rebuilt, "held payment", |archive| {
            archive.eof("authorize_payment") == Some(EofKind::Truncated)
        })
        .await;
        child.signal(Signal::Term);
        std::fs::write(scenario.release(), b"").unwrap();
        let log = child.log.clone();
        let status = child.exit().await;
        (rebuilt, log, status)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_held_upstream_stop_fails() {
        let scenario = fresh_payments("held_upstream_stop");
        let killed = kill_held_payment(&scenario, 1, ORDERS[2]).await;
        std::fs::remove_file(register_file(&scenario)).unwrap();
        let (rebuilt, log, status) = sigterm_after_held_payment(&scenario, &killed, true).await;
        assert!(!status.success(), "{}", log_tail(&log));
        let archive = Archive::read(&rebuilt).await;
        assert!(
            archive.status().starts_with("failed"),
            "{}",
            archive.status()
        );
        let fatal = archive
            .rows("register", RunJournalKind::Error)
            .find_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageFatalRecorded(fatal)) => {
                    Some(fatal.reason)
                }
                _ => None,
            });
        assert_eq!(
            fatal,
            Some(obzenflow_core::event::StageFatalReason::UnusedEffectHistory),
            "{}",
            log_tail(&log)
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_sigterm_after_hold_prints_reached() {
        let scenario = fresh_payments("sigterm_after_hold");
        let file = register_file(&scenario);
        let killed = kill_held_payment(&scenario, 1, ORDERS[2]).await;
        std::fs::remove_file(&file).unwrap();
        let (rebuilt, log, status) = sigterm_after_held_payment(&scenario, &killed, false).await;
        assert!(status.success(), "{}", log_tail(&log));
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            payment_rows(&ORDERS[..2])
        );
        let archive = Archive::read(&rebuilt).await;
        assert_eq!(archive.status(), "cancelled (recording_ended)");
        assert!(
            archive.sinks_caught_up_follows("register"),
            "sinks_caught_up follows the last register write before the register caught up"
        );
        let output = read_log(&log);
        assert!(
            output.contains(&format!(
                "durable_execution_contract_payment_register reached the last recorded outcome \
                 of register (rebuild from {}).",
                killed.display()
            )),
            "{output}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_sigterm_prints_stopped_footer() {
        let scenario = fresh("rebuild_sigterm");
        let file = register_file(&scenario);
        let config = scenario.root.join("rebuild.toml");
        std::fs::write(
            &config,
            format!(
                "[runtime.sink_batches.flow]\nsize = 1\nmax_wait_ms = 30000\n\n\
                 {ALLOW_REGISTER_REBUILD}"
            ),
        )
        .unwrap();
        let recorded = Child::spawn(&scenario, config_args(&config), None)
            .completed()
            .await;
        std::fs::remove_file(&file).unwrap();
        let child = Child::spawn(
            &scenario,
            [rebuild(&recorded, &["register"]), config_args(&config)].concat(),
            Some(Hold::Entry(ENTRIES[1].into())),
        );
        let rebuilt = child.run().await;
        until(&rebuilt, "first rebuilt row", |_| {
            std::fs::read_to_string(&file).unwrap_or_default() == rows(&ENTRIES[..1])
        })
        .await;
        child.signal(Signal::Term);
        until(&rebuilt, "stop admission", |archive| {
            archive.system().any(|payload| {
                matches!(
                    payload,
                    SystemPayload::PipelineLifecycle(PipelineLifecycleEvent::StopAdmitted { .. })
                )
            })
        })
        .await;
        std::fs::write(scenario.release(), b"").unwrap();
        let log = child.log.clone();
        assert!(child.exit().await.success(), "{}", log_tail(&log));
        let archive = Archive::read(&rebuilt).await;
        assert_eq!(archive.status(), "completed");
        assert_eq!(archive.eof("entries"), Some(EofKind::Truncated));
        assert!(appended(&archive) < ENTRIES.len());
        let output = read_log(&log);
        assert!(
            output.contains(&format!(
                "durable_execution_contract_csv_register stopped (rebuild from {}).",
                recorded.display()
            )),
            "{output}"
        );
        assert!(output.contains("before it stopped."), "{output}");
        assert!(
            !output.contains("reached the last recorded outcome"),
            "{output}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn changed_register_rebuild_keeps_bytes() {
        let (scenario, refused) = refuse_changed_register("changed_register_rebuild").await;
        let file = register_file(&scenario);
        let changed = std::fs::read_to_string(&file).unwrap();
        Child::spawn(
            &scenario,
            [
                rebuild(&refused, &["register"]),
                allowed_register_config(&scenario, 4),
            ]
            .concat(),
            None,
        )
        .completed()
        .await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES[..2]));
        let damage = PathBuf::from(format!("{}.0.damage", file.display()));
        assert_eq!(
            damage_files(&scenario).as_slice(),
            std::slice::from_ref(&damage)
        );
        assert_eq!(std::fs::read_to_string(&damage).unwrap(), changed);
        Child::spawn(&scenario, resume(&refused), None)
            .completed()
            .await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
        assert_eq!(
            damage_files(&scenario),
            [damage],
            "the resume moves no bytes into a damage file"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_run_resume_continues_head() {
        let scenario = fresh("rebuild_run_resume");
        let file = register_file(&scenario);
        let (_, refused) = refuse_removed_register(&scenario).await;
        let rebuilt = Child::spawn(
            &scenario,
            [
                rebuild(&refused, &["register"]),
                allowed_register_config(&scenario, 4),
            ]
            .concat(),
            None,
        )
        .completed()
        .await;
        let child = Child::spawn(&scenario, resume(&rebuilt), None);
        let resumed = child.run().await;
        let log = child.log.clone();
        assert!(child.exit().await.success(), "{}", log_tail(&log));
        let output = read_log(&log);
        let refused = std::fs::canonicalize(&refused).unwrap();
        let rebuilt = std::fs::canonicalize(&rebuilt).unwrap();
        assert!(
            output.contains(&format!(
                "This resume continues {}, the run that {} read.",
                refused.display(),
                rebuilt.display()
            )),
            "{output}"
        );
        assert_eq!(
            Archive::read(&resumed).await.manifest()["resume"]["resumed_from"],
            serde_json::json!(refused.display().to_string())
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replayed_rebuild_rejection_verifies_matched() {
        let scenario = fresh_payment_graph("replayed_rebuild_rejection", Graph::PaymentReceipts);
        let recorded = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let rebuilt = Child::spawn_with(
            &scenario,
            [
                rebuild(&recorded, &["register"]),
                allowed_register_config(&scenario, 1),
            ]
            .concat(),
            None,
            true,
        )
        .completed()
        .await;
        let rejections = Archive::read(&rebuilt)
            .await
            .rows("receipts", RunJournalKind::Data)
            .filter(|row| {
                matches!(
                    &row.payload,
                    ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                        if matches!(
                            &record.outcome,
                            EffectOutcomePayload::Failed { cause: Some(cause), .. }
                                if cause.code.as_str() == "request_differs"
                        )
                )
            })
            .count();
        assert_eq!(rejections, ORDERS.len());
        remove_input(&payment_input(&scenario));
        let replayed = Child::spawn_with(&scenario, replay(&rebuilt), None, true)
            .completed()
            .await;
        let (code, report) = verify_exit(&rebuilt, &replayed);
        assert_eq!(code, Some(0), "{report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resume_during_rebuild_refused() {
        let scenario = fresh("resume_during_rebuild");
        let file = register_file(&scenario);
        let (_, refused) = refuse_removed_register(&scenario).await;
        let rebuild_child = Child::spawn(
            &scenario,
            [
                rebuild(&refused, &["register"]),
                allowed_register_config(&scenario, 1),
            ]
            .concat(),
            Some(Hold::RegisterWrite(1)),
        );
        let rebuilt = rebuild_child.run().await;
        until(&rebuilt, "first rebuilt row", |_| {
            std::fs::read_to_string(&file).unwrap_or_default() == rows(&ENTRIES[..1])
        })
        .await;

        let runs = scenario.runs();
        let child = Child::spawn(&scenario, resume(&refused), None);
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        assert_eq!(
            scenario.runs(),
            runs,
            "the refusal creates no run directory"
        );
        let head = std::fs::canonicalize(&refused).unwrap();
        let output = read_log(&log);
        assert!(
            output.contains(&format!(
                "ObzenFlow cannot resume {0}, because a rebuild of {0} still runs.\nWait until the \
                 rebuild stops. Then resume {0} again.",
                head.display()
            )),
            "{output}"
        );
        assert_eq!(
            std::fs::read_to_string(&file).unwrap(),
            rows(&ENTRIES[..1]),
            "the refused resume leaves the register file as the rebuild wrote it"
        );

        std::fs::write(scenario.release(), b"").unwrap();
        let rebuild_log = rebuild_child.log.clone();
        assert!(
            rebuild_child.exit().await.success(),
            "{}",
            log_tail(&rebuild_log)
        );
        Child::spawn(&scenario, resume(&refused), None)
            .completed()
            .await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
        assert!(damage_files(&scenario).is_empty());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rebuild_continued_run_refused() {
        let scenario = fresh("rebuild_continued");
        let file = register_file(&scenario);
        let child = Child::spawn(
            &scenario,
            sink_group_config(&scenario, 1),
            Some(Hold::RegisterWrite(3)),
        );
        let killed = child.run().await;
        until(&killed, "continued run", |archive| appended(archive) == 2).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let head = Child::spawn(&scenario, resume(&killed), None)
            .completed()
            .await;
        std::fs::remove_file(&file).unwrap();
        let runs = scenario.runs();
        let child = Child::spawn(
            &scenario,
            [
                rebuild(&killed, &["register"]),
                allowed_register_config(&scenario, 4),
            ]
            .concat(),
            None,
        );
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        assert_eq!(
            scenario.runs(),
            runs,
            "the refusal creates no run directory"
        );
        let output = read_log(&log);
        let killed_dir = std::fs::canonicalize(&killed).unwrap();
        let head_dir = std::fs::canonicalize(&head).unwrap();
        assert!(
            output.contains(&format!(
                "ObzenFlow cannot rebuild from {}, because another run resumed it. {} is the head \
                 of this history.\nRebuild from {} instead.",
                killed_dir.display(),
                head_dir.display(),
                head_dir.display()
            )),
            "{output}"
        );
        assert!(
            !file.exists(),
            "a refused rebuild does not write the register file"
        );
        assert_eq!(
            inspected_verdict(&inspected(&killed), "rebuild:"),
            format!(
                "ObzenFlow cannot rebuild from {}, because another run resumed it. {} is the head \
                 of this history.\nRebuild from {} instead.",
                killed_dir.display(),
                head_dir.display(),
                head_dir.display()
            ),
            "inspect prints the refusal that the flow binary prints"
        );
        Child::spawn(
            &scenario,
            [
                rebuild(&head, &["register"]),
                allowed_register_config(&scenario, 4),
            ]
            .concat(),
            None,
        )
        .completed()
        .await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn held_register_resume_omits_restore_remedy() {
        let scenario = fresh("held_register");
        let file = register_file(&scenario);
        let child = Child::spawn(
            &scenario,
            sink_group_config(&scenario, 1),
            Some(Hold::RegisterWrite(3)),
        );
        let killed = child.run().await;
        until(&killed, "held register", |archive| appended(archive) == 2).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success());
        let held = std::fs::read(&file).unwrap();
        let lock = std::fs::File::open(&file).unwrap();
        lock.try_lock().expect("the test locks the register file");
        let child = Child::spawn(&scenario, resume(&killed), None);
        let refused = child.run().await;
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        assert_eq!(
            std::fs::read(&file).unwrap(),
            held,
            "a locked file keeps its bytes"
        );
        let output = read_log(&log);
        assert!(
            output.contains("Another CSV sink or another run writes"),
            "{output}"
        );
        assert!(
            output.contains(
                "To continue this run, remove the cause of the failure. Then add --resume-from"
            ),
            "{output}"
        );
        assert!(!output.contains("restore what"), "{output}");
        assert!(!output.contains("--rebuild-from"), "{output}");
        let fatal = Archive::read(&refused)
            .await
            .rows("register", RunJournalKind::Error)
            .find_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::StageFatalRecorded(fatal)) => {
                    Some(fatal.reason)
                }
                _ => None,
            });
        assert_eq!(
            fatal,
            Some(obzenflow_core::event::StageFatalReason::DestinationUnwritable)
        );
        drop(lock);
        let child = Child::spawn(&scenario, resume(&refused), None);
        let log = child.log.clone();
        let resumed = child.completed().await;
        assert!(
            read_log(&log).contains("which failed. If the cause of that failure is still present"),
            "the resume of a failed run prints the warning"
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
        assert_eq!(appended(&Archive::read(&resumed).await), ENTRIES.len());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unopenable_register_resume_holds_every_row() {
        let scenario = fresh("unopenable_register");
        let file = register_file(&scenario);
        std::fs::create_dir_all(&file).unwrap();
        let child = Child::spawn(&scenario, sink_group_config(&scenario, 1), None);
        let failed = child.run().await;
        let log = child.log.clone();
        assert!(!child.exit().await.success());
        let output = read_log(&log);
        assert!(output.contains("The CSV sink cannot open"), "{output}");
        assert!(
            output.contains(
                "To continue this run, remove the cause of the failure. Then add --resume-from"
            ),
            "{output}"
        );
        let archive = Archive::read(&failed).await;
        assert_eq!(appended(&archive), 0, "the register records no outcome");
        assert!(archive
            .rows("register", RunJournalKind::Error)
            .all(|row| row.event_type() != "runtime.stage.processing_failed"));
        std::fs::remove_dir(&file).unwrap();
        let resumed = Child::spawn(&scenario, resume(&failed), None)
            .completed()
            .await;
        assert_eq!(std::fs::read_to_string(&file).unwrap(), rows(&ENTRIES));
        assert_eq!(appended(&Archive::read(&resumed).await), ENTRIES.len());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn csv_first_write_preserves_tail() {
        check_register_cut("csv_register_first", 1).await;
    }

    async fn check_register_cut(name: &str, held_write: usize) {
        let scenario = fresh(name);
        let file = || std::fs::read_to_string(register_file(&scenario)).unwrap_or_default();
        let held = rows(&ENTRIES[..held_write]);
        let child = Child::spawn(
            &scenario,
            sink_group_config(&scenario, 1),
            Some(Hold::RegisterWrite(held_write)),
        );
        let run = child.run().await;
        until(&run, name, |archive| {
            appended(archive) == held_write - 1 && file() == held
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        assert_eq!(
            file(),
            held,
            "{name}: the held row is written and unrecorded"
        );

        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        let written = file();
        assert_eq!(
            written,
            rows(&ENTRIES),
            "{name}: the register holds each row once"
        );
        let recorded = if held_write == 1 {
            String::new()
        } else {
            rows(&ENTRIES[..held_write - 1])
        };
        let damage = PathBuf::from(format!(
            "{}.{}.damage",
            register_file(&scenario).display(),
            recorded.len()
        ));
        assert_eq!(
            damage_files(&scenario).as_slice(),
            std::slice::from_ref(&damage)
        );
        assert_eq!(
            std::fs::read_to_string(&damage).expect("read the cut tail"),
            &held[recorded.len()..],
            "{name}: the cut tail moved into its inert file"
        );
        assert_eq!(appended(&Archive::read(&resumed).await), ENTRIES.len());

        remove_input(&input(&scenario));
        let replayed = Child::spawn(&scenario, replay(&resumed), None)
            .completed()
            .await;
        assert_eq!(
            file(),
            written,
            "{name}: the replay leaves the register untouched"
        );
        assert_eq!(damage_files(&scenario), [damage]);
        let (code, report) = verify_exit(&resumed, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }
}

mod source_ports {
    use super::*;
    use obzenflow::application::{ApplicationError, FlowApplicationBuilder};
    use obzenflow::effects::EffectPortResolutionError;
    use obzenflow::middleware::rate_limit;
    use obzenflow::stages::sources::{
        CsvDecoder, CsvSource, SourceDiagnosticReason, SourceError, SourceRead,
        TypedFiniteSourceHandler, ValuesSource,
    };
    use obzenflow::systems::file::CsvFileSystem;
    use obzenflow_core::event::payloads::effect_payload::CallKind;
    use support_sla_demo::Ticket;

    const TICKS: u64 = 4;
    const HELD: u64 = 2;
    const ROWS: u64 = 6;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Tick {
        n: u64,
    }
    impl TypedPayload for Tick {
        const EVENT_TYPE: &'static str = "durable_contract.source_ports.tick";
    }

    fn ticks(archive: &Archive, stage: &str) -> Vec<u64> {
        archive
            .facts::<Tick>(stage)
            .map(|(_, tick)| tick.n)
            .collect()
    }

    fn noted(scenario: &Scenario, what: &str) -> usize {
        read_lines::<u64>(&scenario.root.join(format!("{what}.jsonl"))).len()
    }

    fn note(root: &Path, what: &str, n: u64) -> Result<(), SourceError> {
        append_line(&root.join(format!("{what}.jsonl")), &n)
            .map_err(|_| SourceError::Other(SourceDiagnosticReason::Unclassified.into()))
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct NextTick(u64);

    #[obzenflow::port]
    #[async_trait::async_trait]
    trait TickInput {
        #[query(type = "durable_contract.source_ports.ticks.read")]
        async fn read(
            &self,
            from: &NextTick,
            ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Tick, NextTick>, obzenflow::queries::QueryError>;
    }

    struct CountedTicks {
        root: PathBuf,
    }

    #[async_trait::async_trait]
    impl TickInput for CountedTicks {
        async fn read(
            &self,
            from: &NextTick,
            _ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Tick, NextTick>, obzenflow::queries::QueryError> {
            note(&self.root, "polls", from.0 + 1).map_err(|_| {
                obzenflow::queries::QueryError::terminal(
                    obzenflow::queries::SourcePollErrorKind::Validation,
                    obzenflow::queries::SourceDiagnosticReason::InvalidValue,
                )
            })?;
            if from.0 >= TICKS {
                return Ok(FiniteRead::EndOfInput);
            }
            Ok(FiniteRead::Batch {
                records: vec![Tick { n: from.0 + 1 }],
                next: NextTick(from.0 + 1),
            })
        }
    }

    struct CountedSource(Port<dyn TickInput>);

    impl TypedFiniteSourceHandler for CountedSource {
        type Output = Tick;

        fn read(&self) -> SourceRead<Tick> {
            SourceRead::finite(self.0.clone(), NextTick(0), Ok)
        }
    }

    pub(super) fn replay_flow(scenario: &Scenario) -> FlowDefinition {
        let root = scenario.root.clone();
        let counted = Port::deferred(move || {
            append_line(&root.join("builds.jsonl"), &1_u64)
                .map_err(|_| EffectPortResolutionError::ClientConstructionFailed)?;
            Ok(CountedTicks { root: root.clone() })
        });
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let counted = CountedSource(counted);
            let discard = DiscardSink::<Tick>::new();
            Ok(flow! {
                name: "durable_execution_contract_source_port_replay",
                journals: disk_journals(journals),

                stages: {
                    ticks = source!(Tick => counted);
                    discard = sink!(Tick => discard);
                },

                topology: {
                    ticks |> discard;
                }
            })
        })
    }

    struct ScriptedTicks;

    #[async_trait::async_trait]
    impl TickInput for ScriptedTicks {
        async fn read(
            &self,
            from: &NextTick,
            _ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Tick, NextTick>, obzenflow::queries::QueryError> {
            if from.0 >= HELD {
                std::future::pending::<()>().await;
            }
            Ok(FiniteRead::Batch {
                records: vec![Tick { n: from.0 + 1 }],
                next: NextTick(from.0 + 1),
            })
        }
    }

    struct ReplacementTicks {
        root: PathBuf,
    }

    #[async_trait::async_trait]
    impl TickInput for ReplacementTicks {
        async fn read(
            &self,
            from: &NextTick,
            _ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Tick, NextTick>, obzenflow::queries::QueryError> {
            note(&self.root, "replacement", from.0 + 1).map_err(|_| {
                obzenflow::queries::QueryError::terminal(
                    obzenflow::queries::SourcePollErrorKind::Validation,
                    obzenflow::queries::SourceDiagnosticReason::InvalidValue,
                )
            })?;
            if from.0 >= TICKS {
                return Ok(FiniteRead::EndOfInput);
            }
            Ok(FiniteRead::Batch {
                records: vec![Tick { n: from.0 + 1 }],
                next: NextTick(from.0 + 1),
            })
        }
    }

    struct LimitedTicks {
        root: PathBuf,
        retry_after: Duration,
    }

    #[async_trait::async_trait]
    impl TickInput for LimitedTicks {
        async fn read(
            &self,
            from: &NextTick,
            _ctx: &obzenflow::queries::QueryContext,
        ) -> Result<FiniteRead<Tick, NextTick>, obzenflow::queries::QueryError> {
            let noted = |what: &str| {
                note(&self.root, what, from.0 + 1).map_err(|_| {
                    obzenflow::queries::QueryError::terminal(
                        obzenflow::queries::SourcePollErrorKind::Validation,
                        obzenflow::queries::SourceDiagnosticReason::InvalidValue,
                    )
                })
            };
            noted("polls")?;
            if from.0 == 1 && read_lines::<u64>(&self.root.join("limited.jsonl")).is_empty() {
                noted("limited")?;
                return Err(obzenflow::queries::QueryError::recoverable(
                    obzenflow::queries::SourcePollErrorKind::Transport,
                    obzenflow::queries::SourceDiagnosticReason::RateLimited,
                )
                .with_retry_after(self.retry_after));
            }
            if from.0 >= TICKS {
                return Ok(FiniteRead::EndOfInput);
            }
            Ok(FiniteRead::Batch {
                records: vec![Tick { n: from.0 + 1 }],
                next: NextTick(from.0 + 1),
            })
        }
    }

    pub(super) fn limited_flow(scenario: &Scenario, retry_after: Duration) -> FlowDefinition {
        let limited = obzenflow::queries::query(NextTick(0)).through(Port::to(LimitedTicks {
            root: scenario.root.clone(),
            retry_after,
        }));
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let discard = DiscardSink::<Tick>::new();
            Ok(flow! {
                name: "durable_execution_contract_source_port_limited",
                journals: disk_journals(journals),

                stages: {
                    ticks = source!(Tick => limited);
                    discard = sink!(Tick => discard);
                },

                topology: {
                    ticks |> discard;
                }
            })
        })
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum TickSystem {
        Scripted,
        Replacement,
    }

    #[derive(Debug, Serialize, Deserialize)]
    struct TickSettings {
        ticks: TickSystem,
    }

    pub(super) fn ticks_config(scenario: &Scenario) -> PathBuf {
        scenario.root.join("ticks.toml")
    }

    fn bind_ticks(scenario: &Scenario, system: &str) {
        std::fs::write(
            ticks_config(scenario),
            format!("[app]\nticks = \"{system}\"\n"),
        )
        .expect("write the configuration");
    }

    pub(super) fn changed_flow(scenario: &Scenario) -> FlowDefinition {
        let root = scenario.root.clone();
        let journals = scenario.journals();
        FlowDefinition::materialize_with(move |_runtime_config, settings: TickSettings| {
            let port: Port<dyn TickInput> = match settings.ticks {
                TickSystem::Scripted => Port::to(ScriptedTicks),
                TickSystem::Replacement => Port::deferred(move || {
                    append_line(&root.join("replacement_builds.jsonl"), &1_u64)
                        .map_err(|_| EffectPortResolutionError::ClientConstructionFailed)?;
                    Ok(ReplacementTicks { root: root.clone() })
                }),
            };
            let held = obzenflow::queries::query(NextTick(0)).through(port);
            let discard = DiscardSink::<Tick>::new();
            Ok(flow! {
                name: "durable_execution_contract_source_port_changed",
                journals: disk_journals(journals),

                stages: {
                    ticks = source!(Tick => held);
                    discard = sink!(Tick => discard);
                },

                topology: {
                    ticks |> discard;
                }
            })
        })
    }

    #[derive(Clone)]
    struct TickCsv;

    impl CsvDecoder for TickCsv {
        type Output = Tick;
    }

    fn rows_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("ticks.csv")
    }

    fn fresh_rows(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::SourcePortCsv);
        let rows: String = (1..=ROWS).map(|n| format!("{n}\n")).collect();
        std::fs::write(rows_input(&scenario), format!("n\n{rows}")).expect("write the ticks");
        scenario
    }

    pub(super) fn csv_flow(scenario: &Scenario) -> FlowDefinition {
        let rows = CsvSource::builder(TickCsv)
            .path(rows_input(scenario))
            .chunk_size(1)
            .build()
            .expect("the tick file is configured");
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let discard = DiscardSink::<Tick>::new();
            Ok(flow! {
                name: "durable_execution_contract_source_port_csv",
                journals: disk_journals(journals),

                stages: {
                    rows = source!(Tick with { rate_limit(4.0).burst_capacity(1.0) } => rows);
                    discard = sink!(Tick => discard);
                },

                topology: {
                    rows |> discard;
                }
            })
        })
    }

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    pub(super) struct Unclonable {
        n: u64,
    }
    impl TypedPayload for Unclonable {
        const EVENT_TYPE: &'static str = "durable_contract.source_ports.unclonable";
    }

    pub(super) fn owned_values() -> ValuesSource<Vec<Unclonable>> {
        ValuesSource::new((1..=TICKS).map(|n| Unclonable { n }).collect::<Vec<_>>())
    }

    pub(super) fn owned_flow(
        scenario: &Scenario,
        values: ValuesSource<Vec<Unclonable>>,
    ) -> FlowDefinition {
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            let discard = DiscardSink::<Unclonable>::new();
            Ok(flow! {
                name: "durable_execution_contract_source_port_owned",
                journals: disk_journals(journals),

                stages: {
                    items = source!(Unclonable => values);
                    discard = sink!(Unclonable => discard);
                },

                topology: {
                    items |> discard;
                }
            })
        })
    }

    pub(super) fn replay_then_live(
        replay: FlowApplicationBuilder,
        scenario: &Scenario,
    ) -> Result<(), ApplicationError> {
        let values = owned_values();
        let kept = values.clone();
        replay.run_blocking(owned_flow(scenario, values))?;
        FlowApplication::builder()
            .with_cli_args(["obzenflow"])
            .run_blocking(owned_flow(scenario, kept))
    }

    fn unclonables(archive: &Archive, stage: &str) -> Vec<u64> {
        archive
            .facts::<Unclonable>(stage)
            .map(|(_, item)| item.n)
            .collect()
    }

    fn is_replay(run: &Path) -> bool {
        let manifest: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(run.join("run_manifest.json")).expect("read the manifest"),
        )
        .expect("the manifest parses");
        manifest["replay"].is_object()
    }

    async fn interrupted_rows(scenario: &Scenario, name: &str) -> (PathBuf, Vec<u64>) {
        let child = Child::spawn(scenario, Vec::new(), None);
        let run = child.run().await;
        until(&run, name, |archive| ticks(archive, "rows").len() >= 2).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        let committed = ticks(&Archive::read(&run).await, "rows");
        assert!(
            (1..ROWS as usize).contains(&committed.len()),
            "{name}: the kill lands mid-file: {committed:?}"
        );
        (run, committed)
    }

    fn registered(archive: &Archive, stage: &str) -> bool {
        archive.rows(stage, RunJournalKind::Data).any(|row| {
            matches!(
                &row.payload,
                ChainPayload::Execution(ExecutionPayload::SupervisorRegistered { .. })
            )
        })
    }

    fn input_refusals(archive: &Archive, stage: &str) -> Vec<SourceDiagnosticReason> {
        [RunJournalKind::Data, RunJournalKind::Error]
            .into_iter()
            .flat_map(|kind| archive.rows(stage, kind).collect::<Vec<_>>())
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::SourcePollFailed(fact)) => {
                    Some(fact.diagnostic.reason())
                }
                _ => None,
            })
            .collect()
    }

    fn live_reads(archive: &Archive, stage: &str) -> u64 {
        archive
            .rows(stage, RunJournalKind::Data)
            .filter(|row| {
                row.event_type() == "query.answered"
                    && row.envelope.provenance.event.replay_context.is_none()
            })
            .count() as u64
    }

    fn recorded_reads(archive: &Archive, stage: &str) -> u64 {
        archive
            .rows(stage, RunJournalKind::Data)
            .filter(|row| row.event_type() == "query.answered")
            .count() as u64
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn source_replay_resolves_no_system() {
        let name = "source_port_replay";
        let scenario = Scenario::for_graph(name, Graph::SourcePortReplay);
        let live = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let counts = || (noted(&scenario, "builds"), noted(&scenario, "polls"));
        let live_counts = (1, TICKS as usize + 1);
        assert_eq!(
            counts(),
            live_counts,
            "{name}: one resolution, then reads to the end"
        );
        let archive = Archive::read(&live).await;
        assert_eq!(ticks(&archive, "ticks"), [1, 2, 3, 4]);

        let replayed = Child::spawn(&scenario, replay(&live), None)
            .completed()
            .await;
        assert_eq!(
            counts(),
            live_counts,
            "{name}: the replay resolves no system and reads nothing"
        );
        let replayed_archive = Archive::read(&replayed).await;
        assert_eq!(ticks(&replayed_archive, "ticks"), [1, 2, 3, 4]);
        let (code, report) = verify_exit(&live, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    async fn interrupted_ticks(scenario: &Scenario, name: &str) -> PathBuf {
        bind_ticks(scenario, "scripted");
        let child = Child::spawn(scenario, Vec::new(), None);
        let run = child.run().await;
        until(&run, name, |archive| {
            ticks(archive, "ticks").len() == HELD as usize
        })
        .await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        run
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn replay_swapped_system_resolves_nothing() {
        let name = "source_port_replay_swapped";
        let scenario = Scenario::for_graph(name, Graph::SourcePortChanged);
        let run = interrupted_ticks(&scenario, name).await;
        bind_ticks(&scenario, "replacement");

        let mut replay_args = replay(&run);
        replay_args.push("--allow-incomplete-archive".into());
        let child = Child::spawn(&scenario, replay_args, None);
        let log = child.log.clone();
        let replayed = child.completed().await;
        assert_eq!(
            ticks(&Archive::read(&replayed).await, "ticks"),
            [1, 2],
            "{name}: the replay publishes the recorded ticks"
        );
        assert_eq!(
            noted(&scenario, "replacement_builds"),
            0,
            "{name}: the replay resolves no system"
        );
        let output = read_log(&log);
        let differs = output
            .lines()
            .find(|line| line.starts_with("Configuration differs from "))
            .unwrap_or_else(|| panic!("{name}: the replay names the changed key: {output}"));
        assert!(differs.ends_with(": app.ticks"), "{name}: {differs}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn resume_swapped_system_continues_live() {
        let name = "source_port_resume_swapped";
        let scenario = Scenario::for_graph(name, Graph::SourcePortChanged);
        let run = interrupted_ticks(&scenario, name).await;
        bind_ticks(&scenario, "replacement");

        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        assert_eq!(
            ticks(&Archive::read(&resumed).await, "ticks"),
            [1, 2, 3, 4],
            "{name}: every tick publishes once"
        );
        assert_eq!(
            read_lines::<u64>(&scenario.root.join("replacement.jsonl")),
            [HELD + 1, HELD + 2, TICKS + 1],
            "{name}: the new system answers only the reads after the recorded ones"
        );
    }

    type QueryAttempt = (u64, u32, Option<u32>, String);

    fn query_attempts(archive: &Archive, stage: &str) -> Vec<QueryAttempt> {
        archive
            .rows(stage, RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                    if record.is_query() =>
                {
                    Some((
                        record.cursor.input_seq.get(),
                        record.cursor.effect_ordinal.get(),
                        row.envelope
                            .provenance
                            .event
                            .effect_provenance
                            .as_ref()
                            .and_then(|provenance| provenance.attempt)
                            .map(|attempt| attempt.get()),
                        row.event_type(),
                    ))
                }
                _ => None,
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn retried_read_keeps_one_cursor() {
        let name = "source_port_retried_read";
        let scenario = Scenario::for_graph(name, Graph::SourcePortLimited);
        let live = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let archive = Archive::read(&live).await;
        let second_read: Vec<QueryAttempt> = query_attempts(&archive, "ticks")
            .into_iter()
            .filter(|(read, ..)| *read == 2)
            .collect();
        assert_eq!(
            second_read,
            [
                (2, 0, Some(1), "query.failed".to_string()),
                (2, 0, Some(2), "query.answered".to_string()),
            ],
            "{name}: the retry keeps the read's cursor and takes the next attempt"
        );
        assert_eq!(ticks(&archive, "ticks"), [1, 2, 3, 4]);
        let polls = noted(&scenario, "polls");
        assert_eq!(
            polls,
            TICKS as usize + 2,
            "{name}: every read and one retry"
        );

        let replayed = Child::spawn(&scenario, replay(&live), None)
            .completed()
            .await;
        assert_eq!(
            noted(&scenario, "polls"),
            polls,
            "{name}: the strict replay asks no supplier"
        );
        assert_eq!(
            ticks(&Archive::read(&replayed).await, "ticks"),
            [1, 2, 3, 4]
        );
        let (code, report) = verify_exit(&live, &replayed);
        assert_eq!(code, Some(0), "{name}: {report}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stopped_retry_resumes_next_attempt() {
        let name = "source_port_stopped_retry";
        let held = Scenario::for_graph(name, Graph::SourcePortLimitedHeld);
        let child = Child::spawn(&held, Vec::new(), None);
        let run = child.run().await;
        until(&run, name, |archive| {
            query_attempts(archive, "ticks")
                .iter()
                .any(|(read, .., event)| *read == 2 && event == "query.failed")
        })
        .await;
        child.signal(Signal::Term);
        assert!(
            child.exit().await.success(),
            "{name}: a stop during the retry wait exits cleanly"
        );

        let limited = Scenario {
            graph: Graph::SourcePortLimited,
            ..held.clone()
        };
        let resumed = Child::spawn(&limited, resume(&run), None).completed().await;
        let archive = Archive::read(&resumed).await;
        let second_read: Vec<QueryAttempt> = query_attempts(&archive, "ticks")
            .into_iter()
            .filter(|(read, ..)| *read == 2)
            .collect();
        assert_eq!(
            second_read,
            [
                (2, 0, Some(1), "query.failed".to_string()),
                (2, 0, Some(2), "query.answered".to_string()),
            ],
            "{name}: the resume copies the failed attempt and takes the next one"
        );
        assert_eq!(ticks(&archive, "ticks"), [1, 2, 3, 4]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pulled_fact_parent_names_answer() {
        let name = "source_port_fact_parent";
        let scenario = Scenario::for_graph(name, Graph::SourcePortLimited);
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let archive = Archive::read(&run).await;
        let answers: BTreeMap<u64, EventId> = archive
            .rows("ticks", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                    if row.event_type() == "query.answered" =>
                {
                    Some((record.cursor.input_seq.get(), *row.id()))
                }
                _ => None,
            })
            .collect();
        let facts: Vec<(u64, Option<EventId>)> = archive
            .facts::<Tick>("ticks")
            .map(|(row, tick)| {
                (
                    tick.n,
                    row.envelope
                        .provenance
                        .event
                        .causality
                        .parent_ids
                        .first()
                        .copied(),
                )
            })
            .collect();
        assert_eq!(facts.len(), TICKS as usize);
        for (n, parent) in facts {
            assert_eq!(
                parent,
                answers.get(&n).copied(),
                "{name}: tick {n} names the answer of its read"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn source_read_record_matches_call() {
        let name = "source_port_record_path";
        let scenario = fresh_tickets(name);
        let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let archive = Archive::read(&run).await;
        let record = |stage: &str, read: bool| {
            archive
                .rows(stage, RunJournalKind::Data)
                .find_map(|row| match &row.payload {
                    ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                        if record.is_query() == read =>
                    {
                        Some(record.as_ref().clone())
                    }
                    _ => None,
                })
                .expect("the stage records its call")
        };
        let read = record("tickets", true);
        let call = record("desk", false);
        assert_eq!(read.call, CallKind::Query, "{name}: the read is a query");
        assert_eq!(
            call.call,
            CallKind::Command,
            "{name}: the call is a command"
        );
        assert!(
            read.request.is_some(),
            "{name}: the read records its request"
        );
        assert!(
            call.request.is_none(),
            "{name}: the call records no request"
        );

        let listing = show(&run, &["--include-runtime", "--jsonl"]);
        let answered = listing
            .lines()
            .find(|line| line.contains("query.answered"))
            .unwrap_or_else(|| panic!("{name}: show lists the read: {listing}"));
        for field in ["\"request\"", "\"outcome\""] {
            assert!(answered.contains(field), "{name}: {field} in {answered}");
        }
        let default_view = show(&run, &["--include-runtime"]);
        assert!(
            default_view.contains("\"request\""),
            "{name}: the default view prints the read's request: {default_view}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn wider_page_resume_publishes_once() {
        let name = "source_port_wider_pages";
        let scenario = fresh_tickets(name);
        let run = interrupted_tickets(&scenario, name).await;
        let wider = Scenario {
            graph: Graph::SourcePortTicketPages(TicketPages {
                chunk: 2 * BATCH,
                skip_rows: 0,
            }),
            ..scenario.clone()
        };
        let resumed = Child::spawn(&wider, resume(&run), None).completed().await;
        assert_eq!(
            ticket_ids(&Archive::read(&resumed).await),
            fixture_ids(TICKETS),
            "{name}: every ticket publishes once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn skipped_rows_resume_refused() {
        let name = "source_port_skipped_rows";
        let scenario = fresh_tickets(name);
        let run = interrupted_tickets(&scenario, name).await;
        let skipping = Scenario {
            graph: Graph::SourcePortTicketPages(TicketPages {
                chunk: BATCH,
                skip_rows: 1,
            }),
            ..scenario.clone()
        };
        let child = Child::spawn(&skipping, resume(&run), None);
        let log = child.log.clone();
        assert!(
            !child.exit().await.success(),
            "{name}: the resume is refused"
        );
        let message = read_log(&log);
        for expected in ["tickets", "the request differs from the recording"] {
            assert!(message.contains(expected), "{expected}: {message}");
        }
    }

    fn rejecting_rows(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::SourcePortCsv);
        let rows: String = (1..=ROWS)
            .map(|n| match n {
                2 => "x\n".to_string(),
                n => format!("{n}\n"),
            })
            .collect();
        std::fs::write(rows_input(&scenario), format!("n\n{rows}")).expect("write the ticks");
        scenario
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn rejected_row_resume_matches_uninterrupted() {
        let name = "source_port_rejected_resume";
        let uninterrupted = rejecting_rows(&format!("{name}_uninterrupted"));
        let baseline = Child::spawn(&uninterrupted, Vec::new(), None)
            .completed()
            .await;
        let expected = ticks(&Archive::read(&baseline).await, "rows");
        assert_eq!(
            expected,
            [1, 3, 4, 5, 6],
            "{name}: the rejected row is skipped"
        );

        let scenario = rejecting_rows(name);
        let (run, committed) = interrupted_rows(&scenario, name).await;
        assert!(
            committed.contains(&3),
            "{name}: the rejection precedes the kill"
        );
        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        assert_eq!(
            ticks(&Archive::read(&resumed).await, "rows"),
            expected,
            "{name}: the resumed rows match the uninterrupted run"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn port_csv_resume_skips_committed_rows() {
        let name = "source_port_csv_resume";
        let scenario = fresh_rows(name);
        let (run, committed) = interrupted_rows(&scenario, name).await;

        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        let every_row: Vec<u64> = (1..=ROWS).collect();
        assert_eq!(
            ticks(&archive, "rows"),
            every_row,
            "{name}: the copied and live rows read the file once"
        );

        let uninterrupted = fresh_rows(&format!("{name}_uninterrupted"));
        let baseline = Child::spawn(&uninterrupted, Vec::new(), None)
            .completed()
            .await;
        assert_eq!(
            ticks(&Archive::read(&baseline).await, "rows"),
            ticks(&archive, "rows"),
            "{name}: the resumed lineage matches an uninterrupted run"
        );
        assert!(committed.len() < every_row.len());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn port_csv_changed_input_resume_refused() {
        let name = "source_port_csv_changed";
        let scenario = fresh_rows(name);
        let (run, committed) = interrupted_rows(&scenario, name).await;
        let mut appended = std::fs::OpenOptions::new()
            .append(true)
            .open(rows_input(&scenario))
            .expect("open the ticks");
        appended
            .write_all(format!("{}\n", ROWS + 1).as_bytes())
            .expect("append a tick");

        let recorded = recorded_reads(&Archive::read(&run).await, "rows");
        assert!(committed.len() as u64 <= recorded, "{name}: {committed:?}");

        let child = Child::spawn(&scenario, resume(&run), None);
        let refused = child.run().await;
        assert!(
            !child.exit().await.success(),
            "{name}: the changed input refuses the resume"
        );
        let archive = Archive::read(&refused).await;
        assert_eq!(
            ticks(&archive, "rows"),
            (1..=recorded).collect::<Vec<u64>>(),
            "{name}: only recorded reads publish, and no fact from the changed file commits"
        );
        assert_eq!(
            input_refusals(&archive, "rows"),
            [SourceDiagnosticReason::InputChanged]
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn in_memory_replay_leaves_input_unread() {
        let name = "source_port_owned_replay";
        let scenario = Scenario::for_graph(name, Graph::SourcePortOwned);
        let live = Child::spawn(&scenario, Vec::new(), None).completed().await;
        let recorded = Archive::read(&live).await;
        assert_eq!(
            live_reads(&recorded, "items"),
            2,
            "{name}: one read takes the values and one read ends the input"
        );
        assert_eq!(unclonables(&recorded, "items"), [1, 2, 3, 4]);

        let kept = Scenario {
            graph: Graph::SourcePortOwnedKept,
            ..scenario.clone()
        };
        let before = scenario.runs();
        let child = Child::spawn(&kept, replay(&live), None);
        assert!(
            child.exit().await.success(),
            "{name}: the replay and the live run complete"
        );
        let runs: Vec<PathBuf> = scenario.runs().difference(&before).cloned().collect();
        let (replays, lives): (Vec<&PathBuf>, Vec<&PathBuf>) =
            runs.iter().partition(|run| is_replay(run));
        let ([replayed], [relived]) = (replays.as_slice(), lives.as_slice()) else {
            panic!("{name}: the child writes one replay and one live run: {runs:?}");
        };

        let replayed = Archive::read(replayed).await;
        assert_eq!(
            live_reads(&replayed, "items"),
            0,
            "{name}: the replay reads nothing live"
        );
        assert_eq!(unclonables(&replayed, "items"), [1, 2, 3, 4]);

        let relived = Archive::read(relived).await;
        assert_eq!(
            live_reads(&relived, "items"),
            2,
            "{name}: the kept clone reads the original input"
        );
        assert_eq!(
            unclonables(&relived, "items"),
            [1, 2, 3, 4],
            "{name}: each value arrives once"
        );
    }

    const TICKETS: u64 = 100;
    const BATCH: u64 = 25;
    const TICKET_FIXTURE: &str = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/examples/csv_demo_support_sla/fixtures/tickets.csv"
    );

    #[derive(Clone)]
    struct TicketCsv;

    impl CsvDecoder for TicketCsv {
        type Output = Ticket;
    }

    pub(super) fn tickets_input(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("tickets.csv")
    }

    pub(super) fn ticket_copy(scenario: &Scenario) -> PathBuf {
        scenario.inputs.join("tickets-copy.csv")
    }

    fn fresh_tickets(name: &str) -> Scenario {
        let scenario = Scenario::for_graph(name, Graph::SourcePortTickets);
        for input in [tickets_input(&scenario), ticket_copy(&scenario)] {
            std::fs::copy(TICKET_FIXTURE, input).expect("copy the example tickets");
        }
        scenario
    }

    pub(super) fn tickets_config(scenario: &Scenario) -> PathBuf {
        let path = scenario.root.join("tickets.toml");
        std::fs::write(
            &path,
            "[runtime.backpressure.flow]\nmode = \"enforce\"\nwindow = 1\nstall_timeout_ms = 120000\n",
        )
        .expect("write the configuration");
        path
    }

    #[derive(Clone, Debug, Serialize)]
    struct Delivery {
        ticket_id: String,
    }

    struct TicketDesk {
        hold: Option<String>,
        root: PathBuf,
    }

    #[obzenflow::port]
    impl TicketDesk {
        #[effect(
            type = "durable_contract.source_ports.tickets.deliver",
            exactly_once,
            records = reply
        )]
        async fn deliver(&self, delivery: &Delivery) -> Result<(), EffectError> {
            if self.hold.as_deref() == Some(delivery.ticket_id.as_str()) {
                append_line(&self.root.join("held.jsonl"), &1_u64)
                    .map_err(|error| EffectError::Execution(error.to_string()))?;
                hold_until(&self.root.join("release")).await;
            }
            Ok(())
        }
    }

    fn delivery_for(ticket: &Ticket) -> Delivery {
        Delivery {
            ticket_id: ticket.ticket_id.clone(),
        }
    }

    pub(super) fn ticket_store(input: PathBuf) -> CsvFileSystem {
        CsvFileSystem::at(input)
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
    pub(super) struct TicketPages {
        chunk: u64,
        skip_rows: usize,
    }

    const RECORDED_PAGES: TicketPages = TicketPages {
        chunk: BATCH,
        skip_rows: 0,
    };

    pub(super) fn tickets_flow(
        scenario: &Scenario,
        ticket_store: Port<dyn obzenflow::stages::sources::CsvFile>,
        hold: Option<Hold>,
    ) -> FlowDefinition {
        paged_flow(scenario, ticket_store, RECORDED_PAGES, hold)
    }

    pub(super) fn paged_tickets_flow(
        scenario: &Scenario,
        ticket_store: Port<dyn obzenflow::stages::sources::CsvFile>,
        pages: TicketPages,
    ) -> FlowDefinition {
        paged_flow(scenario, ticket_store, pages, None)
    }

    fn paged_flow(
        scenario: &Scenario,
        ticket_store: Port<dyn obzenflow::stages::sources::CsvFile>,
        pages: TicketPages,
        hold: Option<Hold>,
    ) -> FlowDefinition {
        let tickets = CsvSource::builder(TicketCsv)
            .chunk_size(pages.chunk as usize)
            .skip_rows(pages.skip_rows)
            .through(ticket_store)
            .build()
            .expect("the ticket file is configured");
        let desk = perform(delivery_for).through(Port::to(TicketDesk {
            hold: match hold {
                Some(Hold::Ticket(ticket)) => Some(ticket),
                _ => None,
            },
            root: scenario.root.clone(),
        }));
        let journals = scenario.journals();
        FlowDefinition::materialize(move |_runtime_config| {
            Ok(flow! {
                name: "durable_execution_contract_source_port_tickets",
                journals: disk_journals(journals),

                stages: {
                    tickets = source!(Ticket => tickets);
                    desk = sink!(Ticket => desk);
                },

                topology: {
                    tickets |> desk;
                }
            })
        })
    }

    fn ticket_ids(archive: &Archive) -> Vec<String> {
        archive
            .facts::<Ticket>("tickets")
            .map(|(_, ticket)| ticket.ticket_id)
            .collect()
    }

    fn fixture_ids(count: u64) -> Vec<String> {
        (1..=count).map(|n| format!("TKT-{n:06}")).collect()
    }

    fn ticket_reads(archive: &Archive) -> Vec<(u64, &JournalRecord<ChainPayload>)> {
        archive
            .rows("tickets", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                    if row.event_type() == "query.answered" =>
                {
                    Some((record.cursor.input_seq.get(), row))
                }
                _ => None,
            })
            .collect()
    }

    fn mkfifo(path: &Path) {
        let status = std::process::Command::new("mkfifo")
            .arg(path)
            .status()
            .expect("run mkfifo");
        assert!(status.success(), "mkfifo {}", path.display());
    }

    async fn interrupted_tickets(scenario: &Scenario, name: &str) -> PathBuf {
        let first = fixture_ids(1).remove(0);
        let child = Child::spawn(scenario, Vec::new(), Some(Hold::Ticket(first)));
        let run = child.run().await;
        until(&run, name, |_| noted(scenario, "held") == 1).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        run
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn csv_supplier_binding_selects_rows() {
        let file = fresh_tickets("csv_supplier_binding");
        let fixture = Scenario {
            graph: Graph::SourcePortTicketFixture(100),
            ..file.clone()
        };
        for (scenario, expected) in [
            (&file, ("CUST-002", "P2", "bug")),
            (&fixture, ("CUST-001", "P0", "billing")),
        ] {
            let path = Child::spawn(scenario, Vec::new(), None).completed().await;
            let archive = Archive::read(&path).await;
            let (_, ticket) = archive.facts::<Ticket>("tickets").nth(1).unwrap();
            assert_eq!(ticket.ticket_id, "TKT-000002");
            assert_eq!(
                (
                    ticket.customer_id.as_str(),
                    ticket.priority.as_str(),
                    ticket.category.as_str()
                ),
                expected
            );
            assert_eq!(ticket_reads(&archive).len(), 5);
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_batch_resume_publishes_recorded_reply() {
        let name = "source_port_partial_batch";
        let scenario = fresh_tickets(name);
        let run = interrupted_tickets(&scenario, name).await;
        let interrupted = Archive::read(&run).await;
        let committed: Vec<EventId> = interrupted
            .facts::<Ticket>("tickets")
            .map(|(row, _)| *row.id())
            .collect();
        assert_eq!(
            committed.len(),
            1,
            "{name}: the first ticket commits before the kill"
        );
        assert_eq!(
            ticket_reads(&interrupted)
                .iter()
                .map(|(read, _)| *read)
                .collect::<Vec<_>>(),
            [1],
            "{name}: one reply holds the first batch"
        );

        let resumed = Child::spawn(&scenario, resume(&run), None)
            .completed()
            .await;
        let archive = Archive::read(&resumed).await;
        assert_eq!(ticket_ids(&archive), fixture_ids(TICKETS));
        let facts: Vec<&JournalRecord<ChainPayload>> = archive
            .facts::<Ticket>("tickets")
            .map(|(row, _)| row)
            .collect();
        assert_eq!(
            *facts[0].id(),
            committed[0],
            "{name}: the first ticket keeps its original ID"
        );
        let positions: Vec<(u64, u64)> = facts
            .iter()
            .map(|row| {
                let time = row.envelope.provenance.event.processing.event_time;
                (time / 1_000, time % 1_000)
            })
            .collect();
        let expected: Vec<(u64, u64)> = (0..TICKETS)
            .map(|index| (index / BATCH + 1, index % BATCH))
            .collect();
        assert_eq!(
            positions, expected,
            "{name}: each ticket keeps its read and its ordinal in the reply"
        );

        let reads = ticket_reads(&archive);
        let first_batch: Vec<bool> = reads
            .iter()
            .filter(|(read, _)| *read == 1)
            .map(|(_, row)| row.envelope.provenance.event.replay_context.is_some())
            .collect();
        assert_eq!(
            first_batch,
            [true],
            "{name}: the resume takes the first batch from its recorded reply"
        );
        assert_eq!(
            reads
                .iter()
                .filter(|(_, row)| row.envelope.provenance.event.replay_context.is_none())
                .map(|(read, _)| *read)
                .collect::<Vec<_>>(),
            (2..=TICKETS / BATCH + 1).collect::<Vec<_>>(),
            "{name}: the resume reads live from the second batch"
        );
        let rows: Vec<&JournalRecord<ChainPayload>> =
            archive.rows("tickets", RunJournalKind::Data).collect();
        let last_of_batch = rows
            .iter()
            .position(|row| row.id() == facts[BATCH as usize - 1].id())
            .expect("the last ticket of the first batch");
        let second_read = rows
            .iter()
            .position(|row| {
                matches!(&row.payload, ChainPayload::Execution(ExecutionPayload::EffectRecord(record)) if record.is_query() && record.cursor.input_seq.get() == 2)
            })
            .expect("the second read");
        assert!(
            last_of_batch < second_read,
            "{name}: the recorded reply publishes before the next read"
        );
        let eofs: Vec<Option<EofKind>> = archive
            .rows("tickets", RunJournalKind::Data)
            .filter_map(|row| match &row.payload {
                ChainPayload::FlowControl(control) if control.eof_kind().is_some() => {
                    Some(control.eof_kind())
                }
                _ => None,
            })
            .collect();
        assert_eq!(eofs, [Some(EofKind::Natural)], "{name}: one final EOF");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn partial_batch_replay_publishes_committed_prefix() {
        let name = "source_port_partial_replay";
        let scenario = fresh_tickets(name);
        let run = interrupted_tickets(&scenario, name).await;
        let committed = ticket_ids(&Archive::read(&run).await);
        assert_eq!(
            committed,
            fixture_ids(1),
            "{name}: the first ticket commits before the kill"
        );

        let mut replay_args = replay(&run);
        replay_args.push("--allow-incomplete-archive".into());
        let replayed = Child::spawn(&scenario, replay_args, None).completed().await;
        let archive = Archive::read(&replayed).await;
        assert_eq!(
            ticket_ids(&archive),
            committed,
            "{name}: the replay publishes only the committed tickets"
        );
        assert!(
            archive.facts::<Ticket>("tickets").all(|(row, _)| row
                .envelope
                .provenance
                .event
                .replay_context
                .is_some()),
            "{name}: every replayed ticket carries replay_context"
        );
        assert!(
            ticket_reads(&archive).iter().all(|(_, row)| row
                .envelope
                .provenance
                .event
                .replay_context
                .is_some()),
            "{name}: the replay reads nothing live"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn cancelled_batch_replay_publishes_committed_prefix() {
        let name = "source_port_cancelled_replay";
        let scenario = fresh_tickets(name);
        let first = fixture_ids(1).remove(0);
        let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Ticket(first)));
        let run = child.run().await;
        until(&run, name, |_| noted(&scenario, "held") == 1).await;
        child.signal(Signal::Interrupt);
        until(&run, name, |archive| {
            archive
                .rows("tickets", RunJournalKind::Data)
                .any(|row| row.event_type() == "supervisor.stage.tickets.cancelled")
        })
        .await;
        std::fs::write(scenario.release(), b"").expect("release the held delivery");
        child.exit().await;
        let cancelled = Archive::read(&run).await;
        assert_eq!(
            ticket_ids(&cancelled),
            fixture_ids(1),
            "{name}: the first ticket commits before the cancel"
        );
        assert_eq!(
            ticket_reads(&cancelled)
                .iter()
                .map(|(read, _)| *read)
                .collect::<Vec<_>>(),
            [1],
            "{name}: one reply holds the first batch"
        );

        let replayed = Child::spawn(&scenario, replay(&run), None)
            .completed()
            .await;
        let archive = Archive::read(&replayed).await;
        assert_eq!(
            ticket_ids(&archive),
            fixture_ids(1),
            "{name}: the replay publishes only the committed ticket"
        );
        assert!(
            ticket_reads(&archive).iter().all(|(_, row)| row
                .envelope
                .provenance
                .event
                .replay_context
                .is_some()),
            "{name}: the replay reads nothing live"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ticket_copy_resume_fails_input_changed() {
        let name = "source_port_ticket_copy";
        let recorded = fresh_tickets(name);
        let read = interrupted_tickets(&recorded, name).await;
        let copy = Scenario {
            graph: Graph::SourcePortTicketCopy,
            ..recorded.clone()
        };

        let child = Child::spawn(&copy, resume(&read), None);
        let failed = child.run().await;
        assert!(
            !child.exit().await.success(),
            "{name}: the copy fails the resume"
        );
        assert_eq!(
            input_refusals(&Archive::read(&failed).await, "tickets"),
            [SourceDiagnosticReason::InputChanged],
            "{name}: the first live read finds another file"
        );

        let resumed = Child::spawn(&recorded, resume(&failed), None)
            .completed()
            .await;
        assert_eq!(
            ticket_ids(&Archive::read(&resumed).await),
            fixture_ids(TICKETS),
            "{name}: the original file publishes every ticket once"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn unread_source_resume_reads_configured_file() {
        let name = "source_port_unread_resume";
        let scenario = fresh_tickets(name);
        std::fs::remove_file(tickets_input(&scenario)).expect("remove the tickets");
        mkfifo(&tickets_input(&scenario));
        let child = Child::spawn(&scenario, Vec::new(), None);
        let unread = child.run().await;
        until(&unread, name, |archive| registered(archive, "tickets")).await;
        child.signal(Signal::Kill);
        assert!(!child.exit().await.success(), "{name}: the kill lands");
        assert!(
            ticket_reads(&Archive::read(&unread).await).is_empty(),
            "{name}: the kill lands before a read records"
        );

        let copy = Scenario {
            graph: Graph::SourcePortTicketCopy,
            ..scenario.clone()
        };
        let resumed = Child::spawn(&copy, resume(&unread), None).completed().await;
        assert_eq!(
            ticket_ids(&Archive::read(&resumed).await),
            fixture_ids(TICKETS),
            "{name}: the resume reads the configured file from its beginning"
        );
    }
}

// ---------------------------------------------------------------------------
// FLOWIP-130h: the measurement captures that each run stamps with its own scope.

impl Archive {
    fn own_captures<'a>(
        &'a self,
        stage: &'a str,
    ) -> impl Iterator<Item = (&'a JournalRecord<ChainPayload>, &'a ObservabilityContext)> + 'a
    {
        let flow = self.manifest()["flow_id"]
            .as_str()
            .expect("the manifest names its flow")
            .to_string();
        self.rows(stage, RunJournalKind::Data)
            .filter_map(move |row| {
                let packet = row.envelope.observability.as_ref()?;
                (packet.capture.capture_scope.flow_id.to_string() == flow).then_some((row, packet))
            })
    }

    fn own_latency_counts(&self, stage: &str) -> Vec<u64> {
        self.own_captures(stage)
            .filter_map(|(_, packet)| packet.runtime.as_ref()?.latency.as_ref())
            .map(|latency| {
                latency.success.flow_latency_count
                    + latency.error.map_or(0, |error| error.flow_latency_count)
            })
            .collect()
    }

    fn own_samples(&self, stage: &str) -> u64 {
        self.own_latency_counts(stage)
            .into_iter()
            .max()
            .unwrap_or(0)
    }

    fn own_durations(&self, stage: &str) -> u64 {
        self.own_captures(stage)
            .filter_map(|(_, packet)| packet.runtime.as_ref()?.timing.as_ref())
            .map(|timing| {
                timing.success.processing_time_count
                    + timing.error.map_or(0, |error| error.processing_time_count)
            })
            .max()
            .unwrap_or(0)
    }

    fn own_deliveries(&self, stage: &str) -> u64 {
        self.own_captures(stage)
            .filter(|(row, _)| {
                matches!(
                    &row.payload,
                    ChainPayload::Execution(ExecutionPayload::EffectRecord(record))
                        if !record.is_query()
                )
            })
            .count() as u64
    }

    fn newest_latency(&self, stage: &str) -> Option<FlowLatency> {
        self.own_captures(stage)
            .filter_map(|(_, packet)| packet.runtime.as_ref()?.latency.clone())
            .max_by_key(|latency| latency.success.flow_latency_count)
    }

    fn fact_correlations(&self, stage: &str) -> HashMap<EventId, Option<CorrelationContext>> {
        self.rows(stage, RunJournalKind::Data)
            .filter(|row| matches!(row.payload, ChainPayload::Fact(_)))
            .map(|row| {
                let event = row.authored();
                (event.id, event.correlation.clone())
            })
            .collect()
    }

    fn fact_captures(&self, stage: &str) -> HashMap<EventId, Option<serde_json::Value>> {
        self.rows(stage, RunJournalKind::Data)
            .filter(|row| matches!(row.payload, ChainPayload::Fact(_)))
            .map(|row| {
                let capture = row
                    .envelope
                    .observability
                    .as_ref()
                    .map(|packet| serde_json::to_value(packet).expect("a capture serializes"));
                (*row.id(), capture)
            })
            .collect()
    }
}

const DOWNTIME: Duration = Duration::from_secs(2);

async fn replayed_payment(name: &str) -> (Archive, Archive) {
    let scenario = Scenario::fresh(name);
    let run = Child::spawn(&scenario, Vec::new(), None).completed().await;
    scenario.without_inputs();
    let replayed = Child::spawn(&scenario, replay(&run), None)
        .completed()
        .await;
    (Archive::read(&run).await, Archive::read(&replayed).await)
}

async fn resumed_payment(name: &str) -> (Archive, Archive) {
    let scenario = Scenario::fresh(name);
    let child = Child::spawn(&scenario, Vec::new(), Some(Hold::Gateway(FIRST_CUT.into())));
    let killed = first_cut(&scenario, &child, name).await;
    child.signal(Signal::Kill);
    assert!(!child.exit().await.success());
    tokio::time::sleep(DOWNTIME).await;
    scenario.without_web_input();
    let resumed = Child::spawn(&scenario, resume(&killed), None)
        .completed()
        .await;
    (Archive::read(&killed).await, Archive::read(&resumed).await)
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_sink_input_counts_no_latency() {
    let (live, replay) = replayed_payment("latency_replayed_sink").await;
    assert_eq!(
        live.own_samples("receipts"),
        live.own_deliveries("receipts"),
        "the live sink samples each delivery record"
    );
    assert!(live.own_samples("receipts") > 0);
    for sink in ["receipts", "settled"] {
        assert_eq!(replay.own_samples(sink), 0, "{sink}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_stateful_input_counts_no_latency() {
    let (live, replay) = replayed_payment("latency_replayed_stateful").await;
    let authorized = live
        .snapshot()
        .expect("the live run settles its ledger")
        .authorized;
    assert_eq!(live.own_samples("settlement"), authorized);
    assert_eq!(replay.own_samples("settlement"), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_stateful_emission_omits_origin() {
    let (live, replay) = replayed_payment("origin_replayed_stateful").await;
    let emitted = |archive: &Archive| {
        archive
            .rows("settlement", RunJournalKind::Data)
            .find(|row| row.event_type() == SettlementLedger::event_type_name())
            .expect("the ledger emits")
            .authored()
    };
    let live_ledger = emitted(&live);
    let origin = live_ledger
        .correlation_payload()
        .expect("a live emission starts a journey");
    assert_eq!(origin.entry_event_id, live_ledger.id);
    assert!(emitted(&replay).correlation_payload().is_none());
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_progress_report_omits_capture() {
    let (_, replay) = replayed_payment("progress_replayed").await;
    for stage in ["authorize_payment", "settlement", "receipts", "settled"] {
        let measured = replay
            .own_captures(stage)
            .filter(|(row, packet)| {
                matches!(
                    &row.payload,
                    ChainPayload::FlowControl(FlowControlPayload::ConsumptionProgress { .. })
                ) && packet
                    .runtime
                    .as_ref()
                    .is_some_and(|runtime| runtime.timing.is_some() || runtime.latency.is_some())
            })
            .count();
        assert_eq!(measured, 0, "{stage}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_stateful_emission_keeps_correlation_ids() {
    let (live, replay) = replayed_payment("correlation_replayed_stateful").await;
    let ids = |archive: &Archive| {
        archive
            .rows("settlement", RunJournalKind::Data)
            .find(|row| row.event_type() == SettlementLedger::event_type_name())
            .expect("the ledger emits")
            .authored()
            .correlation
            .clone()
            .map(|correlation| correlation.ids)
    };
    let recorded = ids(&live).expect("the live ledger carries the IDs of its inputs");
    assert!(!recorded.is_empty());
    assert_eq!(ids(&replay), Some(recorded));
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_source_fact_keeps_recorded_correlation() {
    let (live, replay) = replayed_payment("correlation_replayed_source").await;
    for source in ["web_orders", "store_orders"] {
        let recorded = live.fact_correlations(source);
        assert!(!recorded.is_empty(), "{source}");
        assert!(
            recorded.values().all(Option::is_some),
            "{source}: each live fact starts a journey"
        );
        assert_eq!(replay.fact_correlations(source), recorded, "{source}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_effect_output_keeps_recorded_correlation() {
    let (live, replay) = replayed_payment("correlation_replayed_effect").await;
    let recorded = live.fact_correlations("authorize_payment");
    assert!(!recorded.is_empty());
    assert!(recorded.values().all(Option::is_some));
    assert_eq!(replay.fact_correlations("authorize_payment"), recorded);
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_outcome_fact_keeps_recorded_capture() {
    let (live, replay) = replayed_payment("capture_replayed_outcome").await;
    let recorded = live.fact_captures("authorize_payment");
    assert!(!recorded.is_empty());
    assert!(recorded.values().all(Option::is_some));
    assert_eq!(replay.fact_captures("authorize_payment"), recorded);
}

#[tokio::test(flavor = "multi_thread")]
async fn replayed_source_answer_mints_no_correlation() {
    let (live, replay) = replayed_payment("answer_replayed_source").await;
    for (run, archive) in [("live", &live), ("replay", &replay)] {
        for source in ["web_orders", "store_orders"] {
            let correlations: Vec<_> = archive
                .rows(source, RunJournalKind::Data)
                .filter(|row| {
                    matches!(
                        row.payload,
                        ChainPayload::Execution(
                            ExecutionPayload::EffectRecord(_)
                                | ExecutionPayload::EventReceived(_)
                                | ExecutionPayload::EffectAttemptStarted(_)
                        )
                    )
                })
                .map(|row| row.authored().correlation.clone())
                .collect();
            assert!(!correlations.is_empty(), "{run} {source}");
            assert!(
                correlations.iter().all(Option::is_none),
                "{run} {source}: {correlations:?}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reproduced_outcome_commit_keeps_recorded_stamp() {
    let (killed, resumed) = resumed_payment("stamp_resumed_outcome").await;
    let killed_flow = killed.manifest()["flow_id"]
        .as_str()
        .expect("the manifest names its flow")
        .to_string();
    let stamps: Vec<_> = resumed
        .rows("authorize_payment", RunJournalKind::Data)
        .filter(|row| {
            matches!(row.payload, ChainPayload::Fact(_))
                && row.envelope.provenance.event.replay_context.is_some()
        })
        .map(|row| {
            row.envelope
                .observability
                .as_ref()
                .map(|packet| packet.capture.capture_scope.flow_id.to_string())
        })
        .collect();
    assert!(!stamps.is_empty(), "the resume reproduces its prefix");
    assert!(
        stamps
            .iter()
            .all(|stamp| stamp.as_deref() == Some(killed_flow.as_str())),
        "{stamps:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn resumed_prefix_input_counts_no_latency() {
    let (killed, resumed) = resumed_payment("latency_resumed_prefix").await;
    let live = resumed.own_deliveries("receipts");
    assert!(killed.own_deliveries("receipts") > 0 && live > 0);
    assert_eq!(
        resumed.own_samples("receipts"),
        live,
        "only the deliveries that the resumed process settles live count"
    );
    assert!(resumed
        .own_latency_counts("receipts")
        .windows(2)
        .all(|pair| pair[0] <= pair[1]));
}

#[tokio::test(flavor = "multi_thread")]
async fn resumed_unsettled_input_counts_latency() {
    let (_, resumed) = resumed_payment("latency_resumed_unsettled").await;
    let latency = resumed
        .newest_latency("receipts")
        .expect("the resumed sink samples its deliveries");
    let counts = latency.success.flow_latency_buckets.cumulative();
    let under_one_second = counts[10];
    assert!(
        latency.success.flow_latency_count > under_one_second,
        "the held order counts the downtime: {latency:?}"
    );
    assert!(latency.success.flow_latency_sum_nanos >= DOWNTIME.as_nanos() as u64);
}

#[tokio::test(flavor = "multi_thread")]
async fn latency_series_resumed_run_starts_zero() {
    let (killed, resumed) = resumed_payment("latency_resumed_zero").await;
    assert!(killed.own_samples("receipts") > 0);
    assert_eq!(
        resumed.own_latency_counts("receipts").into_iter().min(),
        Some(1),
        "the resumed process counts its samples from zero"
    );
}
