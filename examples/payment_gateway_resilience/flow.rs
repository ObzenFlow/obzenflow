// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::console;
use super::deliveries::{ManualReviewDeliveryLog, ShippingDeliveryLog};
use super::domain::{
    CancelledOrder, CustomerOrderPlaced, InvalidOrder, PaymentAuthorizationUnavailable,
    PaymentAuthorized, PaymentDeclined, ValidatedOrder,
};
use super::fixtures;
use super::gateway::{
    simulated_processor, slow_answer_processor, AuthorizePayment, PaymentGatewayPort,
};
use super::validation;
use obzenflow::flow::{effectful_transform, flow, sink, source, transform, FlowDefinition};
use obzenflow::journal::disk_journals;
use obzenflow::middleware::{
    circuit_breaker, effect_observer, rate_limit, retry, typed_effect_observer,
};
use obzenflow::stages::sinks::ConsoleSink;
use obzenflow::stages::sources;
use obzenflow::systems::Port;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

const SOURCE_RATE_LIMIT_BURST: f64 = 1.0;
const AUTHORIZE_BREAKER_OPEN_FOR: Duration = Duration::from_secs(5);
const AUTHORIZE_BREAKER_OPEN_FOR_MULTIPLIER: f64 = 2.0;
const AUTHORIZE_BREAKER_MAX_OPEN_FOR: Duration = Duration::from_secs(20);
const FIRST_RECOVERY_PAUSE: Duration = Duration::from_millis(5_250);

pub(super) const DEMO_JOURNAL_ROOT: &str = "target/payment-gateway-logs";

/// The system behind the payment gateway port, chosen by `processor` in the config's `[app]`.
#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Processor {
    Simulated,
    SlowAnswer,
}

/// The traffic of the order feeds, chosen by `traffic` in the config's `[app]`. With `steady`,
/// each feed sends one order a second, and the warmup is longer.
#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Traffic {
    #[default]
    Rush,
    Steady,
}

/// The `[app]` table of this example's obzenflow.toml.
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PaymentSettings {
    processor: Processor,
    processor_calls: PathBuf,
    #[serde(default)]
    traffic: Traffic,
}

pub fn build_flow() -> FlowDefinition {
    FlowDefinition::materialize_with(move |_runtime_config, settings: PaymentSettings| {
        let port = match settings.processor {
            Processor::Simulated => simulated_processor(&settings.processor_calls),
            Processor::SlowAnswer => slow_answer_processor(&settings.processor_calls),
        };
        let (warmup_orders, orders_per_second, calls_per_second) = match settings.traffic {
            Traffic::Rush => (8, 20.0, 1.0),
            Traffic::Steady => (26, 1.0, 3.0),
        };
        Ok(assemble_flow(
            fixtures::scripted_web_orders(warmup_orders),
            fixtures::scripted_store_orders(warmup_orders),
            orders_per_second,
            Some(FIRST_RECOVERY_PAUSE),
            calls_per_second,
            PathBuf::from(DEMO_JOURNAL_ROOT),
            port,
        ))
    })
}

pub fn assemble_flow(
    scripted_web_orders: Vec<CustomerOrderPlaced>,
    scripted_store_orders: Vec<CustomerOrderPlaced>,
    orders_per_second: f64,
    first_recovery_pause: Option<Duration>,
    authorize_calls_per_second: f64,
    journal_root: PathBuf,
    port: Port<dyn PaymentGatewayPort>,
) -> FlowDefinition {
    FlowDefinition::materialize(move |_runtime_config| {
        let authorize = AuthorizePayment::new(port);
        let authorize = match first_recovery_pause {
            Some(pause) => authorize.with_first_recovery_pause(pause),
            None => authorize,
        };
        let authorize_breaker = circuit_breaker()
            .count_window(5)
            .minimum_calls(5)
            .failure_rate_threshold(0.6)
            .slow_call_duration(Duration::from_millis(250))
            .slow_call_rate_threshold(0.5)
            .open_for(AUTHORIZE_BREAKER_OPEN_FOR)
            .open_for_multiplier(AUTHORIZE_BREAKER_OPEN_FOR_MULTIPLIER)
            .max_open_for(AUTHORIZE_BREAKER_MAX_OPEN_FOR)
            .probes(1);
        let authorize_limiter = rate_limit(authorize_calls_per_second);
        let authorize_retry = retry()
            .fixed_delay(Duration::from_millis(250))
            .max_attempts(3)
            .attempt_start_window(Duration::from_secs(30));

        let web_orders_feed = sources::ValuesSource::new(scripted_web_orders).chunk_size(1);
        let store_orders_feed = sources::ValuesSource::new(scripted_store_orders).chunk_size(1);
        let validate_order = validation::ValidateOrder;
        let shipping_handoff = ConsoleSink::new(console::format_shipping);
        let record_declined = ConsoleSink::new(console::format_declined);
        let record_invalid = ConsoleSink::new(console::format_invalid);
        let record_cancelled = ConsoleSink::new(console::format_cancelled);
        let record_unavailable = ConsoleSink::new(console::format_unavailable);

        Ok(flow! {
            name: "payment_gateway_resilience_demo",
            journals: disk_journals(journal_root),

            stages: {
                web_orders = source!(CustomerOrderPlaced with {
                    rate_limit(orders_per_second)
                        .burst_capacity(SOURCE_RATE_LIMIT_BURST)
                } => web_orders_feed);
                store_orders = source!(CustomerOrderPlaced with {
                    rate_limit(orders_per_second)
                        .burst_capacity(SOURCE_RATE_LIMIT_BURST)
                } => store_orders_feed);

                validate_order = transform!(
                    CustomerOrderPlaced -> {
                        ValidatedOrder,
                        InvalidOrder,
                        CancelledOrder
                    } => validate_order
                );

                authorize_payment = effectful_transform!(
                    ValidatedOrder -> {
                        PaymentAuthorized,
                        PaymentDeclined,
                        PaymentAuthorizationUnavailable,
                    }
                    with {
                        authorize_breaker,
                        authorize_retry,
                        authorize_limiter,
                    }
                    => authorize,
                );

                paid_orders = sink!(
                    PaymentAuthorized with { effect_observer(
                        "shipping-delivery-log",
                        ShippingDeliveryLog
                    ) } => shipping_handoff
                );
                declined_orders = sink!(PaymentDeclined => record_declined);
                invalid_orders = sink!(InvalidOrder => record_invalid);
                cancelled_orders = sink!(CancelledOrder => record_cancelled);
                manual_review = sink!(
                    PaymentAuthorizationUnavailable with { typed_effect_observer(
                        "manual-review-delivery-log",
                        ManualReviewDeliveryLog
                    ) } => record_unavailable
                );
            },

            topology: {
                web_orders |> validate_order;
                store_orders |> validate_order;
                validate_order |> authorize_payment;
                validate_order |> invalid_orders;
                validate_order |> cancelled_orders;
                authorize_payment |> paid_orders;
                authorize_payment |> declined_orders;
                authorize_payment |> manual_review;
            }
        })
    })
}
