// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Middleware context for event propagation
//!
//! This module provides a separate context that flows through middleware
//! during event processing, preserving the immutability of ChainEvent.

use obzenflow_core::event::observability::{
    NoObservations, ObservationRecord, ObservationRecorder,
};
use obzenflow_core::{ChainEvent, MiddlewareContextKey, MiddlewareExecutionScope};
use obzenflow_runtime::effects::InputHolds;
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::Arc;

/// Ephemeral context that flows through middleware during processing
///
/// This context is created fresh for each event processing and is never
/// persisted. It enables middleware to communicate without mutating the
/// core ChainEvent.
pub struct MiddlewareContext {
    // NOTE: All fields are private; use helper methods.
    control_events: Vec<ChainEvent>,
    recorder: Arc<dyn ObservationRecorder>,
    slots: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    /// Execution scope for this event (FLOWIP-120a). Defaults to `LiveHandler`,
    /// so any context not explicitly scoped behaves exactly as before: live, no
    /// suppression. Handler-level control middleware reads this to suppress side
    /// effects during deterministic replay reconstruction.
    execution_scope: MiddlewareExecutionScope,
    effect_subject: Option<String>,
    input_holds: Option<InputHolds>,
}

impl MiddlewareContext {
    /// Create a new empty context bound to an explicit execution scope.
    pub fn with_scope(scope: MiddlewareExecutionScope) -> Self {
        Self {
            control_events: Vec::new(),
            recorder: Arc::new(NoObservations),
            slots: HashMap::new(),
            execution_scope: scope,
            effect_subject: None,
            input_holds: None,
        }
    }

    /// `MiddlewareContext::with_input_holds` attaches the input holds of the
    /// stage. The heartbeat of the stage then shows each policy wait.
    pub fn with_input_holds(mut self, holds: InputHolds) -> Self {
        self.input_holds = Some(holds);
        self
    }

    pub fn input_holds(&self) -> Option<&InputHolds> {
        self.input_holds.as_ref()
    }

    pub fn with_observation_recorder(mut self, recorder: Arc<dyn ObservationRecorder>) -> Self {
        self.recorder = recorder;
        self
    }

    pub fn with_effect_subject(mut self, effect_type: &str) -> Self {
        self.effect_subject = Some(effect_type.to_owned());
        self
    }

    pub fn observe(&self, mut record: ObservationRecord) {
        match &mut record {
            ObservationRecord::CircuitBreakerSummary { effect_type, .. }
            | ObservationRecord::RateLimiterActivity { effect_type, .. }
            | ObservationRecord::RateLimiterUtilisation { effect_type, .. } => {
                effect_type.clone_from(&self.effect_subject)
            }
            _ => {}
        }
        if !self.execution_scope.is_deterministic_replay() {
            self.recorder.observe(record);
        }
    }

    /// The execution scope for this event (FLOWIP-120a).
    pub fn execution_scope(&self) -> MiddlewareExecutionScope {
        self.execution_scope
    }

    /// Insert a typed slot value.
    pub fn insert<K: MiddlewareContextKey>(&mut self, value: K::Value) {
        self.slots.insert(
            TypeId::of::<K>(),
            Box::new(value) as Box<dyn Any + Send + Sync>,
        );
    }

    /// Get a typed slot value by key.
    pub fn get<K: MiddlewareContextKey>(&self) -> Option<&K::Value> {
        self.slots
            .get(&TypeId::of::<K>())
            .and_then(|boxed| boxed.downcast_ref::<K::Value>())
    }

    /// Get a mutable typed slot value by key.
    pub fn get_mut<K: MiddlewareContextKey>(&mut self) -> Option<&mut K::Value> {
        self.slots
            .get_mut(&TypeId::of::<K>())
            .and_then(|boxed| boxed.downcast_mut::<K::Value>())
    }

    /// Check whether a typed slot value exists for the given key.
    pub fn contains<K: MiddlewareContextKey>(&self) -> bool {
        self.slots.contains_key(&TypeId::of::<K>())
    }

    /// Remove a typed slot value by key.
    pub fn remove<K: MiddlewareContextKey>(&mut self) -> Option<K::Value> {
        let boxed = self.slots.remove(&TypeId::of::<K>())?;
        boxed.downcast::<K::Value>().ok().map(|boxed| *boxed)
    }

    /// Write a control event to the journal
    ///
    /// Control events are durable events that flow through the journal and are
    /// available to downstream consumers and application-metrics aggregation.
    /// Use this for significant state changes, periodic summaries, or anomaly
    /// detection.
    ///
    /// The owning typed boundary returns these events in its report for the
    /// runtime's existing journal commit path.
    pub fn write_control_event(&mut self, event: ChainEvent) {
        self.control_events.push(event);
    }

    pub fn control_events(&self) -> &[ChainEvent] {
        &self.control_events
    }

    pub fn take_control_events(&mut self) -> Vec<ChainEvent> {
        std::mem::take(&mut self.control_events)
    }

    pub fn clear_control_events(&mut self) {
        self.control_events.clear();
    }

    pub fn retain_control_events<F>(&mut self, f: F)
    where
        F: FnMut(&ChainEvent) -> bool,
    {
        self.control_events.retain(f);
    }
}

impl std::fmt::Debug for MiddlewareContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MiddlewareContext")
            .field("control_events_len", &self.control_events.len())
            .field("slots_len", &self.slots.len())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use obzenflow_core::event::observability::ObservationRecord;
    use obzenflow_core::event::payloads::execution_payload::CircuitBreakerOpenTrigger;
    use obzenflow_core::event::{ChainEventFactory, CircuitBreakerOpenedEventParams};
    use obzenflow_core::WriterId;

    struct AttemptCountKey;
    impl MiddlewareContextKey for AttemptCountKey {
        type Value = u32;
        const LABEL: &'static str = "attempt_count";
    }

    struct CircuitStateKey;
    impl MiddlewareContextKey for CircuitStateKey {
        type Value = String;
        const LABEL: &'static str = "circuit_state";
    }

    #[test]
    fn test_context_typed_slots() {
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);

        ctx.insert::<AttemptCountKey>(3);
        ctx.insert::<CircuitStateKey>("open".to_string());

        assert!(ctx.contains::<AttemptCountKey>());
        assert_eq!(ctx.get::<AttemptCountKey>(), Some(&3));

        let removed = ctx.remove::<CircuitStateKey>();
        assert_eq!(removed.as_deref(), Some("open"));
        assert!(!ctx.contains::<CircuitStateKey>());
    }

    #[test]
    fn test_write_control_event() {
        let mut ctx = MiddlewareContext::with_scope(MiddlewareExecutionScope::LiveEffectBoundary);
        let writer_id = WriterId::from(obzenflow_core::StageId::new());

        // Write a circuit breaker opened event
        ctx.write_control_event(ChainEventFactory::circuit_breaker_opened(
            writer_id,
            CircuitBreakerOpenedEventParams {
                unit: "stage".into(),
                cooldown_ms: 5_000,
                trigger: CircuitBreakerOpenTrigger::ConsecutiveFailures,
                observed_calls: 10,
                error_rate: 1.0,
                failure_count: 10,
                slow_call_rate: None,
                slow_call_count: None,
                last_error: None,
            },
        ));

        // Offering optional evidence cannot add a control event.
        ctx.observe(ObservationRecord::ResourceUsage {
            cpu_percent: 0.0,
            memory_bytes: 42,
            thread_count: None,
        });
        assert_eq!(ctx.control_events().len(), 1);
        assert!(ctx.control_events()[0].is_lifecycle());
    }
}
