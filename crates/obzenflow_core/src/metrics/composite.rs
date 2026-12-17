// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Exact composite boundary metrics (FLOWIP-128a B3).
//!
//! A composite boundary is a named graph cut. Each physical edge of the
//! topology holds the name of the input or the output that it crosses. Each
//! stage event holds exact counts of its Data inputs and outputs. The
//! functions of this module take no boundary from members, stage names,
//! payloads or display state.

use crate::event::payloads::system_payload::{
    ContractName, ContractResultStatusLabel, SystemFeedRole,
};
use crate::event::provenance::ChainEventProvenance;
use crate::event::{ChainEvent, ChainPayload};
use crate::id::{CompositeId, StageId};
use crate::metrics::snapshots::{ContractMetricsSnapshot, ContractViolationCauseLabel};
use crate::JournalRecord;
use crate::{EventId, EventType};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

/// Which side of a named composite boundary a physical edge crosses.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BoundaryDirection {
    Inbound,
    Outbound,
}

impl BoundaryDirection {
    pub const fn as_str(self) -> &'static str {
        match self {
            BoundaryDirection::Inbound => "inbound",
            BoundaryDirection::Outbound => "outbound",
        }
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeBoundarySpec {
    pub name: String,
    pub member: StageId,
    pub payload_event_types: Vec<EventType>,
}

impl CompositeBoundarySpec {
    pub fn accepts(&self, event_type: &str) -> bool {
        self.payload_event_types
            .iter()
            .any(|candidate| candidate.as_str() == event_type)
    }
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeBoundaryEdge {
    pub name: String,
    pub direction: BoundaryDirection,
    pub member: StageId,
    pub peer: StageId,
    pub upstream: StageId,
    pub downstream: StageId,
}

#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeBoundary {
    pub composite_id: CompositeId,
    pub members: Vec<StageId>,
    pub inputs: Vec<CompositeBoundarySpec>,
    pub outputs: Vec<CompositeBoundarySpec>,
    pub edges: Vec<CompositeBoundaryEdge>,
}

impl CompositeBoundary {
    fn declared(&self) -> impl Iterator<Item = (BoundaryDirection, &CompositeBoundarySpec)> {
        self.inputs
            .iter()
            .map(|spec| (BoundaryDirection::Inbound, spec))
            .chain(
                self.outputs
                    .iter()
                    .map(|spec| (BoundaryDirection::Outbound, spec)),
            )
    }
}

#[doc(hidden)]
pub trait BoundaryMetricsView {
    fn data_inputs(&self, member: StageId, upstream: StageId, event_type: &EventType) -> u64;
    fn data_outputs(&self, member: StageId, event_type: &EventType) -> u64;
    fn errors(&self, member: StageId) -> u64;
}

/// `CompositeBoundaryTraffic` holds the count of the Data facts that cross one
/// input or one output of a composite.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeBoundaryTraffic {
    pub composite: CompositeId,
    pub name: String,
    pub direction: BoundaryDirection,
    pub events_total: u64,
}

impl CompositeBoundaryTraffic {
    /// `CompositeBoundaryTraffic::new` makes the count of one input or one
    /// output for an exporter.
    pub fn new(
        composite: CompositeId,
        name: impl Into<String>,
        direction: BoundaryDirection,
        events_total: u64,
    ) -> Self {
        Self {
            composite,
            name: name.into(),
            direction,
            events_total,
        }
    }

    #[doc(hidden)]
    pub fn project(boundary: &CompositeBoundary, metrics: &impl BoundaryMetricsView) -> Vec<Self> {
        let mut projected = Vec::new();

        for (direction, spec) in boundary.declared() {
            let edges: Vec<_> = boundary
                .edges
                .iter()
                .filter(|edge| edge.name == spec.name && edge.direction == direction)
                .collect();

            if edges.is_empty() {
                continue;
            }

            let events_total = match direction {
                BoundaryDirection::Inbound => {
                    let unique_upstreams: HashSet<StageId> =
                        edges.iter().map(|edge| edge.upstream).collect();
                    unique_upstreams
                        .into_iter()
                        .flat_map(|upstream| {
                            spec.payload_event_types
                                .iter()
                                .map(move |event_type| (upstream, event_type))
                        })
                        .map(|(upstream, event_type)| {
                            metrics.data_inputs(spec.member, upstream, event_type)
                        })
                        .fold(0, u64::saturating_add)
                }
                BoundaryDirection::Outbound => spec
                    .payload_event_types
                    .iter()
                    .map(|event_type| metrics.data_outputs(spec.member, event_type))
                    .fold(0, u64::saturating_add),
            };

            projected.push(Self {
                composite: boundary.composite_id.clone(),
                name: spec.name.clone(),
                direction,
                events_total,
            });
        }

        projected.sort_by(|left, right| {
            (left.direction.as_str(), left.name.as_str())
                .cmp(&(right.direction.as_str(), right.name.as_str()))
        });
        projected
    }
}

/// Component-health volume for all members of one composite. This is not an
/// inferred failed-activation count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeMemberHealth {
    pub composite: CompositeId,
    pub member_errors_total: u64,
}

impl CompositeMemberHealth {
    /// Construct one exporter-facing member-health snapshot.
    pub fn new(composite: CompositeId, member_errors_total: u64) -> Self {
        Self {
            composite,
            member_errors_total,
        }
    }

    #[doc(hidden)]
    pub fn project(boundary: &CompositeBoundary, metrics: &impl BoundaryMetricsView) -> Self {
        Self {
            composite: boundary.composite_id.clone(),
            member_errors_total: boundary
                .members
                .iter()
                .map(|member| metrics.errors(*member))
                .fold(0, u64::saturating_add),
        }
    }
}

/// `CompositeContract` holds the contract facts of one composite boundary
/// edge, with the name of its input or output, its selected event type and its
/// logical feed role.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeContract {
    pub composite: CompositeId,
    pub name: String,
    pub peer: StageId,
    pub direction: BoundaryDirection,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_event_type: Option<crate::EventDescriptor>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub feed_role: Option<SystemFeedRole>,
    pub results: Vec<(ContractName, ContractResultStatusLabel, u64)>,
    pub violations: Vec<(ContractName, ContractViolationCauseLabel, u64)>,
    pub reader_seq: Option<u64>,
    pub advertised_writer_seq: Option<u64>,
}

type ContractProjectionKey = (
    StageId,
    BoundaryDirection,
    String,
    Option<crate::EventDescriptor>,
    Option<SystemFeedRole>,
);

impl CompositeContract {
    /// Construct an empty exporter-facing contract view for one exact boundary
    /// edge/feed identity. Result, violation, and sequence evidence may then be
    /// populated through the public fields or serde.
    pub fn new(
        composite: CompositeId,
        name: impl Into<String>,
        peer: StageId,
        direction: BoundaryDirection,
        selected_event_type: Option<crate::EventDescriptor>,
        feed_role: Option<SystemFeedRole>,
    ) -> Self {
        Self {
            composite,
            name: name.into(),
            peer,
            direction,
            selected_event_type,
            feed_role,
            results: Vec::new(),
            violations: Vec::new(),
            reader_seq: None,
            advertised_writer_seq: None,
        }
    }

    fn empty(composite: CompositeId, key: &ContractProjectionKey) -> Self {
        Self {
            composite,
            peer: key.0,
            direction: key.1,
            name: key.2.clone(),
            selected_event_type: key.3.clone(),
            feed_role: key.4,
            results: Vec::new(),
            violations: Vec::new(),
            reader_seq: None,
            advertised_writer_seq: None,
        }
    }

    /// Relabel only exact physical edges in the durable graph cut. Internal
    /// member edges and unrelated edges cannot be classified accidentally.
    #[doc(hidden)]
    pub fn project(boundary: &CompositeBoundary, contracts: &ContractMetricsSnapshot) -> Vec<Self> {
        let classify = |upstream: StageId, downstream: StageId| {
            boundary
                .edges
                .iter()
                .find(|edge| edge.upstream == upstream && edge.downstream == downstream)
                .map(|edge| (edge.peer, edge.direction, edge.name.clone()))
        };

        let key_for = |edge: &crate::metrics::snapshots::ContractMetricEdgeKey| {
            let (peer, direction, name) = classify(edge.upstream, edge.downstream)?;
            Some((
                peer,
                direction,
                name,
                edge.selected_event_type.clone(),
                edge.feed_role,
            ))
        };

        let mut projected: HashMap<ContractProjectionKey, CompositeContract> = HashMap::new();

        for (result, count) in &contracts.results_total {
            if let Some(key) = key_for(&result.edge) {
                projected
                    .entry(key.clone())
                    .or_insert_with(|| Self::empty(boundary.composite_id.clone(), &key))
                    .results
                    .push((result.edge.contract.clone(), result.status, *count));
            }
        }
        for (violation, count) in &contracts.violations_total {
            if let Some(key) = key_for(&violation.edge) {
                projected
                    .entry(key.clone())
                    .or_insert_with(|| Self::empty(boundary.composite_id.clone(), &key))
                    .violations
                    .push((
                        violation.edge.contract.clone(),
                        violation.cause.clone(),
                        *count,
                    ));
            }
        }
        for (edge, seq) in &contracts.reader_seq {
            if let Some(key) = key_for(edge) {
                let entry = projected
                    .entry(key.clone())
                    .or_insert_with(|| Self::empty(boundary.composite_id.clone(), &key));
                entry.reader_seq = Some(entry.reader_seq.map_or(*seq, |current| current.max(*seq)));
            }
        }
        for (edge, seq) in &contracts.advertised_writer_seq {
            if let Some(key) = key_for(edge) {
                let entry = projected
                    .entry(key.clone())
                    .or_insert_with(|| Self::empty(boundary.composite_id.clone(), &key));
                entry.advertised_writer_seq = Some(
                    entry
                        .advertised_writer_seq
                        .map_or(*seq, |current| current.max(*seq)),
                );
            }
        }

        let mut result: Vec<_> = projected.into_values().collect();
        for entry in &mut result {
            entry.results.sort_by(|left, right| {
                (left.0.as_str(), left.1.as_str()).cmp(&(right.0.as_str(), right.1.as_str()))
            });
            entry.violations.sort_by(|left, right| {
                (left.0.as_str(), left.1.as_str()).cmp(&(right.0.as_str(), right.1.as_str()))
            });
        }
        result.sort_by(|left, right| {
            (
                left.direction.as_str(),
                left.name.as_str(),
                left.peer,
                left.selected_event_type.as_ref(),
                left.feed_role.map(SystemFeedRole::as_str),
            )
                .cmp(&(
                    right.direction.as_str(),
                    right.name.as_str(),
                    right.peer,
                    right.selected_event_type.as_ref(),
                    right.feed_role.map(SystemFeedRole::as_str),
                ))
        });
        result
    }
}

/// One cumulative Prometheus histogram bucket.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeDurationBucket {
    pub upper_bound_seconds: f64,
    pub cumulative_count: u64,
}

impl CompositeDurationBucket {
    pub fn new(upper_bound_seconds: f64, cumulative_count: u64) -> Self {
        Self {
            upper_bound_seconds,
            cumulative_count,
        }
    }
}

/// `CompositeDurationHistogram` holds, as a histogram, the durations from one
/// input to one output of a composite.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeDurationHistogram {
    pub composite: CompositeId,
    pub input: String,
    pub output: String,
    pub buckets: Vec<CompositeDurationBucket>,
    pub count: u64,
    pub sum_seconds: f64,
}

impl CompositeDurationHistogram {
    pub fn new(
        composite: CompositeId,
        input: impl Into<String>,
        output: impl Into<String>,
        buckets: Vec<CompositeDurationBucket>,
        count: u64,
        sum_seconds: f64,
    ) -> Self {
        Self {
            composite,
            input: input.into(),
            output: output.into(),
            buckets,
            count,
            sum_seconds,
        }
    }
}

/// Rejected duration evidence. Reasons are a fixed vocabulary and all identity
/// labels come from the topology manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompositeDurationInvalid {
    pub composite: CompositeId,
    pub input: String,
    pub output: String,
    pub reason: String,
    pub total: u64,
}

impl CompositeDurationInvalid {
    pub fn new(
        composite: CompositeId,
        input: impl Into<String>,
        output: impl Into<String>,
        reason: impl Into<String>,
        total: u64,
    ) -> Self {
        Self {
            composite,
            input: input.into(),
            output: output.into(),
            reason: reason.into(),
            total,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DurationSeriesKey {
    composite: CompositeId,
    input: String,
    output: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct DurationObservationKey {
    series: DurationSeriesKey,
    activation: EventId,
    exit_event: EventId,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct InvalidDurationKey {
    series: DurationSeriesKey,
    reason: &'static str,
}

#[derive(Debug, Clone)]
struct DurationHistogramState {
    cumulative_buckets: Vec<u64>,
    count: u64,
    sum_seconds: f64,
}

/// Replayable fold of output-boundary facts into exact paired histograms.
///
/// The seen set is a projection idempotency key, not an activation registry:
/// no entry waits in memory for an exit. Every observation is self-contained
/// on the durable exit fact through `CompositeActivationContext`.
#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CompositeDurationAccumulator {
    bucket_upper_bounds_seconds: Vec<f64>,
    histograms: HashMap<DurationSeriesKey, DurationHistogramState>,
    invalid: HashMap<InvalidDurationKey, u64>,
    seen: HashSet<DurationObservationKey>,
}

impl Default for CompositeDurationAccumulator {
    fn default() -> Self {
        Self::new(vec![
            0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0,
        ])
    }
}

impl CompositeDurationAccumulator {
    pub fn new(mut bucket_upper_bounds_seconds: Vec<f64>) -> Self {
        bucket_upper_bounds_seconds.retain(|bound| bound.is_finite() && *bound >= 0.0);
        bucket_upper_bounds_seconds.sort_by(f64::total_cmp);
        bucket_upper_bounds_seconds.dedup_by(|left, right| left.total_cmp(right).is_eq());
        Self {
            bucket_upper_bounds_seconds,
            histograms: HashMap::new(),
            invalid: HashMap::new(),
            seen: HashSet::new(),
        }
    }

    /// Observe one committed stage data-journal fact. Non-Data facts, internal
    /// traffic, unmatched output types, and facts without activation context do
    /// not produce observations.
    pub fn observe_event(
        &mut self,
        boundaries: &[CompositeBoundary],
        journal_stage: StageId,
        event: &ChainEvent,
    ) {
        if !event.is_typed_input() {
            return;
        }
        self.observe_provenance(boundaries, journal_stage, &event.envelope.provenance.event);
    }

    /// Fold a committed fact without rebuilding its authored event or copying its payload.
    pub fn observe_record(
        &mut self,
        boundaries: &[CompositeBoundary],
        journal_stage: StageId,
        record: &JournalRecord<ChainPayload>,
    ) {
        if record.is_typed_input() {
            self.observe_provenance(boundaries, journal_stage, &record.envelope.provenance.event);
        }
    }

    fn observe_provenance(
        &mut self,
        boundaries: &[CompositeBoundary],
        journal_stage: StageId,
        event: &ChainEventProvenance,
    ) {
        let event_type = &event.event_type;

        for boundary in boundaries {
            let outputs: Vec<_> = boundary
                .outputs
                .iter()
                .filter(|output| {
                    output.member == journal_stage
                        && output.accepts(event_type)
                        && boundary.edges.iter().any(|edge| {
                            edge.direction == BoundaryDirection::Outbound
                                && edge.name == output.name
                                && edge.member == journal_stage
                        })
                })
                .collect();
            if outputs.is_empty() {
                continue;
            }

            for activation in event
                .composite_activations
                .iter()
                .filter(|activation| activation.composite_id == boundary.composite_id)
            {
                let declared_input = boundary
                    .inputs
                    .iter()
                    .any(|input| input.name == activation.input);

                for output in &outputs {
                    let input = if declared_input {
                        activation.input.clone()
                    } else {
                        "<unknown>".to_string()
                    };
                    let series = DurationSeriesKey {
                        composite: boundary.composite_id.clone(),
                        input,
                        output: output.name.clone(),
                    };
                    let observation = DurationObservationKey {
                        series: series.clone(),
                        activation: activation.activation,
                        exit_event: event.id,
                    };
                    if !self.seen.insert(observation) {
                        continue;
                    }

                    if !declared_input {
                        let total = self
                            .invalid
                            .entry(InvalidDurationKey {
                                series,
                                reason: "unknown_input",
                            })
                            .or_insert(0);
                        *total = total.saturating_add(1);
                        continue;
                    }

                    let Some(duration_ms) = event
                        .processing
                        .event_time
                        .checked_sub(activation.entered_at_ms)
                    else {
                        let total = self
                            .invalid
                            .entry(InvalidDurationKey {
                                series,
                                reason: "exit_precedes_entry",
                            })
                            .or_insert(0);
                        *total = total.saturating_add(1);
                        continue;
                    };

                    let duration_seconds = duration_ms as f64 / 1_000.0;
                    let histogram =
                        self.histograms
                            .entry(series)
                            .or_insert_with(|| DurationHistogramState {
                                cumulative_buckets: vec![0; self.bucket_upper_bounds_seconds.len()],
                                count: 0,
                                sum_seconds: 0.0,
                            });
                    for (index, upper_bound) in self.bucket_upper_bounds_seconds.iter().enumerate()
                    {
                        if duration_seconds <= *upper_bound {
                            histogram.cumulative_buckets[index] =
                                histogram.cumulative_buckets[index].saturating_add(1);
                        }
                    }
                    histogram.count = histogram.count.saturating_add(1);
                    histogram.sum_seconds += duration_seconds;
                }
            }
        }
    }

    pub fn histograms(&self) -> Vec<CompositeDurationHistogram> {
        let mut snapshots: Vec<_> = self
            .histograms
            .iter()
            .map(|(key, state)| CompositeDurationHistogram {
                composite: key.composite.clone(),
                input: key.input.clone(),
                output: key.output.clone(),
                buckets: self
                    .bucket_upper_bounds_seconds
                    .iter()
                    .zip(&state.cumulative_buckets)
                    .map(
                        |(upper_bound_seconds, cumulative_count)| CompositeDurationBucket {
                            upper_bound_seconds: *upper_bound_seconds,
                            cumulative_count: *cumulative_count,
                        },
                    )
                    .collect(),
                count: state.count,
                sum_seconds: state.sum_seconds,
            })
            .collect();
        snapshots.sort_by(|left, right| {
            (
                left.composite.as_str(),
                left.input.as_str(),
                left.output.as_str(),
            )
                .cmp(&(
                    right.composite.as_str(),
                    right.input.as_str(),
                    right.output.as_str(),
                ))
        });
        snapshots
    }

    pub fn invalid_evidence(&self) -> Vec<CompositeDurationInvalid> {
        let mut snapshots: Vec<_> = self
            .invalid
            .iter()
            .map(|(key, total)| CompositeDurationInvalid {
                composite: key.series.composite.clone(),
                input: key.series.input.clone(),
                output: key.series.output.clone(),
                reason: key.reason.to_string(),
                total: *total,
            })
            .collect();
        snapshots.sort_by(|left, right| {
            (
                left.composite.as_str(),
                left.input.as_str(),
                left.output.as_str(),
                left.reason.as_str(),
            )
                .cmp(&(
                    right.composite.as_str(),
                    right.input.as_str(),
                    right.output.as_str(),
                    right.reason.as_str(),
                ))
        });
        snapshots
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::payloads::system_payload::SystemFeedRole;
    use crate::event::provenance::CompositeActivationContext;
    use crate::event::{ChainEventFactory, ChainPayload, WriterId};
    use crate::metrics::snapshots::{ContractMetricEdgeKey, ContractMetricResultKey};
    use serde_json::json;

    #[derive(Default)]
    struct FakeMetrics {
        inputs: HashMap<(StageId, StageId, EventType), u64>,
        outputs: HashMap<(StageId, EventType), u64>,
        errors: HashMap<StageId, u64>,
    }

    impl BoundaryMetricsView for FakeMetrics {
        fn data_inputs(&self, member: StageId, upstream: StageId, event_type: &EventType) -> u64 {
            self.inputs
                .get(&(member, upstream, event_type.clone()))
                .copied()
                .unwrap_or(0)
        }

        fn data_outputs(&self, member: StageId, event_type: &EventType) -> u64 {
            self.outputs
                .get(&(member, event_type.clone()))
                .copied()
                .unwrap_or(0)
        }

        fn errors(&self, member: StageId) -> u64 {
            self.errors.get(&member).copied().unwrap_or(0)
        }
    }

    fn boundary() -> (
        CompositeBoundary,
        StageId,
        StageId,
        StageId,
        StageId,
        StageId,
    ) {
        let input = StageId::new();
        let success = StageId::new();
        let failed = StageId::new();
        let producer = StageId::new();
        let consumer = StageId::new();
        let composite_id = CompositeId::new("saga:checkout");
        (
            CompositeBoundary {
                composite_id,
                members: vec![input, success, failed],
                inputs: vec![CompositeBoundarySpec {
                    name: "commands".into(),
                    member: input,
                    payload_event_types: vec![EventType::from("checkout.command")],
                }],
                outputs: vec![
                    CompositeBoundarySpec {
                        name: "completed".into(),
                        member: success,
                        payload_event_types: vec![EventType::from("checkout.completed")],
                    },
                    CompositeBoundarySpec {
                        name: "failed".into(),
                        member: failed,
                        payload_event_types: vec![EventType::from("checkout.failed")],
                    },
                ],
                edges: vec![
                    CompositeBoundaryEdge {
                        name: "commands".into(),
                        direction: BoundaryDirection::Inbound,
                        member: input,
                        peer: producer,
                        upstream: producer,
                        downstream: input,
                    },
                    CompositeBoundaryEdge {
                        name: "completed".into(),
                        direction: BoundaryDirection::Outbound,
                        member: success,
                        peer: consumer,
                        upstream: success,
                        downstream: consumer,
                    },
                    CompositeBoundaryEdge {
                        name: "failed".into(),
                        direction: BoundaryDirection::Outbound,
                        member: failed,
                        peer: consumer,
                        upstream: failed,
                        downstream: consumer,
                    },
                ],
            },
            input,
            success,
            failed,
            producer,
            consumer,
        )
    }

    #[test]
    fn boundary_traffic_counts_exact_cut() {
        let (boundary, input, success, failed, producer, _) = boundary();
        let mut metrics = FakeMetrics::default();
        metrics
            .inputs
            .insert((input, producer, EventType::from("checkout.command")), 11);
        metrics
            .inputs
            .insert((input, success, EventType::from("checkout.command")), 99);
        metrics
            .outputs
            .insert((success, EventType::from("checkout.completed")), 7);
        metrics
            .outputs
            .insert((failed, EventType::from("checkout.failed")), 4);

        let projected = CompositeBoundaryTraffic::project(&boundary, &metrics);
        assert_eq!(projected.len(), 3);
        assert_eq!(projected[0].name, "commands");
        assert_eq!(projected[0].events_total, 11);
        assert_eq!(projected[1].name, "completed");
        assert_eq!(projected[1].events_total, 7);
        assert_eq!(projected[2].name, "failed");
        assert_eq!(projected[2].events_total, 4);
    }

    #[test]
    fn outbound_fanout_counts_one_authored_fact_once() {
        let (mut boundary, _, success, _, _, consumer) = boundary();
        let second_consumer = StageId::new();
        boundary.edges.push(CompositeBoundaryEdge {
            name: "completed".into(),
            direction: BoundaryDirection::Outbound,
            member: success,
            peer: second_consumer,
            upstream: success,
            downstream: second_consumer,
        });
        let mut metrics = FakeMetrics::default();
        metrics
            .outputs
            .insert((success, EventType::from("checkout.completed")), 7);
        let completed = CompositeBoundaryTraffic::project(&boundary, &metrics)
            .into_iter()
            .find(|metric| metric.name == "completed")
            .unwrap();
        assert_eq!(completed.events_total, 7);
        assert_ne!(consumer, boundary.edges.last().unwrap().peer);
    }

    #[test]
    fn inbound_fanin_sums_exact_admissions_from_each_bound_peer() {
        let (mut boundary, input, _, _, producer, _) = boundary();
        let second_producer = StageId::new();
        boundary.edges.push(CompositeBoundaryEdge {
            name: "commands".into(),
            direction: BoundaryDirection::Inbound,
            member: input,
            peer: second_producer,
            upstream: second_producer,
            downstream: input,
        });
        let event_type = crate::EventDescriptor {
            event_kind: crate::event::payloads::chain_payload::EventKind::Fact,
            event_type: "checkout.command".into(),
            payload_schema_version: std::num::NonZeroU32::MIN,
        };
        let mut metrics = FakeMetrics::default();
        metrics
            .inputs
            .insert((input, producer, event_type.event_type.clone()), 4);
        metrics
            .inputs
            .insert((input, second_producer, event_type.event_type), 6);

        let commands = CompositeBoundaryTraffic::project(&boundary, &metrics)
            .into_iter()
            .find(|metric| metric.name == "commands")
            .unwrap();
        assert_eq!(commands.events_total, 10);
    }

    #[test]
    fn contracts_require_an_exact_cut_edge_and_preserve_feed_identity() {
        let (boundary, input, success, _, producer, consumer) = boundary();
        let mut contracts = ContractMetricsSnapshot::default();
        let edge = ContractMetricEdgeKey {
            upstream: producer,
            downstream: input,
            contract: ContractName::new("TransportContract"),
            selected_event_type: Some(crate::EventDescriptor {
                event_kind: crate::event::payloads::chain_payload::EventKind::Fact,
                event_type: "checkout.command".into(),
                payload_schema_version: std::num::NonZeroU32::MIN,
            }),
            feed_role: Some(SystemFeedRole::Input),
        };
        contracts.results_total.insert(
            ContractMetricResultKey {
                edge: edge.clone(),
                status: ContractResultStatusLabel::Passed,
            },
            3,
        );
        // Touching a boundary member is insufficient: this internal edge is
        // absent from the durable cut and must not be relabelled.
        contracts.results_total.insert(
            ContractMetricResultKey {
                edge: ContractMetricEdgeKey {
                    upstream: input,
                    downstream: success,
                    ..edge
                },
                status: ContractResultStatusLabel::Passed,
            },
            99,
        );

        let projected = CompositeContract::project(&boundary, &contracts);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected[0].name, "commands");
        assert_eq!(projected[0].peer, producer);
        assert_eq!(
            projected[0].selected_event_type,
            Some(crate::EventDescriptor {
                event_kind: crate::event::payloads::chain_payload::EventKind::Fact,
                event_type: "checkout.command".into(),
                payload_schema_version: std::num::NonZeroU32::MIN
            })
        );
        assert_eq!(projected[0].feed_role, Some(SystemFeedRole::Input));
        assert_eq!(projected[0].results[0].2, 3);
        assert_ne!(consumer, producer);
    }

    fn exit_event(
        boundary: &CompositeBoundary,
        exit_member: StageId,
        event_type: &str,
        entered_at_ms: u64,
        exited_at_ms: u64,
    ) -> ChainEvent {
        let mut entry = ChainEventFactory::data_event(
            WriterId::Stage(StageId::new()),
            "checkout.command",
            std::num::NonZeroU32::MIN,
            json!({}),
        );
        entry.processing.event_time = entered_at_ms;
        let activation = entry.id;
        entry = entry
            .try_with_composite_activations(vec![CompositeActivationContext::new(
                boundary.composite_id.clone(),
                activation,
                "commands",
                entered_at_ms,
            )])
            .unwrap();
        let mut exit = ChainEventFactory::data_event(
            WriterId::Stage(exit_member),
            event_type,
            std::num::NonZeroU32::MIN,
            json!({}),
        );
        exit.processing.event_time = exited_at_ms;
        exit.try_with_composite_activations(entry.composite_activations().to_vec())
            .unwrap()
    }

    #[test]
    fn duration_is_exact_replay_idempotent_and_negative_time_is_invalid() {
        let (boundary, _, success, failed, _, _) = boundary();
        let valid = exit_event(&boundary, success, "checkout.completed", 1_000, 1_250);
        let mut second_exit = valid.clone();
        second_exit.id = EventId::new();
        second_exit.processing.event_time = 1_300;
        let invalid = exit_event(&boundary, failed, "checkout.failed", 2_000, 1_900);
        let mut accumulator = CompositeDurationAccumulator::new(vec![0.1, 0.25, 1.0]);
        accumulator.observe_event(std::slice::from_ref(&boundary), success, &valid);
        accumulator.observe_event(std::slice::from_ref(&boundary), success, &valid);
        accumulator.observe_event(std::slice::from_ref(&boundary), success, &second_exit);
        accumulator.observe_event(std::slice::from_ref(&boundary), failed, &invalid);

        let histograms = accumulator.histograms();
        assert_eq!(histograms.len(), 1);
        assert_eq!(histograms[0].input, "commands");
        assert_eq!(histograms[0].output, "completed");
        assert_eq!(histograms[0].count, 2);
        assert!((histograms[0].sum_seconds - 0.55).abs() < f64::EPSILON * 4.0);
        assert_eq!(
            histograms[0]
                .buckets
                .iter()
                .map(|bucket| bucket.cumulative_count)
                .collect::<Vec<_>>(),
            vec![0, 1, 2]
        );

        let invalid = accumulator.invalid_evidence();
        assert_eq!(invalid.len(), 1);
        assert_eq!(invalid[0].output, "failed");
        assert_eq!(invalid[0].reason, "exit_precedes_entry");
        assert_eq!(invalid[0].total, 1);
    }

    #[test]
    fn default_duration_buckets_are_the_stable_prometheus_contract() {
        let (boundary, _, success, _, _, _) = boundary();
        let valid = exit_event(&boundary, success, "checkout.completed", 1_000, 1_250);
        let mut accumulator = CompositeDurationAccumulator::default();
        accumulator.observe_event(std::slice::from_ref(&boundary), success, &valid);

        let histograms = accumulator.histograms();
        let bounds: Vec<_> = histograms[0]
            .buckets
            .iter()
            .map(|bucket| bucket.upper_bound_seconds)
            .collect();
        assert_eq!(
            bounds,
            vec![
                0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
                300.0,
            ]
        );
    }

    #[test]
    fn duration_excludes_signals_unmatched_data_and_internal_member_output() {
        let (boundary, input, success, _, _, _) = boundary();
        let mut unmatched = exit_event(&boundary, success, "internal.fact", 10, 20);
        unmatched.payload = ChainPayload::FlowControl(
            crate::event::payloads::flow_control_payload::FlowControlPayload::Drain,
        );
        let internal = exit_event(&boundary, input, "checkout.command", 10, 20);
        let mut accumulator = CompositeDurationAccumulator::default();
        accumulator.observe_event(std::slice::from_ref(&boundary), success, &unmatched);
        accumulator.observe_event(std::slice::from_ref(&boundary), input, &internal);
        assert!(accumulator.histograms().is_empty());
        assert!(accumulator.invalid_evidence().is_empty());
    }
}
