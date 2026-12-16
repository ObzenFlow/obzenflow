// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Composite lowering during `flow!` materialisation (FLOWIP-128a).
//!
//! `lower_composites` is the phase transition: it consumes `FlowMember`s and
//! returns pure stage descriptors, so post-lowering code cannot name a
//! composite. Expansion content is validated in `composition::finish`;
//! this module validates cross-composite collisions and rewrites external
//! edges through the inputs and outputs of each composite. Lowering binds each
//! edge into a composite to its input. It resolves each edge out of a composite
//! by the declared input type of the downstream stage, with the default output
//! as the fallback. The build fails on an ambiguous edge.

use crate::dsl::composition::{
    CompositeBuildContext, CompositeBuildError, CompositeExpansion, FlowMember, OutputResolveError,
    ResolvedBoundary, ResolvedBoundarySpec, ResolvedInternalFeed,
};
use crate::dsl::stage_descriptor::StageDescriptor;
use crate::dsl::topology::{
    role_edges, validate_authored, AuthoredConnection, JoinRole, LoweredFlow,
};
use crate::dsl::typing::TypeHint;
use crate::dsl::FlowBuildError;
use obzenflow_topology::{CompositeBoundaryRef, EdgeKind, StageSubgraphMembership};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone)]
pub struct SubgraphInternalEdgeSpec {
    pub from_stage: String,
    pub to_stage: String,
    /// Lane label (D3); serialized to the internal edge's `role` field.
    pub role: String,
}

#[derive(Debug, Clone)]
pub struct TopologySubgraphSpec {
    pub subgraph_id: String,
    pub kind: String,
    pub binding: String,
    pub label: String,
    pub member_stage_names: Vec<String>,
    pub internal_edges: Vec<SubgraphInternalEdgeSpec>,
    pub entry_stage_names: Vec<String>,
    pub exit_stage_names: Vec<String>,
    pub parent_subgraph_id: Option<String>,
    pub collapsible: bool,
    pub schema_version: u32,
    pub inputs: Vec<ResolvedBoundarySpec>,
    pub outputs: Vec<ResolvedBoundarySpec>,
}

/// `BoundaryEdgeBindingSpec` contains the composite output that an edge leaves
/// and the composite input that the edge enters. Lowering sets them when it
/// rewrites the edge to its physical member edge, and the flow build writes them
/// on the edge of the topology.
#[derive(Debug, Clone)]
pub struct BoundaryEdgeBindingSpec {
    pub from_stage: String,
    pub to_stage: String,
    pub kind: EdgeKind,
    pub from_output: Option<CompositeBoundaryRef>,
    pub to_input: Option<CompositeBoundaryRef>,
}

#[derive(Default)]
pub struct LoweringArtifacts {
    pub stage_subgraphs: HashMap<String, StageSubgraphMembership>,
    pub subgraphs: Vec<TopologySubgraphSpec>,
    /// Declared internal feeds, member-stage resolved (D3); consumed by
    /// feed-plan derivation and edge validation.
    pub internal_feeds: Vec<ResolvedInternalFeed>,
    /// Composite boundaries keyed by authored binding for role-directed
    /// resolution and boundary diagnostics.
    pub boundaries: HashMap<String, ResolvedBoundary>,
    pub boundary_edges: Vec<BoundaryEdgeBindingSpec>,
}

fn build_error(message: String) -> FlowBuildError {
    FlowBuildError::StageResourcesFailed(message)
}

/// Resolve outputs against the downstream input contract, using the authored
/// catalog or stream role when the downstream is a join.
fn downstream_input_hint(
    stages: &HashMap<String, Box<dyn StageDescriptor>>,
    downstream: &str,
    role: Option<JoinRole>,
) -> Option<TypeHint> {
    let metadata = stages.get(downstream)?.typing_metadata()?;
    if role == Some(JoinRole::Catalog) {
        return Some(metadata.reference_type.clone());
    }
    if matches!(metadata.input_type, TypeHint::Exact { .. }) {
        return Some(metadata.input_type.clone());
    }
    if matches!(metadata.stream_type, TypeHint::Exact { .. }) {
        return Some(metadata.stream_type.clone());
    }
    None
}

pub fn lower_composites(
    members: HashMap<String, FlowMember>,
    authored: Vec<AuthoredConnection>,
) -> Result<LoweredFlow, FlowBuildError> {
    if let Some(binding) = members
        .iter()
        .find_map(|(binding, member)| matches!(member, FlowMember::Ai(_)).then_some(binding))
    {
        return Err(build_error(format!(
            "ai! stage '{binding}' reached composite lowering before its model was bound"
        )));
    }
    let bindings = members
        .iter()
        .map(|(name, member)| {
            let descriptor = match member {
                FlowMember::Stage(stage) => Some(stage.as_ref()),
                FlowMember::Composite(_) | FlowMember::Ai(_) => None,
            };
            (name.as_str(), descriptor)
        })
        .collect();
    validate_authored(&authored, &bindings).map_err(build_error)?;
    let mut external_edges = role_edges(authored);
    let mut connections = Vec::new();
    let mut join_catalogs = HashMap::new();
    let mut stages: HashMap<String, Box<dyn StageDescriptor>> = HashMap::new();
    let mut composites: Vec<(
        String,
        Box<dyn crate::dsl::composition::CompositeDescriptor>,
    )> = Vec::new();

    for (binding, member) in members {
        match member {
            FlowMember::Stage(descriptor) => {
                stages.insert(binding, descriptor);
            }
            FlowMember::Composite(descriptor) => composites.push((binding, descriptor)),
            FlowMember::Ai(_) => unreachable!("ai! stages were refused above"),
        }
    }

    // Deterministic lowering order (A2): artifacts and edge appends must not
    // depend on map iteration.
    composites.sort_by(|left, right| left.0.cmp(&right.0));

    // Expand everything first so composite-to-composite edges can resolve
    // against both boundaries.
    let mut expansions: Vec<(String, CompositeExpansion)> = Vec::new();
    for (binding, descriptor) in composites {
        let kind = descriptor.kind();
        let schema_version = descriptor.schema_version();
        let mut ctx = CompositeBuildContext::new(kind);
        descriptor
            .expand(&mut ctx)
            .map_err(CompositeBuildError::into_flow_build_error)?;
        let expansion = ctx
            .finish(&binding, schema_version)
            .map_err(|err| build_error(err.to_string()))?;
        expansions.push((binding, expansion));
    }

    // Cross-collision check: member names against outer stages and against
    // other expansions (intra-expansion duplicates are duplicate roles,
    // already rejected by finish).
    let mut reserved: HashSet<String> = stages.keys().cloned().collect();
    for (binding, expansion) in &expansions {
        if reserved.contains(binding.as_str()) {
            return Err(build_error(format!(
                "composite '{binding}': lowering collision: a stage already uses the binding name"
            )));
        }
        for member in &expansion.members {
            if !reserved.insert(member.stage_name.clone()) {
                return Err(build_error(format!(
                    "composite '{binding}': lowering collision: member stage '{}' already exists",
                    member.stage_name
                )));
            }
        }
    }

    let mut artifacts = LoweringArtifacts::default();

    // Capture manifest data, then merge member stages and internal edges.
    for (binding, mut expansion) in expansions {
        let subgraph_id = format!("{}:{binding}", expansion.kind);
        expansion.boundary.subgraph_id = subgraph_id.clone();

        let mut member_stage_names = Vec::with_capacity(expansion.members.len());
        let mut entry_stage_names = Vec::new();
        let mut exit_stage_names = Vec::new();
        for member in &expansion.members {
            member_stage_names.push(member.stage_name.clone());
            if member.is_entry {
                entry_stage_names.push(member.stage_name.clone());
            }
            if member.is_exit {
                exit_stage_names.push(member.stage_name.clone());
            }

            let mut membership = StageSubgraphMembership::new(
                subgraph_id.clone(),
                expansion.kind,
                binding.clone(),
                member.role.clone(),
                member.order,
                member.is_entry,
                member.is_exit,
            );
            if let Some(class) = &member.class {
                membership = membership.with_class(class.clone());
            }
            artifacts
                .stage_subgraphs
                .insert(member.stage_name.clone(), membership);
        }

        let internal_edges = expansion
            .internal_edges
            .iter()
            .map(|(from, to, lane)| SubgraphInternalEdgeSpec {
                from_stage: from.clone(),
                to_stage: to.clone(),
                role: lane.clone(),
            })
            .collect();

        artifacts.subgraphs.push(TopologySubgraphSpec {
            subgraph_id: subgraph_id.clone(),
            kind: expansion.kind.to_string(),
            binding: binding.clone(),
            label: binding.clone(),
            member_stage_names,
            internal_edges,
            entry_stage_names,
            exit_stage_names,
            parent_subgraph_id: None,
            collapsible: true,
            schema_version: expansion.schema_version,
            inputs: expansion.boundary.inputs.clone(),
            outputs: expansion.boundary.outputs.clone(),
        });

        artifacts.internal_feeds.extend(expansion.feeds);
        artifacts
            .boundaries
            .insert(binding.clone(), expansion.boundary);

        join_catalogs.extend(expansion.join_catalogs);
        for (from, to, _lane) in &expansion.internal_edges {
            connections.push((from.clone(), to.clone(), EdgeKind::Forward));
        }
        for member in expansion.members {
            stages.insert(member.stage_name, member.descriptor);
        }
    }

    for edge in &mut external_edges {
        let (from, to, kind) = (&mut edge.from, &mut edge.to, &edge.kind);
        let mut to_input = None;
        if let Some(boundary) = artifacts.boundaries.get(to.as_str()) {
            let input = boundary.input();
            to_input = Some(CompositeBoundaryRef::new(
                boundary.subgraph_id.clone(),
                input.name.clone(),
            ));
            *to = input.stage_name.clone();
        }
        let mut from_output = None;
        if let Some(boundary) = artifacts.boundaries.get(from.as_str()) {
            let binding = from.clone();
            let hint = downstream_input_hint(&stages, to, edge.role);
            let output = boundary
                .resolve_output(hint.as_ref())
                .map_err(|err| match err {
                    OutputResolveError::Ambiguous {
                        outputs,
                        input_display,
                    } => {
                        let listed = outputs
                            .iter()
                            .map(|output| format!("'{output}'"))
                            .collect::<Vec<_>>()
                            .join(" and ");
                        build_error(format!(
                            "composite '{binding}': ambiguous output for downstream '{to}' (its input type '{input_display}' matches outputs {listed}); bind explicitly via the composite's branch clause"
                        ))
                    }
                    OutputResolveError::NoDefaultOutput => build_error(format!(
                        "composite '{binding}': no default output for downstream '{to}'"
                    )),
                })?;
            from_output = Some(CompositeBoundaryRef::new(
                boundary.subgraph_id.clone(),
                output.name.clone(),
            ));
            *from = output.stage_name.clone();
        }
        if edge.role == Some(JoinRole::Catalog) {
            join_catalogs.insert(to.clone(), from.clone());
        }
        if from_output.is_some() || to_input.is_some() {
            artifacts.boundary_edges.push(BoundaryEdgeBindingSpec {
                from_stage: from.clone(),
                to_stage: to.clone(),
                kind: *kind,
                from_output,
                to_input,
            });
        }
    }

    for edge in &external_edges {
        if edge.role == Some(JoinRole::Stream) && join_catalogs.get(&edge.to) == Some(&edge.from) {
            return Err(build_error(format!(
                "join '{}' resolves catalog and stream to the same producer '{}'",
                edge.to, edge.from
            )));
        }
    }
    let mut authored_edges: Vec<_> = external_edges
        .into_iter()
        .map(|edge| (edge.from, edge.to, edge.kind))
        .collect();
    authored_edges.extend(connections);
    Ok(LoweredFlow {
        stages,
        connections: authored_edges,
        artifacts,
        join_catalogs,
    })
}
