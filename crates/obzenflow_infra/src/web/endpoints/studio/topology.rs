// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::web::host_error::ManagedWebHostError;
use obzenflow_adapters::studio::{
    ContractBoundaryAlias, ContractBoundaryAliases, ContractBoundaryDirection,
};
use obzenflow_core::StageId;
use std::collections::HashMap;

pub(crate) fn contract_boundary_aliases(
    topology: &obzenflow_topology::Topology,
) -> Result<ContractBoundaryAliases, ManagedWebHostError> {
    topology.validate_composite_boundaries().map_err(|error| {
        ManagedWebHostError::Implementation {
            message: format!("invalid composite contract boundary projection: {error}"),
            source: Some(Box::new(error)),
        }
    })?;

    let subgraphs = topology
        .subgraphs()
        .iter()
        .map(|subgraph| (subgraph.subgraph_id.as_str(), subgraph))
        .collect::<HashMap<_, _>>();
    let mut by_edge = HashMap::new();

    for edge in topology.edges() {
        let named = [
            (
                ContractBoundaryDirection::Outbound,
                edge.from_output.as_ref(),
            ),
            (ContractBoundaryDirection::Inbound, edge.to_input.as_ref()),
        ];
        let mut aliases = Vec::with_capacity(named.len());
        for (direction, boundary) in named {
            let Some(boundary) = boundary else {
                continue;
            };
            let subgraph = subgraphs
                .get(boundary.subgraph_id.as_str())
                .ok_or_else(|| ManagedWebHostError::Implementation {
                    message: format!(
                        "edge {} -> {} references missing composite {}",
                        edge.from, edge.to, boundary.subgraph_id
                    ),
                    source: None,
                })?;
            let (side, declared) = match direction {
                ContractBoundaryDirection::Inbound => ("input", &subgraph.inputs),
                ContractBoundaryDirection::Outbound => ("output", &subgraph.outputs),
            };
            if !declared.iter().any(|spec| spec.name == boundary.name) {
                return Err(ManagedWebHostError::Implementation {
                    message: format!(
                        "edge {} -> {} names {side} {}.{}, which the composite does not declare",
                        edge.from, edge.to, boundary.subgraph_id, boundary.name
                    ),
                    source: None,
                });
            }
            aliases.push(ContractBoundaryAlias {
                composite_id: obzenflow_core::id::CompositeId::new(boundary.subgraph_id.clone()),
                name: boundary.name.clone(),
                direction,
            });
        }

        aliases.sort();
        aliases.dedup();
        if !aliases.is_empty() {
            by_edge.insert(
                (
                    StageId::from_ulid(edge.from.ulid()),
                    StageId::from_ulid(edge.to.ulid()),
                ),
                aliases,
            );
        }
    }

    Ok(ContractBoundaryAliases::new(by_edge))
}
