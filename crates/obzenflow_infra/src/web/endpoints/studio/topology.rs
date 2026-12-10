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
        let mut aliases = Vec::with_capacity(edge.crosses.len());
        for crossed in &edge.crosses {
            let subgraph = subgraphs.get(crossed.subgraph_id.as_str()).ok_or_else(|| {
                ManagedWebHostError::Implementation {
                    message: format!(
                        "edge {} -> {} references missing composite {}",
                        edge.from, edge.to, crossed.subgraph_id
                    ),
                    source: None,
                }
            })?;
            let direction = if subgraph
                .inputs
                .iter()
                .any(|input| input.name == crossed.name)
            {
                ContractBoundaryDirection::Inbound
            } else if subgraph
                .outputs
                .iter()
                .any(|output| output.name == crossed.name)
            {
                ContractBoundaryDirection::Outbound
            } else {
                return Err(ManagedWebHostError::Implementation {
                    message: format!(
                        "edge {} -> {} names input or output {}.{}, which the composite does not declare",
                        edge.from, edge.to, crossed.subgraph_id, crossed.name
                    ),
                    source: None,
                });
            };
            aliases.push(ContractBoundaryAlias {
                composite_id: obzenflow_core::id::CompositeId::new(crossed.subgraph_id.clone()),
                name: crossed.name.clone(),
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
