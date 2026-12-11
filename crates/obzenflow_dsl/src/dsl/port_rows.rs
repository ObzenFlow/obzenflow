// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::stage_descriptor::StageDescriptor;
use super::typing::TypeHint;
use obzenflow_core::ai::AiModelSpec;
use obzenflow_core::event::context::StageType;
use obzenflow_runtime::effects::{EffectDeclaration, EffectGuarantee, EffectOutcomeKind, PortKind};
use obzenflow_runtime::events::Events;
use obzenflow_runtime::systems::{self, BoundSystem, SystemGroup};
use obzenflow_topology::{
    Acks, ExternalPortInfo, PortRelation, PortRequest, RequestGuarantee, RequestOutcome,
    SystemAddress,
};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PortRow {
    pub(crate) info: ExternalPortInfo,
    group: RowGroup,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum RowGroup {
    System(SystemGroup),
    Address(String, SystemAddress),
}

#[derive(Default)]
pub(crate) struct SystemNumbers(HashMap<RowGroup, u32>);

impl SystemNumbers {
    pub(crate) fn number(&mut self, rows: Vec<PortRow>) -> Vec<ExternalPortInfo> {
        rows.into_iter()
            .map(|row| {
                let next = u32::try_from(self.0.len() + 1).unwrap_or(u32::MAX);
                let instance = *self.0.entry(row.group).or_insert(next);
                ExternalPortInfo {
                    instance,
                    ..row.info
                }
            })
            .collect()
    }
}

pub(crate) fn port_rows(descriptor: &dyn StageDescriptor) -> Vec<PortRow> {
    let declarations = descriptor.effect_declarations();
    let stage_type = descriptor.stage_type();
    if stage_type.is_source() {
        return source_row(descriptor, &declarations).into_iter().collect();
    }
    let relation = if stage_type == StageType::Sink {
        PortRelation::Delivers
    } else {
        PortRelation::Asks
    };
    let mut rows: Vec<PortRow> = Vec::new();
    for declaration in &declarations {
        let (Some(port), Some(system)) = (declaration.port(), declaration.system()) else {
            continue;
        };
        add(
            &mut rows,
            bound_row(relation, port, system),
            call(declaration),
        );
    }
    rows.extend(ai_rows(
        &descriptor.ai_model_families(),
        &descriptor.ai_model_specs(),
        &declarations,
    ));
    rows
}

fn source_row(
    descriptor: &dyn StageDescriptor,
    declarations: &[EffectDeclaration],
) -> Option<PortRow> {
    let system = descriptor.source_system()?;
    let mut row = match declarations.iter().find(|query| query.port().is_some()) {
        Some(query) => {
            let mut row = bound_row(PortRelation::Reads, query.port()?, &system);
            row.info.requests.push(read(query));
            row
        }
        None => {
            let mut row = bound_row(
                PortRelation::Receives,
                <dyn Events as PortKind>::NAME,
                &system,
            );
            row.info.requests = received(descriptor);
            row
        }
    };
    row.info.acks = Acks::System;
    Some(row)
}

fn add(rows: &mut Vec<PortRow>, row: PortRow, request: PortRequest) {
    match rows
        .iter_mut()
        .find(|known| known.info.port == row.info.port && known.group == row.group)
    {
        Some(known) => known.info.requests.push(request),
        None => {
            let mut row = row;
            row.info.requests.push(request);
            rows.push(row);
        }
    }
}

fn bound_row(relation: PortRelation, port: &str, system: &BoundSystem) -> PortRow {
    PortRow {
        info: ExternalPortInfo {
            relation,
            port: port.to_owned(),
            system: system.type_path().to_owned(),
            instance: 0,
            address: system.address().map(address),
            acks: match system.acks() {
                systems::Acks::System => Acks::System,
                systems::Acks::None => Acks::None,
            },
            requests: Vec::new(),
        },
        group: RowGroup::System(system.group()),
    }
}

fn address(address: &systems::SystemAddress) -> SystemAddress {
    match address {
        systems::SystemAddress::File(path) => SystemAddress::File(path.display().to_string()),
        systems::SystemAddress::Database {
            host,
            database,
            schema,
            table,
        } => SystemAddress::Database {
            host: host.clone(),
            database: database.clone(),
            schema: schema.clone(),
            table: table.clone(),
        },
        systems::SystemAddress::Route(route) => SystemAddress::Route(route.clone()),
        systems::SystemAddress::Server(server) => SystemAddress::Server(server.clone()),
        systems::SystemAddress::Model { endpoint, model } => SystemAddress::Model {
            endpoint: endpoint.clone(),
            model: model.clone(),
        },
    }
}

pub(crate) fn ai_rows(
    families: &[(&'static str, &'static str)],
    specs: &[AiModelSpec],
    declarations: &[EffectDeclaration],
) -> Vec<PortRow> {
    families
        .iter()
        .filter_map(|&(effect_type, port)| {
            let declaration = declarations
                .iter()
                .find(|declaration| declaration.effect_type() == effect_type)?;
            let spec = specs.iter().find(|spec| spec.effect_type == effect_type)?;
            let address = SystemAddress::Model {
                endpoint: spec.endpoint.clone(),
                model: spec.model.clone(),
            };
            Some(PortRow {
                info: ExternalPortInfo {
                    relation: PortRelation::Asks,
                    port: port.to_owned(),
                    system: spec.endpoint.clone(),
                    instance: 0,
                    address: Some(address.clone()),
                    acks: Acks::System,
                    requests: vec![call(declaration)],
                },
                group: RowGroup::Address(spec.endpoint.clone(), address),
            })
        })
        .collect()
}

fn read(query: &EffectDeclaration) -> PortRequest {
    PortRequest {
        effect_type: query.effect_type().to_owned(),
        method: query.method().map(str::to_owned),
        guarantee: None,
        outcome: None,
    }
}

fn received(descriptor: &dyn StageDescriptor) -> Vec<PortRequest> {
    descriptor
        .typing_metadata()
        .map(|typing| {
            typing
                .output_contract
                .iter()
                .filter_map(|hint| match hint {
                    TypeHint::Exact {
                        event_type: Some(event_type),
                        ..
                    } => Some(PortRequest {
                        effect_type: event_type.clone(),
                        method: None,
                        guarantee: None,
                        outcome: None,
                    }),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default()
}

fn call(declaration: &EffectDeclaration) -> PortRequest {
    PortRequest {
        effect_type: declaration.effect_type().to_owned(),
        method: declaration.method().map(str::to_owned),
        guarantee: Some(match declaration.guarantee() {
            EffectGuarantee::ExactlyOnceIdempotent
            | EffectGuarantee::ExactlyOnceKeyed
            | EffectGuarantee::ExactlyOnceTransactional => RequestGuarantee::ExactlyOnce,
            EffectGuarantee::AtLeastOnce => RequestGuarantee::AtLeastOnce,
            EffectGuarantee::AtMostOnce => RequestGuarantee::AtMostOnce,
        }),
        outcome: Some(match declaration.outcome_kind() {
            EffectOutcomeKind::DomainFacts => RequestOutcome::DomainFacts {
                types: declaration
                    .public_outcome_fact_types()
                    .iter()
                    .map(|fact| fact.event_type.as_str().to_owned())
                    .collect(),
            },
            EffectOutcomeKind::RecordedReply => RequestOutcome::RecordedReply,
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::{port_rows, PortRow, SystemNumbers};
    use obzenflow_core::TypedPayload;
    use obzenflow_runtime::commands::perform;
    use obzenflow_runtime::effects::{EffectError, EffectPortResolutionError};
    use obzenflow_runtime::systems::{self, Port, SystemConfig};
    use obzenflow_topology::{
        Acks, ExternalPortInfo, PortRelation, PortRequest, RequestGuarantee, RequestOutcome,
        SystemAddress,
    };
    use serde::{Deserialize, Serialize};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Order;

    impl TypedPayload for Order {
        const EVENT_TYPE: &'static str = "port_rows.order";
    }

    #[derive(Clone, Debug, Serialize, Deserialize)]
    struct Approved;

    impl TypedPayload for Approved {
        const EVENT_TYPE: &'static str = "port_rows.approved";
    }

    #[derive(Clone, Debug, Serialize)]
    struct Approve;

    #[obzenflow_runtime::effects::port]
    trait ApprovalPort: Send + Sync {
        #[effect(type = "port_rows.approve", exactly_once)]
        fn approve(&self, request: &Approve) -> Result<Approved, EffectError>;
    }

    struct Simulated;

    impl ApprovalPort for Simulated {
        fn approve(&self, _: &Approve) -> Result<Approved, EffectError> {
            Ok(Approved)
        }
    }

    struct Live;

    impl ApprovalPort for Live {
        fn approve(&self, _: &Approve) -> Result<Approved, EffectError> {
            Ok(Approved)
        }
    }

    struct Unanswered;

    impl ApprovalPort for Unanswered {
        fn acks() -> systems::Acks {
            systems::Acks::None
        }

        fn approve(&self, _: &Approve) -> Result<Approved, EffectError> {
            Ok(Approved)
        }
    }

    struct Ledger(&'static str);

    impl SystemConfig for Ledger {
        type System = Live;

        fn resolve(&self) -> Result<Live, EffectPortResolutionError> {
            Ok(Live)
        }

        fn address(&self) -> Option<systems::SystemAddress> {
            Some(systems::SystemAddress::File(PathBuf::from(self.0)))
        }
    }

    const SIMULATED: &str = "obzenflow_dsl::dsl::port_rows::tests::Simulated";
    const LIVE: &str = "obzenflow_dsl::dsl::port_rows::tests::Live";

    fn rows(port: Port<dyn ApprovalPort>) -> Vec<PortRow> {
        let approve = perform(|_: &Order| Approve).through(port);
        let descriptor = crate::effectful_transform!(name: "approve", Order -> Approved => approve);
        port_rows(descriptor.as_ref())
    }

    fn infos(port: Port<dyn ApprovalPort>) -> Vec<ExternalPortInfo> {
        rows(port).into_iter().map(|row| row.info).collect()
    }

    #[test]
    fn command_row_from_declarations_lists_requests() {
        assert_eq!(
            infos(Port::to(Simulated)),
            vec![ExternalPortInfo {
                relation: PortRelation::Asks,
                port: "ApprovalPort".into(),
                system: SIMULATED.into(),
                instance: 0,
                address: None,
                acks: Acks::System,
                requests: vec![PortRequest {
                    effect_type: "port_rows.approve".into(),
                    method: Some("approve".into()),
                    guarantee: Some(RequestGuarantee::ExactlyOnce),
                    outcome: Some(RequestOutcome::DomainFacts {
                        types: vec!["port_rows.approved".into()],
                    }),
                }],
            }]
        );
    }

    #[test]
    fn deferred_command_row_returns_system_type() {
        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let rows = infos(Port::deferred(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(Live)
        }));
        assert_eq!(rows[0].system, LIVE);
        assert_eq!(built.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn switched_port_changes_system_field() {
        let simulated = infos(Port::to(Simulated));
        let mut live = infos(Port::to(Live));
        assert_eq!(live[0].system, LIVE);
        live[0].system = SIMULATED.into();
        assert_eq!(live, simulated);
    }

    #[test]
    fn unanswered_system_row_returns_acks_none() {
        assert_eq!(infos(Port::to(Unanswered))[0].acks, Acks::None);
    }

    #[test]
    fn configured_address_row_returns_address() {
        let row = &infos(Port::deferred(Ledger("target/approvals.jsonl")))[0];
        assert_eq!(
            row.address,
            Some(SystemAddress::File("target/approvals.jsonl".into()))
        );
    }

    #[test]
    fn system_numbers_group_by_address() {
        let mut numbers = SystemNumbers::default();
        let mut numbered = |port| numbers.number(rows(port))[0].instance;
        let tickets = numbered(Port::deferred(Ledger("tickets.csv")));
        let accounts = numbered(Port::deferred(Ledger("accounts.yaml")));
        assert_eq!(numbered(Port::deferred(Ledger("tickets.csv"))), tickets);
        assert_ne!(accounts, tickets);
    }

    #[test]
    fn rows_without_address_group_by_binding() {
        let mut numbers = SystemNumbers::default();
        let mut numbered = |port| numbers.number(rows(port))[0].instance;
        let first_live = numbered(Port::to(Live));
        assert_ne!(numbered(Port::to(Live)), first_live);
        let simulated = Port::to(Simulated);
        let first = numbered(simulated.clone());
        assert_eq!(numbered(simulated), first);
        assert_ne!(numbered(Port::to(Simulated)), first);
    }
}
