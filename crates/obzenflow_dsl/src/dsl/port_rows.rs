// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::stage_descriptor::StageDescriptor;
use super::typing::TypeHint;
use obzenflow_core::event::context::StageType;
use obzenflow_runtime::effects::{EffectDeclaration, EffectGuarantee, EffectOutcomeKind, PortKind};
use obzenflow_runtime::events::Events;
use obzenflow_runtime::systems::{self, BoundSystem, SystemGroup};
use obzenflow_topology::{
    Acks, AddressPart, AskRequest, DeliverRequest, EffectType, EventType, ExternalPortInfo,
    MethodName, PortName, PortRelationInfo, PortRowError, ReadRequest, ReceiveRequest,
    RequestGuarantee, RequestOutcome, SystemAddress, TypeName,
};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PortRow {
    pub(crate) info: ExternalPortInfo,
    group: SystemGroup,
}

#[derive(Default)]
pub(crate) struct SystemNumbers(HashMap<SystemGroup, u32>);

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

pub(crate) fn port_rows(descriptor: &dyn StageDescriptor) -> Result<Vec<PortRow>, PortRowError> {
    let declarations = descriptor.effect_declarations();
    let stage_type = descriptor.stage_type();
    if stage_type.is_source() {
        return Ok(source_row(descriptor, &declarations)?.into_iter().collect());
    }
    let mut ports: Vec<(&str, &BoundSystem, Vec<&EffectDeclaration>)> = Vec::new();
    for declaration in &declarations {
        let (Some(port), Some(system)) = (declaration.port(), declaration.system()) else {
            continue;
        };
        match ports
            .iter_mut()
            .find(|(known, bound, _)| *known == port && bound.group() == system.group())
        {
            Some((_, _, calls)) => calls.push(declaration),
            None => ports.push((port, system, vec![declaration])),
        }
    }
    ports
        .into_iter()
        .map(|(port, system, calls)| {
            let relation = if stage_type == StageType::Sink {
                PortRelationInfo::Delivers {
                    acks: acks(system),
                    requests: calls.into_iter().map(deliver).collect::<Result<_, _>>()?,
                }
            } else {
                PortRelationInfo::Asks {
                    acks: acks(system),
                    requests: calls.into_iter().map(ask).collect::<Result<_, _>>()?,
                }
            };
            bound_row(port, system, relation)
        })
        .collect()
}

fn source_row(
    descriptor: &dyn StageDescriptor,
    declarations: &[EffectDeclaration],
) -> Result<Option<PortRow>, PortRowError> {
    let Some(system) = descriptor.source_system() else {
        return Ok(None);
    };
    let row = match declarations
        .iter()
        .find_map(|query| query.port().map(|port| (query, port)))
    {
        Some((query, port)) => bound_row(
            port,
            &system,
            PortRelationInfo::Reads {
                requests: vec![read(query)?],
            },
        )?,
        None => bound_row(
            <dyn Events as PortKind>::NAME,
            &system,
            PortRelationInfo::Receives {
                requests: received(descriptor)?,
            },
        )?,
    };
    Ok(Some(row))
}

fn bound_row(
    port: &str,
    system: &BoundSystem,
    relation: PortRelationInfo,
) -> Result<PortRow, PortRowError> {
    Ok(PortRow {
        info: ExternalPortInfo {
            port: PortName::try_from(port)?,
            system: TypeName::try_from(system.type_path())?,
            instance: 0,
            address: system.address().map(address).transpose()?,
            relation,
        },
        group: system.group(),
    })
}

fn acks(system: &BoundSystem) -> Acks {
    match system.acks() {
        systems::Acks::System => Acks::System,
        systems::Acks::None => Acks::None,
    }
}

fn address(address: &systems::SystemAddress) -> Result<SystemAddress, PortRowError> {
    Ok(match address {
        systems::SystemAddress::File(path) => {
            SystemAddress::File(AddressPart::try_from(path.display().to_string())?)
        }
        systems::SystemAddress::Database {
            host,
            database,
            schema,
            table,
        } => SystemAddress::Database {
            host: AddressPart::try_from(host.as_str())?,
            database: AddressPart::try_from(database.as_str())?,
            schema: AddressPart::try_from(schema.as_str())?,
            table: AddressPart::try_from(table.as_str())?,
        },
        systems::SystemAddress::Route(route) => {
            SystemAddress::Route(AddressPart::try_from(route.as_str())?)
        }
        systems::SystemAddress::Server(server) => {
            SystemAddress::Server(AddressPart::try_from(server.as_str())?)
        }
        systems::SystemAddress::Model { endpoint, model } => SystemAddress::Model {
            endpoint: AddressPart::try_from(endpoint.as_str())?,
            model: AddressPart::try_from(model.as_str())?,
        },
    })
}

fn read(query: &EffectDeclaration) -> Result<ReadRequest, PortRowError> {
    Ok(ReadRequest {
        effect_type: EffectType::try_from(query.effect_type())?,
        method: query.method().map(MethodName::try_from).transpose()?,
    })
}

fn received(descriptor: &dyn StageDescriptor) -> Result<Vec<ReceiveRequest>, PortRowError> {
    let Some(typing) = descriptor.typing_metadata() else {
        return Ok(Vec::new());
    };
    typing
        .output_contract
        .iter()
        .filter_map(|hint| match hint {
            TypeHint::Exact {
                event_type: Some(event_type),
                ..
            } => Some(event_type),
            _ => None,
        })
        .map(|event_type| {
            Ok(ReceiveRequest {
                event_type: EventType::try_from(event_type.as_str())?,
            })
        })
        .collect()
}

fn ask(declaration: &EffectDeclaration) -> Result<AskRequest, PortRowError> {
    Ok(AskRequest {
        effect_type: EffectType::try_from(declaration.effect_type())?,
        method: declaration.method().map(MethodName::try_from).transpose()?,
        guarantee: guarantee(declaration),
        outcome: match declaration.outcome_kind() {
            EffectOutcomeKind::DomainFacts => RequestOutcome::DomainFacts {
                types: declaration
                    .public_outcome_fact_types()
                    .iter()
                    .map(|fact| EventType::try_from(fact.event_type.as_str()))
                    .collect::<Result<_, _>>()?,
            },
            EffectOutcomeKind::RecordedReply => RequestOutcome::RecordedReply,
        },
    })
}

fn deliver(declaration: &EffectDeclaration) -> Result<DeliverRequest, PortRowError> {
    Ok(DeliverRequest {
        effect_type: EffectType::try_from(declaration.effect_type())?,
        method: declaration.method().map(MethodName::try_from).transpose()?,
        guarantee: guarantee(declaration),
    })
}

fn guarantee(declaration: &EffectDeclaration) -> RequestGuarantee {
    match declaration.guarantee() {
        EffectGuarantee::ExactlyOnceIdempotent
        | EffectGuarantee::ExactlyOnceKeyed
        | EffectGuarantee::ExactlyOnceTransactional => RequestGuarantee::ExactlyOnce,
        EffectGuarantee::AtLeastOnce => RequestGuarantee::AtLeastOnce,
        EffectGuarantee::AtMostOnce => RequestGuarantee::AtMostOnce,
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
        Acks, AddressPart, AskRequest, EffectType, EventType, ExternalPortInfo, MethodName,
        PortName, PortRelationInfo, RequestGuarantee, RequestOutcome, SystemAddress, TypeName,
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
        port_rows(descriptor.as_ref()).expect("the rows of the stage")
    }

    fn infos(port: Port<dyn ApprovalPort>) -> Vec<ExternalPortInfo> {
        rows(port).into_iter().map(|row| row.info).collect()
    }

    #[test]
    fn command_row_from_declarations_lists_requests() {
        assert_eq!(
            infos(Port::to(Simulated)),
            vec![ExternalPortInfo {
                port: PortName::try_from("ApprovalPort").unwrap(),
                system: TypeName::try_from(SIMULATED).unwrap(),
                instance: 0,
                address: None,
                relation: PortRelationInfo::Asks {
                    acks: Acks::System,
                    requests: vec![AskRequest {
                        effect_type: EffectType::try_from("port_rows.approve").unwrap(),
                        method: Some(MethodName::try_from("approve").unwrap()),
                        guarantee: RequestGuarantee::ExactlyOnce,
                        outcome: RequestOutcome::DomainFacts {
                            types: vec![EventType::try_from("port_rows.approved").unwrap()],
                        },
                    }],
                },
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
        assert_eq!(rows[0].system.as_str(), LIVE);
        assert_eq!(built.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn switched_port_changes_system_field() {
        let simulated = infos(Port::to(Simulated));
        let mut live = infos(Port::to(Live));
        assert_eq!(live[0].system.as_str(), LIVE);
        live[0].system = TypeName::try_from(SIMULATED).unwrap();
        assert_eq!(live, simulated);
    }

    #[test]
    fn unanswered_system_row_returns_acks_none() {
        assert!(matches!(
            infos(Port::to(Unanswered))[0].relation,
            PortRelationInfo::Asks {
                acks: Acks::None,
                ..
            }
        ));
    }

    #[test]
    fn configured_address_row_returns_address() {
        let row = &infos(Port::deferred(Ledger("target/approvals.jsonl")))[0];
        assert_eq!(
            row.address,
            Some(SystemAddress::File(
                AddressPart::try_from("target/approvals.jsonl").unwrap()
            ))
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
