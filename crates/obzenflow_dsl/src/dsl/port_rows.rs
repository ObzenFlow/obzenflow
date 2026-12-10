// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::stage_descriptor::StageDescriptor;
use obzenflow_core::ai::AiModelSpec;
use obzenflow_core::event::context::StageType;
use obzenflow_runtime::effects::{EffectDeclaration, EffectGuarantee, EffectOutcomeKind, PortKind};
use obzenflow_runtime::events::Events;
use obzenflow_topology::{
    ExternalPortInfo, PortRelation, PortRequest, RequestGuarantee, RequestOutcome,
};

pub(crate) fn port_rows(descriptor: &dyn StageDescriptor) -> Vec<ExternalPortInfo> {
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
    let mut rows = call_rows(relation, &declarations);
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
) -> Option<ExternalPortInfo> {
    let system = descriptor.source_system_type()?;
    let (relation, port) = match declarations.iter().find_map(EffectDeclaration::port) {
        Some(port) => (PortRelation::Reads, port),
        None => (PortRelation::Receives, <dyn Events as PortKind>::NAME),
    };
    Some(ExternalPortInfo {
        relation,
        port: port.to_owned(),
        system: system.to_owned(),
        resource: None,
        requests: Vec::new(),
    })
}

fn call_rows(relation: PortRelation, declarations: &[EffectDeclaration]) -> Vec<ExternalPortInfo> {
    let mut rows: Vec<ExternalPortInfo> = Vec::new();
    for declaration in declarations {
        let (Some(port), Some(system)) = (declaration.port(), declaration.system_type()) else {
            continue;
        };
        let request = request(declaration);
        match rows
            .iter_mut()
            .find(|row| row.port == port && row.system == system)
        {
            Some(row) => row.requests.push(request),
            None => rows.push(ExternalPortInfo {
                relation,
                port: port.to_owned(),
                system: system.to_owned(),
                resource: None,
                requests: vec![request],
            }),
        }
    }
    rows
}

pub(crate) fn ai_rows(
    families: &[(&'static str, &'static str)],
    specs: &[AiModelSpec],
    declarations: &[EffectDeclaration],
) -> Vec<ExternalPortInfo> {
    families
        .iter()
        .filter_map(|&(effect_type, family)| {
            let declaration = declarations
                .iter()
                .find(|declaration| declaration.effect_type() == effect_type)?;
            let spec = specs.iter().find(|spec| spec.effect_type == effect_type)?;
            Some(ExternalPortInfo {
                relation: PortRelation::Asks,
                port: family.to_owned(),
                system: spec.endpoint.clone(),
                resource: Some(spec.model.clone()),
                requests: vec![request(declaration)],
            })
        })
        .collect()
}

fn request(declaration: &EffectDeclaration) -> PortRequest {
    PortRequest {
        effect_type: declaration.effect_type().to_owned(),
        method: declaration.method().map(str::to_owned),
        guarantee: match declaration.guarantee() {
            EffectGuarantee::ExactlyOnceIdempotent
            | EffectGuarantee::ExactlyOnceKeyed
            | EffectGuarantee::ExactlyOnceTransactional => RequestGuarantee::ExactlyOnce,
            EffectGuarantee::AtLeastOnce => RequestGuarantee::AtLeastOnce,
            EffectGuarantee::AtMostOnce => RequestGuarantee::AtMostOnce,
        },
        outcome: match declaration.outcome_kind() {
            EffectOutcomeKind::DomainFacts => RequestOutcome::DomainFacts {
                types: declaration
                    .public_outcome_fact_types()
                    .iter()
                    .map(|fact| fact.event_type.as_str().to_owned())
                    .collect(),
            },
            EffectOutcomeKind::RecordedReply => RequestOutcome::RecordedReply,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::port_rows;
    use obzenflow_core::TypedPayload;
    use obzenflow_runtime::commands::perform;
    use obzenflow_runtime::effects::EffectError;
    use obzenflow_runtime::systems::Port;
    use obzenflow_topology::{
        ExternalPortInfo, PortRelation, PortRequest, RequestGuarantee, RequestOutcome,
    };
    use serde::{Deserialize, Serialize};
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

    const SIMULATED: &str = "obzenflow_dsl::dsl::port_rows::tests::Simulated";
    const LIVE: &str = "obzenflow_dsl::dsl::port_rows::tests::Live";

    fn rows(port: Port<dyn ApprovalPort>) -> Vec<ExternalPortInfo> {
        let approve = perform(|_: &Order| Approve).through(port);
        let descriptor = crate::effectful_transform!(name: "approve", Order -> Approved => approve);
        port_rows(descriptor.as_ref())
    }

    #[test]
    fn command_row_from_declarations_lists_requests() {
        assert_eq!(
            rows(Port::to(Simulated)),
            vec![ExternalPortInfo {
                relation: PortRelation::Asks,
                port: "ApprovalPort".into(),
                system: SIMULATED.into(),
                resource: None,
                requests: vec![PortRequest {
                    effect_type: "port_rows.approve".into(),
                    method: Some("approve".into()),
                    guarantee: RequestGuarantee::ExactlyOnce,
                    outcome: RequestOutcome::DomainFacts {
                        types: vec!["port_rows.approved".into()],
                    },
                }],
            }]
        );
    }

    #[test]
    fn deferred_command_row_returns_system_type() {
        let built = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&built);
        let rows = rows(Port::deferred(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(Live)
        }));
        assert_eq!(rows[0].system, LIVE);
        assert_eq!(built.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn switched_port_changes_system_field() {
        let simulated = rows(Port::to(Simulated));
        let mut live = rows(Port::to(Live));
        assert_eq!(live[0].system, LIVE);
        live[0].system = SIMULATED.into();
        assert_eq!(live, simulated);
    }
}
