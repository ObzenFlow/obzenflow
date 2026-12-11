// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::{Acks, BoundSystem, SystemAddress};
use crate::effects::ports::{SystemPort, SystemType};
use crate::effects::{EffectPortResolutionError, LogicalEffectBindingName};
use std::marker::PhantomData;
use std::sync::Arc;

/// `Port<P>` binds the port `P` to the system that answers it. A source or a command works
/// through the port and does not see the system.
///
/// A port trait is `Send` and `Sync`. An `impl` of a port trait for a system that
/// is not thread-safe does not compile:
///
/// ```compile_fail,E0277
/// #[obzenflow_runtime::effects::port]
/// trait CustomerMessaging {}
/// struct SimulatedMessaging(std::rc::Rc<()>);
/// impl CustomerMessaging for SimulatedMessaging {}
/// ```
pub struct Port<P: ?Sized + Send + Sync + 'static> {
    pub(crate) port: Arc<SystemPort>,
    port_type: PhantomData<fn() -> Arc<P>>,
}

impl<P: ?Sized + Send + Sync + 'static> Port<P> {
    /// `Port::to` binds a port to a system that is already built, by value or in an `Arc`.
    /// The port type is the `#[obzenflow::port]` trait that the system implements.
    ///
    /// ```
    /// # use obzenflow_runtime::systems::Port;
    /// # use std::sync::Arc;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait RiskEnginePort: Send + Sync {}
    /// # struct RiskEngineOutage;
    /// # impl RiskEnginePort for RiskEngineOutage {}
    /// let outage = Port::to(RiskEngineOutage);
    /// let outage_in_arc = Port::to(Arc::new(RiskEngineOutage));
    /// # let ports: [Port<dyn RiskEnginePort>; 2] = [outage, outage_in_arc];
    /// ```
    ///
    /// A port trait without `#[obzenflow::port]` does not compile:
    ///
    /// ```compile_fail,E0277
    /// # use obzenflow_runtime::systems::Port;
    /// trait RiskEnginePort: Send + Sync {}
    /// struct RiskEngineOutage;
    /// impl RiskEnginePort for RiskEngineOutage {}
    /// # fn main() {
    /// let outage = Port::to(RiskEngineOutage);
    /// # let port: Port<dyn RiskEnginePort> = outage;
    /// # }
    /// ```
    ///
    /// A struct whose inherent `impl` block has `#[obzenflow::port]` is its own port:
    ///
    /// ```
    /// # use obzenflow_runtime::effects::EffectError;
    /// # use obzenflow_runtime::systems::Port;
    /// # #[derive(Clone, Debug, serde::Serialize)]
    /// # struct AuditEntry;
    /// # #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    /// # struct AuditAppended;
    /// # impl obzenflow_core::TypedPayload for AuditAppended { const EVENT_TYPE: &'static str = "docs.audit.appended"; }
    /// struct AuditLedger;
    ///
    /// #[obzenflow_runtime::effects::port]
    /// impl AuditLedger {
    ///     #[effect(type = "docs.audit.append", exactly_once)]
    ///     fn append(&self, _: &AuditEntry) -> Result<AuditAppended, EffectError> {
    ///         Ok(AuditAppended)
    ///     }
    /// }
    /// # fn main() {
    /// let ledger = Port::to(AuditLedger);
    /// # let port: Port<AuditLedger> = ledger;
    /// # }
    /// ```
    pub fn to<S>(system: S) -> Self
    where
        S: Send + Sync + 'static,
        PortImpl<S>: ServesPort<P, S>,
    {
        let bound = BoundSystem::new(
            SystemType::of::<S>(),
            <PortImpl<S> as ServesPort<P, S>>::acks(),
            <PortImpl<S> as ServesPort<P, S>>::address(&system),
        );
        Self::over(SystemPort::eager(
            <PortImpl<S> as ServesPort<P, S>>::coerce(Arc::new(system)),
            bound,
        ))
    }

    /// `Port::deferred` builds a port from `config`. The port builds its system at the first
    /// live call of a run. `config` is a [`super::SystemConfig`] or a function that returns
    /// the system. The port type is the `#[obzenflow::port]` trait that the system implements.
    ///
    /// ```
    /// # use obzenflow_runtime::effects::EffectPortResolutionError;
    /// # use obzenflow_runtime::systems::Port;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait RiskEnginePort: Send + Sync {}
    /// # struct SimulatedRiskEngine;
    /// # impl RiskEnginePort for SimulatedRiskEngine {}
    /// # impl SimulatedRiskEngine {
    /// #     fn from_env() -> Result<Self, EffectPortResolutionError> {
    /// #         Ok(Self)
    /// #     }
    /// # }
    /// let engine = Port::deferred(SimulatedRiskEngine::from_env);
    /// # let port: Port<dyn RiskEnginePort> = engine;
    /// ```
    pub fn deferred<C>(config: C) -> Self
    where
        C: super::SystemConfig,
        PortImpl<C::System>: ServesPort<P, C::System>,
    {
        let bound = BoundSystem::new(
            SystemType::of::<C::System>(),
            <PortImpl<C::System> as ServesPort<P, C::System>>::acks(),
            config.address(),
        );
        Self::over(SystemPort::deferred::<P>(
            Arc::new(move || {
                config.resolve().map(|system| {
                    <PortImpl<C::System> as ServesPort<P, C::System>>::coerce(Arc::new(system))
                })
            }),
            bound,
        ))
    }

    #[doc(hidden)]
    pub fn deferred_grouped<R, C>(config: C) -> Self
    where
        R: crate::effects::SinkRequest<Port = P>,
        C: super::SystemConfig,
        C::System: crate::effects::SinkGroupSystem<R>,
        PortImpl<C::System>: ServesPort<P, C::System>,
    {
        let bound = BoundSystem::new(
            SystemType::of::<C::System>(),
            <PortImpl<C::System> as ServesPort<P, C::System>>::acks(),
            config.address(),
        );
        Self::over(SystemPort::grouped::<P, R, C::System, _>(
            move || config.resolve(),
            bound,
        ))
    }

    fn over(port: SystemPort) -> Self {
        Self {
            port: Arc::new(port),
            port_type: PhantomData,
        }
    }

    pub(crate) fn eager_system(&self) -> Option<Arc<P>> {
        self.port.eager_system::<P>()
    }

    pub(crate) fn resolve_system(&self) -> Result<Arc<P>, EffectPortResolutionError> {
        self.port.resolve_system::<P>()
    }

    pub(crate) fn system(&self) -> BoundSystem {
        self.port.system()
    }

    pub(crate) fn binding_name(&self) -> LogicalEffectBindingName {
        LogicalEffectBindingName::new(format!("port.{}", self.port.ordinal()))
            .expect("a port coordinate forms a binding name")
    }
}

#[doc(hidden)]
pub struct PortImpl<T>(PhantomData<fn() -> Arc<T>>);

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "this system implements no trait marked `#[obzenflow::port]`",
    label = "the system that this port uses",
    note = "mark the port trait it implements, or the `impl` block of a struct that serves as its own port, with `#[obzenflow::port]`"
)]
pub trait ServesPort<P: ?Sized, T> {
    fn coerce(port: Arc<T>) -> Arc<P>;

    fn acks() -> Acks {
        Acks::System
    }

    fn address(_system: &T) -> Option<SystemAddress> {
        None
    }
}

#[doc(hidden)]
pub trait PortKind {
    type Kind;
    const NAME: &'static str;
}

#[doc(hidden)]
pub struct QueryKind;

#[doc(hidden)]
pub struct EffectKind;

impl<P: ?Sized + Send + Sync + 'static> Clone for Port<P> {
    fn clone(&self) -> Self {
        Self {
            port: Arc::clone(&self.port),
            port_type: PhantomData,
        }
    }
}

impl<P: ?Sized + Send + Sync + 'static> std::fmt::Debug for Port<P> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Port")
            .field("coordinate", &self.port.ordinal())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::Port;
    use crate::commands::AnswersEffect;
    use crate::effects::{Call, EffectError, EffectPortRegistry, EffectPortResolutionError};
    use crate::queries::{FiniteRead, QueryCall, QueryContext, QueryError};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    struct NextEntry(u64);

    #[derive(Clone, Debug, serde::Serialize)]
    struct AppendEntry;

    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    struct EntryAppended;

    impl obzenflow_core::TypedPayload for EntryAppended {
        const EVENT_TYPE: &'static str = "systems.entry_appended";
    }

    #[crate::effects::port]
    #[async_trait::async_trait]
    trait EntryFeed: Send + Sync {
        #[query(type = "systems.entries.read")]
        async fn read(
            &self,
            from: &NextEntry,
            ctx: &QueryContext,
        ) -> Result<FiniteRead<u64, NextEntry>, QueryError>;
    }

    #[crate::effects::port]
    trait EntryLedger: Send + Sync {
        #[effect(type = "systems.entries.append", exactly_once)]
        fn append(&self, request: &AppendEntry) -> Result<EntryAppended, EffectError>;
    }

    struct Ledger;

    #[async_trait::async_trait]
    impl EntryFeed for Ledger {
        async fn read(
            &self,
            _: &NextEntry,
            _: &QueryContext,
        ) -> Result<FiniteRead<u64, NextEntry>, QueryError> {
            Ok(FiniteRead::EndOfInput)
        }
    }

    impl EntryLedger for Ledger {
        fn append(&self, _: &AppendEntry) -> Result<EntryAppended, EffectError> {
            Ok(EntryAppended)
        }
    }

    struct LedgerSettings(Arc<AtomicUsize>);

    impl crate::systems::SystemConfig for LedgerSettings {
        type System = Ledger;

        fn resolve(&self) -> Result<Ledger, EffectPortResolutionError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(Ledger)
        }
    }

    #[test]
    fn deferred_port_resolve_builds_system() {
        let built = Arc::new(AtomicUsize::new(0));
        let configured: Port<dyn EntryFeed> = Port::deferred(LedgerSettings(Arc::clone(&built)));
        let counter = Arc::clone(&built);
        let function: Port<dyn EntryLedger> = Port::deferred(move || {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok(Ledger)
        });
        assert_eq!(built.load(Ordering::SeqCst), 0);
        assert!(configured.eager_system().is_none());
        assert!(function.eager_system().is_none());
        configured
            .resolve_system()
            .expect("the configuration builds its system");
        function
            .resolve_system()
            .expect("the function builds its system");
        assert_eq!(built.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn one_system_binds_both_ports() {
        let system = Arc::new(Ledger);
        let feed: Port<dyn EntryFeed> = Port::to(Arc::clone(&system));
        let ledger: Port<dyn EntryLedger> = Port::to(Arc::clone(&system));
        let read = <Port<dyn EntryFeed> as AnswersEffect<QueryCall<NextEntry>>>::declaration(&feed)
            .unwrap();
        let append =
            <Port<dyn EntryLedger> as AnswersEffect<Call<AppendEntry>>>::declaration(&ledger)
                .unwrap();
        EffectPortRegistry::collect_from_declarations([&read, &append])
            .expect("one system answers both ports");
        assert_eq!(
            Arc::strong_count(&system),
            3,
            "both ports hold the one instance"
        );
    }

    struct Generic<T>(T);

    impl<T: Send + Sync> EntryLedger for Generic<T> {
        fn append(&self, _: &AppendEntry) -> Result<EntryAppended, EffectError> {
            Ok(EntryAppended)
        }
    }

    const LEDGER: &str = "obzenflow_runtime::systems::port::tests::Ledger";

    #[test]
    fn system_type_arc_wrapper_removed() {
        let ledger: Port<dyn EntryLedger> = Port::to(Arc::new(Ledger));
        assert_eq!(ledger.system().type_path(), LEDGER);
    }

    #[test]
    fn system_type_generic_arguments_dropped() {
        let ledger: Port<dyn EntryLedger> = Port::to(Generic(vec![Arc::new(1_u8)]));
        assert_eq!(
            ledger.system().type_path(),
            "obzenflow_runtime::systems::port::tests::Generic"
        );
    }

    #[test]
    fn deferred_port_unresolved_returns_system_type() {
        let built = Arc::new(AtomicUsize::new(0));
        let feed: Port<dyn EntryFeed> = Port::deferred(LedgerSettings(Arc::clone(&built)));
        let read = <Port<dyn EntryFeed> as AnswersEffect<QueryCall<NextEntry>>>::declaration(&feed)
            .unwrap();
        assert_eq!(read.system().map(|system| system.type_path()), Some(LEDGER));
        assert_eq!(read.port(), Some("EntryFeed"));
        assert_eq!(built.load(Ordering::SeqCst), 0);
    }
}
