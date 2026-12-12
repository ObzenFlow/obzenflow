// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

//! Compiler-checked effectful stage authoring facade (FLOWIP-120z).

use super::{
    assert_distinct_effect_set, BoundEffect, Call, CallRequest, DeclaredEffectSet, Effect,
    EffectBindingUse, EffectError, EffectInvocationContext, EffectSet, EffectsCore, NamedEffect,
    StageCompletion,
};
use obzenflow_core::event::schema::{EffectOutcome, EmptySet, FactsOf, WithMember};
use obzenflow_core::{
    assert_distinct_outcome_facts, ChainEvent, Member, Outcome, SubsetOf, TypedPayload,
};
use serde::{de::DeserializeOwned, Serialize};
use std::marker::PhantomData;

/// Diagnostic facade proving that one emitted fact belongs to the handler's
/// `Output`.
///
/// The blanket implementation deliberately delegates to the neutral
/// [`Member`] proof. User code should name only `Output`; this trait exists so
/// a failed `emit` reports the authoring relationship rather than the
/// type-level list machinery.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "fact `{Self}` is not declared in this handler's `Output`",
    label = "`{Self}` cannot be emitted by this handler",
    note = "add `{Self}` to the canonical stage arrow, then list the arrow's facts in \
            the handler's `Output`, or remove this `emit` call (FLOWIP-120z)"
)]
pub trait OutputAllowsFact<Output, At> {}

#[diagnostic::do_not_recommend]
impl<T, Output, At> OutputAllowsFact<Output, At> for T
where
    T: TypedPayload,
    Output: Outcome,
    Output::Members: Member<T, At>,
{
}

/// Diagnostic facade proving that one performed effect belongs to the
/// handler's declared capability set.
///
/// Its blanket implementation preserves the existing [`Member`] proof while
/// keeping effect permission errors in the vocabulary of a command's ports.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "effect `{Self}` is not allowed by this command's ports",
    label = "`{Self}` cannot be performed by this command",
    note = "work through a port that answers `{Self}`, or remove this call"
)]
pub trait AllowedEffectsAllowEffect<AllowedEffects, At> {}

#[diagnostic::do_not_recommend]
impl<E, AllowedEffects, At> AllowedEffectsAllowEffect<AllowedEffects, At> for E
where
    E: Effect,
    AllowedEffects: EffectSet,
    AllowedEffects::Members: Member<E, At>,
{
}

/// Diagnostic facade proving that every fact in an effect outcome belongs to
/// the handler's `Output`.
///
/// The underlying bidirectional stage-contract checks remain elsewhere; this
/// facade names the one-way containment rule enforced at `perform`.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "effect `{Self}` has outcome facts outside this handler's `Output`",
    label = "this effect's outcome does not fit the handler's declared output contract",
    note = "add the intended outcome facts to the canonical stage arrow, then list the \
            arrow's facts in the handler's `Output`, or perform an effect whose outcome \
            already fits (FLOWIP-120z)"
)]
pub trait EffectOutcomeFitsOutput<Output, Proof> {}

#[diagnostic::do_not_recommend]
impl<E, Output, Proof> EffectOutcomeFitsOutput<Output, Proof> for E
where
    E: Effect,
    Output: Outcome,
    <<E::OutcomeSemantics as super::EffectOutcomeSemantics<E::Outcome>>::PublicFacts as Outcome>::Members:
        SubsetOf<Output::Members, Proof>,
{
}

/// Diagnostic facade proving that one request belongs to the handler's
/// declared capability set. Bound on the request itself, so rustc reads the
/// call's argument before it tries the set's members, and a set of one
/// reports this message rather than a type mismatch.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not allowed by this command's ports",
    label = "`{Self}` cannot be performed by this command",
    note = "work through a port that declares `{Self}`, add `{Self}` to that field's \
            `#[port(...)]` list, or remove this call"
)]
pub trait RequestAllowed<AllowedEffects, At> {}

#[diagnostic::do_not_recommend]
impl<R, AllowedEffects, At> RequestAllowed<AllowedEffects, At> for R
where
    R: CallRequest,
    AllowedEffects: EffectSet,
    AllowedEffects::Members: Member<R, At>,
{
}

/// Diagnostic facade proving that every fact a request's outcome authors
/// belongs to the handler's `Output`, named by the request.
#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "effect `{Self}` has outcome facts outside this handler's `Output`",
    label = "this effect's outcome does not fit the handler's declared output contract",
    note = "add the intended outcome facts to the canonical stage arrow, then list the \
            arrow's facts in the handler's `Output`, or perform an effect whose outcome \
            already fits"
)]
pub trait RequestOutcomeFits<Output, Proof> {}

#[diagnostic::do_not_recommend]
impl<R, Output, Proof> RequestOutcomeFits<Output, Proof> for R
where
    R: CallRequest,
    Call<R>: EffectOutcomeFitsOutput<Output, Proof>,
{
}

/// Replay-safe effect context restricted to one handler's declared output
/// facts and effect capabilities.
pub struct Effects<Output: Outcome, AllowedEffects: EffectSet> {
    core: EffectsCore,
    _capabilities: PhantomData<fn() -> (Output, AllowedEffects)>,
}

impl<R> Effects<FactsOf<EmptySet>, DeclaredEffectSet<WithMember<R, EmptySet>>>
where
    R: CallRequest<Records = super::RecordedReply>,
{
    pub(super) async fn send(&mut self, request: R) -> Result<R::Outcome, EffectError> {
        self.core.perform_call(request).await
    }
}

impl EffectsCore {
    pub(crate) async fn perform_call<R: CallRequest>(
        &mut self,
        request: R,
    ) -> Result<R::Outcome, EffectError> {
        let projection = self.project_named_effect::<Call<R>>()?;
        Box::pin(self.perform(Call::new(request, projection))).await
    }
}

impl<R> Effects<FactsOf<R::Outcome>, DeclaredEffectSet<WithMember<R, EmptySet>>>
where
    R: CallRequest,
    R::Outcome: EffectOutcome,
{
    pub(crate) async fn call_as_output(&mut self, request: R) -> Result<R::Outcome, EffectError> {
        let projection = self.core.project_named_effect::<Call<R>>()?;
        Box::pin(self.core.perform(Call::new(request, projection))).await
    }
}

impl<Output, AllowedEffects> Effects<Output, AllowedEffects>
where
    Output: Outcome,
    AllowedEffects: EffectSet,
{
    pub(crate) fn new(ctx: EffectInvocationContext) -> Self {
        assert_distinct_outcome_facts::<Output>();
        assert_distinct_effect_set::<AllowedEffects>();
        Self {
            core: EffectsCore::new(ctx),
            _capabilities: PhantomData,
        }
    }

    /// Whether this invocation is reconstructing recorded effect outcomes.
    #[must_use]
    pub fn is_replaying(&self) -> bool {
        self.core.is_replaying()
    }

    /// Runtime-owned integration SPI for an exact declaration-scoped projection.
    #[doc(hidden)]
    pub fn project_named_effect<E, At>(&mut self) -> Result<EffectBindingUse<E>, EffectError>
    where
        E: NamedEffect + AllowedEffectsAllowEffect<AllowedEffects, At>,
    {
        self.core.project_named_effect::<E>()
    }

    /// `effect_for_next_cursor` gives the effect for the next cursor and the position of its
    /// binding. It builds the effect for the binding whose descriptor the cursor recorded, or
    /// for the current binding, which comes before each kept binding.
    #[doc(hidden)]
    pub fn effect_for_next_cursor<E, At, R>(
        &mut self,
        build: impl FnMut(usize, EffectBindingUse<E>) -> Result<E, R>,
    ) -> Result<Result<(usize, E), R>, EffectError>
    where
        E: BoundEffect + AllowedEffectsAllowEffect<AllowedEffects, At>,
    {
        self.core.effect_for_next_cursor::<E, R>(build)
    }

    /// Author one flat output fact declared by `Output`.
    pub async fn emit<T, At>(&mut self, fact: T) -> Result<(), EffectError>
    where
        T: TypedPayload + OutputAllowsFact<Output, At>,
    {
        self.core.emit(fact).await
    }

    pub(crate) async fn emit_outcome<O>(&mut self, outcome: O) -> Result<(), EffectError>
    where
        O: obzenflow_core::event::schema::OutcomeFacts,
    {
        let facts = outcome
            .into_facts()
            .map_err(|error| EffectError::Serialization(error.to_string()))?;
        self.core.emit_typed_facts(facts).await
    }

    /// Runtime-owned integration SPI that performs one declared first-party
    /// effect whose outcome facts are all listed in this handler's
    /// `Output`.
    #[doc(hidden)]
    pub async fn perform<E, EffectAt, OutcomeProof>(
        &mut self,
        effect: E,
    ) -> Result<E::Outcome, EffectError>
    where
        E: Effect
            + AllowedEffectsAllowEffect<AllowedEffects, EffectAt>
            + EffectOutcomeFitsOutput<Output, OutcomeProof>,
    {
        // `EffectsCore::perform` contains the replay, repeatable,
        // transactional, and affine state machines. Keep that combined
        // monomorphised future off the handler's task stack: generated affine
        // support must not enlarge an ordinary transactional handler future
        // enough to overflow the executor's default worker stack.
        Box::pin(self.core.perform(effect)).await
    }

    /// Perform one request through the port the command holds for it.
    ///
    /// ```
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{EffectError, Effects, StageCompletion};
    /// # use obzenflow_runtime::systems::Port;
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Charged;
    /// # impl TypedPayload for Charged { const EVENT_TYPE: &'static str = "docs.call.charged"; }
    /// #[derive(Clone, Debug, Serialize)]
    /// struct ChargeCardRequest;
    ///
    /// #[obzenflow_runtime::effects::port]
    /// trait CardPort: Send + Sync {
    ///     #[effect(type = "docs.call.charge_card", exactly_once)]
    ///     fn charge(&self, request: &ChargeCardRequest) -> Result<Charged, EffectError>;
    /// }
    ///
    /// #[obzenflow_runtime::effects::command]
    /// #[derive(Clone, Debug)]
    /// struct Checkout {
    ///     #[port]
    ///     card: Port<dyn CardPort>,
    /// }
    ///
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Checkout {
    ///     type Input = Order;
    ///     type Output = Charged;
    ///
    ///     async fn process(
    ///         &self,
    ///         _: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(ChargeCardRequest).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    ///
    /// A request no port of the command allows does not compile:
    ///
    /// ```compile_fail,E0277
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{EffectError, Effects, StageCompletion};
    /// # use obzenflow_runtime::systems::Port;
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Charged;
    /// # impl TypedPayload for Charged { const EVENT_TYPE: &'static str = "docs.call.charged"; }
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct ChargeCardRequest;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait CardPort: Send + Sync {
    /// #     #[effect(type = "docs.call.charge_card", exactly_once)]
    /// #     fn charge(&self, request: &ChargeCardRequest) -> Result<Charged, EffectError>;
    /// # }
    /// # #[obzenflow_runtime::effects::command]
    /// # #[derive(Clone, Debug)]
    /// # struct Checkout { card: Port<dyn CardPort> }
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Checkout {
    ///     type Input = Order;
    ///     type Output = Charged;
    ///
    ///     async fn process(
    ///         &self,
    ///         _: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(ChargeCardRequest).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    ///
    /// Nor does one the field's `#[port(...)]` list leaves out:
    ///
    /// ```compile_fail,E0277
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{EffectError, Effects, StageCompletion};
    /// # use obzenflow_runtime::systems::Port;
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Charged;
    /// # impl TypedPayload for Charged { const EVENT_TYPE: &'static str = "docs.call.charged"; }
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct ChargeCardRequest;
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct RefundRequest;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait CardPort: Send + Sync {
    /// #     #[effect(type = "docs.call.charge_card", exactly_once)]
    /// #     fn charge(&self, request: &ChargeCardRequest) -> Result<Charged, EffectError>;
    /// #     #[effect(type = "docs.call.refund", exactly_once)]
    /// #     fn refund(&self, request: &RefundRequest) -> Result<Charged, EffectError>;
    /// # }
    /// # #[obzenflow_runtime::effects::command]
    /// # #[derive(Clone, Debug)]
    /// # struct Checkout { #[port(RefundRequest)] card: Port<dyn CardPort> }
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Checkout {
    ///     type Input = Order;
    ///     type Output = Charged;
    ///
    ///     async fn process(
    ///         &self,
    ///         _: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(ChargeCardRequest).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    ///
    /// or one another port declares:
    ///
    /// ```compile_fail,E0277
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{EffectError, Effects, StageCompletion};
    /// # use obzenflow_runtime::systems::Port;
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Charged;
    /// # impl TypedPayload for Charged { const EVENT_TYPE: &'static str = "docs.call.charged"; }
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct ChargeCardRequest;
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct RefundRequest;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait CardPort: Send + Sync {
    /// #     #[effect(type = "docs.call.charge_card", exactly_once)]
    /// #     fn charge(&self, request: &ChargeCardRequest) -> Result<Charged, EffectError>;
    /// # }
    /// # #[obzenflow_runtime::effects::port]
    /// # trait RefundPort: Send + Sync {
    /// #     #[effect(type = "docs.call.refund", exactly_once)]
    /// #     fn refund(&self, request: &RefundRequest) -> Result<Charged, EffectError>;
    /// # }
    /// # #[obzenflow_runtime::effects::command]
    /// # #[derive(Clone, Debug)]
    /// # struct Checkout { #[port] card: Port<dyn CardPort> }
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Checkout {
    ///     type Input = Order;
    ///     type Output = Charged;
    ///
    ///     async fn process(
    ///         &self,
    ///         _: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(RefundRequest).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    ///
    /// Neither does a request whose outcome is outside the handler's `Output`:
    ///
    /// ```compile_fail,E0277
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{EffectError, Effects, StageCompletion};
    /// # use obzenflow_runtime::systems::Port;
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Charged;
    /// # impl TypedPayload for Charged { const EVENT_TYPE: &'static str = "docs.call.charged"; }
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Shipped;
    /// # impl TypedPayload for Shipped { const EVENT_TYPE: &'static str = "docs.call.shipped"; }
    /// # #[derive(Clone, Debug, Serialize)]
    /// # struct ChargeCardRequest;
    /// # #[obzenflow_runtime::effects::port]
    /// # trait CardPort: Send + Sync {
    /// #     #[effect(type = "docs.call.charge_card", exactly_once)]
    /// #     fn charge(&self, request: &ChargeCardRequest) -> Result<Charged, EffectError>;
    /// # }
    /// # #[obzenflow_runtime::effects::command]
    /// # #[derive(Clone, Debug)]
    /// # struct Checkout { #[port] card: Port<dyn CardPort> }
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Checkout {
    ///     type Input = Order;
    ///     type Output = Shipped;
    ///
    ///     async fn process(
    ///         &self,
    ///         _: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(ChargeCardRequest).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    ///
    /// A value that is not a request does not compile:
    ///
    /// ```compile_fail,E0277
    /// # use async_trait::async_trait;
    /// # use obzenflow_core::TypedPayload;
    /// # use obzenflow_runtime::effects::{Effects, StageCompletion};
    /// # use obzenflow_runtime::stages::common::handler_error::HandlerError;
    /// # use obzenflow_runtime::stages::common::handlers::EffectfulTransformHandler;
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Clone, Debug, Serialize, Deserialize)]
    /// # struct Order;
    /// # impl TypedPayload for Order { const EVENT_TYPE: &'static str = "docs.call.order"; }
    /// # #[obzenflow_runtime::effects::command]
    /// # #[derive(Clone, Debug)]
    /// # struct Stamper;
    /// #[async_trait]
    /// impl EffectfulTransformHandler for Stamper {
    ///     type Input = Order;
    ///     type Output = Order;
    ///
    ///     async fn process(
    ///         &self,
    ///         order: Order,
    ///         fx: &mut Effects<Self::Output, Self::AllowedEffects>,
    ///     ) -> Result<StageCompletion<Self::Output>, HandlerError> {
    ///         fx.call(order).await?;
    ///         Ok(fx.complete()?)
    ///     }
    /// }
    /// ```
    pub async fn call<R, At, Proof>(&mut self, request: R) -> Result<R::Outcome, EffectError>
    where
        R: CallRequest + RequestAllowed<AllowedEffects, At> + RequestOutcomeFits<Output, Proof>,
    {
        let projection = self.core.project_named_effect::<Call<R>>()?;
        Box::pin(self.core.perform(Call::new(request, projection))).await
    }

    /// Capture deterministic ambient data. Capture records are framework
    /// evidence outside the stage's outcome, so they need no output member.
    pub async fn capture<T>(&mut self, label: &'static str, value: T) -> Result<T, EffectError>
    where
        T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static,
    {
        self.core.capture(label, value).await
    }

    /// Complete an invocation that authored at least one durable output fact.
    pub fn complete(&self) -> Result<StageCompletion<Output>, EffectError> {
        self.core.ensure_authoring_open()?;
        let (committed, event_types) = self.core.committed_fact_evidence();
        if committed == 0 {
            return Err(EffectError::CompletedWithoutOutput {
                stage_key: self.core.stage_key().to_string(),
            });
        }
        Ok(StageCompletion::new(committed, event_types))
    }

    /// Complete a deliberately output-free invocation.
    pub fn complete_empty(&self) -> Result<StageCompletion<Output>, EffectError> {
        self.core.ensure_authoring_open()?;
        let (committed, event_types) = self.core.committed_fact_evidence();
        if committed != 0 {
            return Err(EffectError::CompletedEmptyWithOutput {
                stage_key: self.core.stage_key().to_string(),
                committed,
            });
        }
        Ok(StageCompletion::new(committed, event_types))
    }

    /// Complete with one deterministic fact before the first effect.
    ///
    /// This operation keeps the history preflight, resume-to-live admission,
    /// emission, and completion ordering indivisible at the authoring
    /// surface. It is useful when request preparation fails before an effect
    /// exists, and prevents such a fact from replacing archived or in-doubt
    /// effect history.
    #[doc(hidden)]
    pub async fn complete_with_pre_effect_fact<T, At>(
        &mut self,
        fact: T,
    ) -> Result<StageCompletion<Output>, EffectError>
    where
        T: TypedPayload + OutputAllowsFact<Output, At>,
    {
        self.core.preflight_next_effect_cursor_is_empty().await?;
        self.core.emit_pre_effect(fact).await?;
        self.complete()
    }

    pub(crate) fn drain_committed_facts(&mut self) -> Vec<ChainEvent> {
        self.core.drain_committed_facts()
    }

    pub(crate) fn authoring_halt_error(
        &self,
    ) -> Option<crate::stages::common::handler_error::HandlerError> {
        self.core.authoring_halt_error()
    }

    pub(crate) async fn end_of_invocation_fatal(
        &mut self,
    ) -> Result<Option<crate::stages::common::handler_error::StageFatal>, EffectError> {
        if let Err(error) = self.core.settle_without_action().await {
            return match self.core.authoring_halt_fatal() {
                Some(fatal) => Ok(Some(fatal)),
                None => Err(error),
            };
        }
        Ok(self.core.settlement_divergence().await)
    }
}
