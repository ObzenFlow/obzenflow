// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use super::SourceContinuation;
use crate::commands::StageEffectsError;
use crate::effects::ports::SystemType;
use crate::effects::EffectDeclaration;
use obzenflow_core::OneFactOutcome;

pub(super) mod sealed {
    pub trait Admitted<Family: ?Sized> {}
}

#[doc(hidden)]
pub struct AdmittedSource<H> {
    pub(crate) handler: H,
    pub(crate) continuation: SourceContinuation,
    pub(crate) declaration: Result<Option<EffectDeclaration>, StageEffectsError>,
    pub(crate) system_type: SystemType,
}

impl<H> AdmittedSource<H> {
    pub fn handler(&self) -> &H {
        &self.handler
    }

    pub fn continuation(&self) -> SourceContinuation {
        self.continuation
    }

    pub fn system_type(&self) -> &'static str {
        self.system_type.path()
    }

    pub fn effect_declarations(&self) -> Result<Vec<EffectDeclaration>, StageEffectsError> {
        self.declaration
            .clone()
            .map(|declaration| declaration.into_iter().collect())
    }
}

impl<H: super::UnifiedAsyncInfiniteSourceHandler> AdmittedSource<H> {
    pub fn hosted_ingress_slot(&self) -> Option<obzenflow_core::ingress::HostedIngressBindingSlot> {
        self.handler.hosted_ingress_slot()
    }
}

#[doc(hidden)]
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a source handler",
    note = "`source!` takes the handler of a framework builder, a `query(…).through(port)` line or a `subscribe(…).through(port)` line"
)]
pub trait AdmitSource<Family: ?Sized>: sealed::Admitted<Family> + Send + Sync + 'static {
    type Output: OneFactOutcome + Send + Sync + 'static;
    type Handler: Send + Sync + 'static;

    fn admit(self) -> AdmittedSource<Self::Handler>;
}
