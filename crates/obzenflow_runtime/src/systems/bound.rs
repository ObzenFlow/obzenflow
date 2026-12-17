// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::effects::ports::SystemType;
use std::path::PathBuf;

/// `Acks` is `System` when a system acknowledges each call that it gets, and `None` when the
/// system sends no acknowledgement. A system that writes to the output of the process gets no
/// answer, so its port `impl` returns `Acks::None` from `acks`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Acks {
    #[default]
    System,
    None,
}

/// `SystemAddress` is the place where a system does its work. It is a file, a database table, a
/// method and route of the run's web host, a server or a model at a configured endpoint. A
/// `Route` is a method and a path, such as `POST /api/bank/tx/events`. A `Server` is the
/// scheme, host and port of a server, such as `https://hacker-news.firebaseio.com`. The flow
/// build reads the address from [`SystemConfig::address`](super::SystemConfig::address), or
/// from the `address` method of the port when the flow binds the system with
/// [`Port::to`](super::Port::to). The address holds no user, password, token, query or
/// connection string.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum SystemAddress {
    File(PathBuf),
    Database {
        host: String,
        database: String,
        schema: String,
        table: String,
    },
    Route(String),
    Server(String),
    Model {
        endpoint: String,
        model: String,
    },
}

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum SystemGroup {
    Address(&'static str, SystemAddress),
    Binding(u64),
}

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundSystem {
    system_type: SystemType,
    acks: Acks,
    address: Option<SystemAddress>,
    binding: u64,
}

impl BoundSystem {
    pub(crate) fn new(system_type: SystemType, acks: Acks, address: Option<SystemAddress>) -> Self {
        Self {
            system_type,
            acks,
            address,
            binding: 0,
        }
    }

    pub(crate) fn with_binding(mut self, binding: u64) -> Self {
        self.binding = binding;
        self
    }

    pub fn type_path(&self) -> &'static str {
        self.system_type.path()
    }

    pub fn acks(&self) -> Acks {
        self.acks
    }

    pub fn address(&self) -> Option<&SystemAddress> {
        self.address.as_ref()
    }

    pub fn group(&self) -> SystemGroup {
        match &self.address {
            Some(address) => SystemGroup::Address(self.type_path(), address.clone()),
            None => SystemGroup::Binding(self.binding),
        }
    }
}
