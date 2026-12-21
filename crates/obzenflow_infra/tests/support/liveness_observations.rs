// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use obzenflow_core::event::EdgeLivenessState;
use obzenflow_core::StageId;
use obzenflow_runtime::stages::LivenessSnapshots;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};

#[derive(Default)]
pub struct LivenessTrace {
    pub source: Arc<Mutex<Option<LivenessSnapshots>>>,
    pub states: Vec<(StageId, StageId, EdgeLivenessState)>,
}

impl LivenessTrace {
    pub fn capture(&mut self) {
        let source = self.source.lock().unwrap().clone();
        let Some(source) = source else { return };
        source.with_read(|stages| {
            for edge in stages.values().flat_map(|stage| &stage.edges) {
                let last = self
                    .states
                    .iter()
                    .rev()
                    .find(|(upstream, reader, _)| {
                        *upstream == edge.upstream && *reader == edge.reader
                    })
                    .map(|(_, _, state)| *state);
                if last != Some(edge.state) {
                    self.states.push((edge.upstream, edge.reader, edge.state));
                }
            }
        });
    }

    pub fn readers_healthy_again(&self) -> HashSet<StageId> {
        self.states
            .iter()
            .enumerate()
            .filter(|(_, (_, _, state))| *state != EdgeLivenessState::Healthy)
            .filter(|(index, (upstream, reader, _))| {
                self.states[index + 1..]
                    .iter()
                    .any(|later| *later == (*upstream, *reader, EdgeLivenessState::Healthy))
            })
            .map(|(_, (_, reader, _))| *reader)
            .collect()
    }
}
