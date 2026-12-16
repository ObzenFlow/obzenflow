// SPDX-License-Identifier: MIT OR Apache-2.0
// SPDX-FileCopyrightText: 2025-2026 ObzenFlow Contributors
// https://obzenflow.dev

use crate::fake_ai;

use fake_ai::{build_context, chat_model, FakeChatModels};
use obzenflow::ai::{
    self, AiOutcome, AiRole, ChatCompletion, ChatCompletionReply, ChatRequestSpec, Chunk, Partials,
    TriggeredMapReduce, Unkeyed,
};
use obzenflow::middleware::{circuit_breaker, retry};
use obzenflow::stages::sinks::DiscardSink;
use obzenflow::stages::sources::ValuesSource;
use obzenflow_core::TypedPayload;
use obzenflow_dsl::{ai, flow, join, sink, source, FlowDefinition};
use obzenflow_infra::journal::memory_journals;
use obzenflow_runtime::commands::perform;
use obzenflow_runtime::effects::EffectError;
use obzenflow_runtime::stages::common::handler_error::HandlerError;
use obzenflow_runtime::stages::common::handlers::{JoinReferenceView, TypedJoinHandler};
use obzenflow_runtime::systems::Port;
use obzenflow_topology::{MiddlewareFamily, MiddlewareOperation, PortRelationInfo};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug, Serialize, Deserialize)]
struct BuildOnlyItem {
    value: u64,
}
impl TypedPayload for BuildOnlyItem {
    const EVENT_TYPE: &'static str = "regression.amr.item";
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct BuildOnlyPartial {
    value: u64,
}
impl TypedPayload for BuildOnlyPartial {
    const EVENT_TYPE: &'static str = "regression.amr.partial";
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct BuildOnlyOut {
    total: u64,
}
impl TypedPayload for BuildOnlyOut {
    const EVENT_TYPE: &'static str = "regression.amr.out";
}

#[derive(Clone, Copy)]
struct SumMap;

impl AiRole<Chunk<BuildOnlyItem>> for SumMap {
    type Effect = ChatCompletion;
    type Out = BuildOnlyPartial;

    fn prepare(&self, chunk: &Chunk<BuildOnlyItem>) -> Result<ChatRequestSpec, HandlerError> {
        let values: Vec<String> = chunk.iter().map(|item| item.value.to_string()).collect();
        Ok(ChatRequestSpec::new("Sum the items.", values.join(" ")))
    }

    fn interpret(
        &self,
        chunk: Chunk<BuildOnlyItem>,
        call: AiOutcome<ChatCompletionReply>,
    ) -> Result<BuildOnlyPartial, HandlerError> {
        call.replied()?;
        Ok(BuildOnlyPartial {
            value: chunk.iter().map(|item| item.value).sum(),
        })
    }
}

#[derive(Clone, Copy)]
struct SumReduce;

impl AiRole<Partials<BuildOnlyItem, BuildOnlyPartial>> for SumReduce {
    type Effect = ChatCompletion;
    type Out = BuildOnlyOut;

    fn prepare(
        &self,
        input: &Partials<BuildOnlyItem, BuildOnlyPartial>,
    ) -> Result<ChatRequestSpec, HandlerError> {
        Ok(ChatRequestSpec::new(
            "Sum the partials.",
            format!("{} partials", input.partials().len()),
        ))
    }

    fn interpret(
        &self,
        input: Partials<BuildOnlyItem, BuildOnlyPartial>,
        call: AiOutcome<ChatCompletionReply>,
    ) -> Result<BuildOnlyOut, HandlerError> {
        call.replied()?;
        Ok(BuildOnlyOut {
            total: input.partials().iter().map(|partial| partial.value).sum(),
        })
    }
}

type Digest = TriggeredMapReduce<SumMap, SumReduce, BuildOnlyItem, Unkeyed>;

fn digest() -> Digest {
    ai::map(SumMap).chunks(1).reduce(SumReduce).on_eof()
}

fn models() -> FakeChatModels {
    FakeChatModels::replying(|_| "ok".to_string())
}

#[obzenflow_runtime::effects::port]
trait CollectOutPort: Send + Sync {
    #[effect(type = "regression.amr.collect", at_least_once, records = reply)]
    fn collect(&self, out: &BuildOnlyOut) -> Result<(), EffectError>;
}

struct Collect {
    rows: Arc<Mutex<Vec<BuildOnlyOut>>>,
}

impl CollectOutPort for Collect {
    fn collect(&self, out: &BuildOnlyOut) -> Result<(), EffectError> {
        self.rows.lock().expect("collected rows").push(out.clone());
        Ok(())
    }
}

#[tokio::test]
async fn ordinary_flow_builder_accepts_ai_map_reduce_with_subgraph_attached() {
    let result = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let out = DiscardSink::<BuildOnlyOut>::new();
        let digest = digest();

        Ok(flow! {
            name: "amr_build_only",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await;

    result.unwrap_or_else(|err| {
        panic!(
            "the ordinary flow builder must accept a map-reduce ai! stage under the \
             composite-internal-edge rule: {err:?}"
        )
    });
}

#[tokio::test]
async fn a_rolling_trigger_reduces_once_per_k_chunks_and_the_remainder_at_end_of_input() {
    let fake = models();
    let rows = Arc::new(Mutex::new(Vec::new()));
    let out =
        perform(|out: &BuildOnlyOut| out.clone()).through(Port::to(Collect { rows: rows.clone() }));
    let handle = FlowDefinition::materialize(move |_| {
        let items = ValuesSource::new(
            (1..=5)
                .map(|value| BuildOnlyItem { value })
                .collect::<Vec<_>>(),
        );
        let digest = ai::map(SumMap)
            .chunks(1)
            .reduce(SumReduce)
            .every_n_chunks(2);

        Ok(flow! {
            name: "amr_every_n_chunks",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        })
    })
    .build(build_context(&fake, "deterministic"))
    .await
    .expect("a rolling map-reduce ai! flow should build");
    handle
        .run()
        .await
        .expect("a rolling map-reduce ai! flow should run");

    assert_eq!(
        *rows.lock().unwrap(),
        vec![
            BuildOnlyOut { total: 3 },
            BuildOnlyOut { total: 7 },
            BuildOnlyOut { total: 5 },
        ]
    );
    assert_eq!(fake.call_count(), 8, "five groups and three reduces");
}

#[tokio::test]
async fn boundary_type_mismatch_names_output() {
    let result = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let wrong = DiscardSink::<BuildOnlyItem>::new();
        let digest = digest();

        Ok(flow! {
            name: "amr_boundary_mismatch",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                wrong = sink!(BuildOnlyItem => wrong);
            },

            topology: {
                items |> digest;
                digest |> wrong;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await;

    let err = match result {
        Ok(_) => panic!("expected an edge-typing failure at the composite boundary"),
        Err(err) => err,
    };
    let message = format!("{err:?}");
    assert!(
        message.contains("digest__reduce"),
        "error should name the member stage: {message}"
    );
    assert!(
        message.contains("composite 'digest' output 'out'"),
        "error should name the composite and its output: {message}"
    );
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct JoinStreamP {
    key: u64,
}
impl TypedPayload for JoinStreamP {
    const EVENT_TYPE: &'static str = "regression.amr.join_stream";
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct JoinedP {
    key: u64,
}
impl TypedPayload for JoinedP {
    const EVENT_TYPE: &'static str = "regression.amr.joined";
}

#[derive(Clone, Debug)]
struct LocalNoopJoin;

impl TypedJoinHandler for LocalNoopJoin {
    type State = ();
    type ReferenceKey = ();
    type Reference = BuildOnlyOut;
    type Stream = JoinStreamP;
    type Output = JoinedP;

    fn initial_state(&self) -> Self::State {}

    fn admit_reference(&self, _reference: &Self::Reference) -> Result<(), HandlerError> {
        Ok(())
    }

    fn process_stream(
        &self,
        _state: &mut Self::State,
        _references: &mut JoinReferenceView<'_, (), BuildOnlyOut>,
        _stream: JoinStreamP,
    ) -> std::result::Result<Vec<JoinedP>, HandlerError> {
        Ok(vec![])
    }
}

#[tokio::test]
async fn join_reference_composite_input_resolves() {
    let result = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let stream_handler = ValuesSource::new(Vec::<JoinStreamP>::new());
        let join_handler = LocalNoopJoin;
        let joined = DiscardSink::<JoinedP>::new();
        let digest = digest();

        Ok(flow! {
            name: "amr_join_reference",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                stream_src = source!(JoinStreamP => stream_handler);
                enrich = join!(catalog digest: BuildOnlyOut, JoinStreamP -> JoinedP => join_handler);
                joined = sink!(JoinedP => joined);
            },

            topology: {
                items |> digest;
                (digest, stream_src) |> enrich;
                enrich |> joined;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await;

    result.unwrap_or_else(|err| {
        panic!("the join on the ai! stage did not resolve through its typed output: {err:?}")
    });
}

#[cfg(feature = "test-support")]
#[tokio::test]
async fn ordinary_rust_bindings_remain_visible_to_test_flow() {
    let fake = models();
    let result = async {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let out = DiscardSink::<BuildOnlyOut>::new();
        let digest = digest();

        obzenflow_dsl::test_flow! {
            build_context: build_context(&fake, "deterministic"),
            name: "amr_test_flow_binding_hygiene",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        }
        .await
    }
    .await;

    result.expect("ordinary Rust locals must remain visible to test_flow!");
}

#[tokio::test]
async fn built_flow_serializes_canonical_boundary_payload_types_exactly_once() {
    let handle = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let out = DiscardSink::<BuildOnlyOut>::new();
        let digest = digest();

        Ok(flow! {
            name: "amr_boundary_payload_contract",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await
    .expect("typed map-reduce ai! flow should build");

    let topology = handle.topology().expect("built flow exposes topology");
    let digest = topology
        .subgraphs()
        .iter()
        .find(|subgraph| subgraph.subgraph_id == "ai_map_reduce:digest")
        .expect("digest subgraph");
    let input = digest
        .inputs
        .iter()
        .find(|input| input.name == "in")
        .expect("input");
    let output = digest
        .outputs
        .iter()
        .find(|output| output.name == "out")
        .expect("output");

    assert_eq!(
        input.payload_event_types,
        vec![BuildOnlyItem::event_type_name()]
    );
    assert_eq!(
        output.payload_event_types,
        vec![BuildOnlyOut::event_type_name()]
    );

    let serialized = serde_json::to_string(&*topology).expect("topology serializes");
    assert!(serialized.contains("regression.amr.item"));
    assert!(serialized.contains("regression.amr.out"));
    assert!(
        !serialized.contains(".v1.v1"),
        "boundary payload event types must already be canonical: {serialized}"
    );
}

#[derive(Clone, Copy)]
struct TagOne;

impl AiRole<BuildOnlyItem> for TagOne {
    type Effect = ChatCompletion;
    type Out = BuildOnlyPartial;

    fn prepare(&self, item: &BuildOnlyItem) -> Result<ChatRequestSpec, HandlerError> {
        Ok(ChatRequestSpec::new(
            "Tag the item.",
            item.value.to_string(),
        ))
    }

    fn interpret(
        &self,
        item: BuildOnlyItem,
        call: AiOutcome<ChatCompletionReply>,
    ) -> Result<BuildOnlyPartial, HandlerError> {
        call.replied()?;
        Ok(BuildOnlyPartial { value: item.value })
    }
}

#[tokio::test]
async fn infer_map_and_map_reduce_lower_to_one_two_and_four_members() {
    let handle = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let brief = ai::infer(TagOne);
        let tag = ai::map(SumMap).chunks(2);
        let tag_breaker = circuit_breaker().consecutive_failures(3);
        let tag_retry = retry();
        let digest = digest();
        let briefs = DiscardSink::<BuildOnlyPartial>::new();
        let tags = DiscardSink::<BuildOnlyPartial>::new();
        let digests = DiscardSink::<BuildOnlyOut>::new();

        Ok(flow! {
            name: "amr_shapes",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                brief = ai!(BuildOnlyItem -> BuildOnlyPartial => brief);
                tag = ai!(BuildOnlyItem -> BuildOnlyPartial with { tag_breaker, tag_retry } => tag);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                briefs = sink!(BuildOnlyPartial => briefs);
                tags = sink!(BuildOnlyPartial => tags);
                digests = sink!(BuildOnlyOut => digests);
            },

            topology: {
                items |> brief;
                items |> tag;
                items |> digest;
                brief |> briefs;
                tag |> tags;
                digest |> digests;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await
    .expect("every ai! shape builds");

    let topology = handle
        .topology()
        .expect("a built flow carries its topology");
    let names = topology
        .stages()
        .map(|stage| (stage.id, stage.name.clone()))
        .collect::<std::collections::HashMap<_, _>>();
    assert!(names.values().any(|name| name == "brief"));
    let members = |binding: &str| {
        let subgraph = topology
            .subgraphs()
            .iter()
            .find(|subgraph| subgraph.binding == binding)
            .unwrap_or_else(|| panic!("`{binding}` lowers to a composite"));
        let mut members = subgraph
            .member_stage_ids
            .iter()
            .map(|id| names[id].clone())
            .collect::<Vec<_>>();
        members.sort();
        members
    };
    assert!(
        topology
            .subgraphs()
            .iter()
            .all(|subgraph| subgraph.binding != "brief"),
        "an infer stage is its one generated member"
    );
    assert_eq!(members("tag"), ["tag__chunk", "tag__map"]);
    assert_eq!(
        members("digest"),
        [
            "digest__chunk",
            "digest__collect",
            "digest__map",
            "digest__reduce"
        ]
    );

    let tag = topology
        .subgraphs()
        .iter()
        .find(|subgraph| subgraph.binding == "tag")
        .expect("`tag` lowers to a composite");
    assert_eq!(
        (tag.kind.as_str(), tag.schema_version, tag.collapsible),
        ("ai_map", 1, true)
    );
    assert_eq!(
        (
            names[&tag.entry_stage_ids[0]].as_str(),
            names[&tag.exit_stage_ids[0]].as_str()
        ),
        ("tag__chunk", "tag__map")
    );
    let stage = |name: &str| {
        topology
            .stages()
            .find(|stage| stage.name == name)
            .unwrap_or_else(|| panic!("`{name}` is a stage"))
    };
    let attachments = |name: &str| {
        stage(name)
            .middleware
            .iter()
            .flat_map(|middleware| &middleware.attachments)
            .map(|attachment| (attachment.family(), attachment.operation.clone()))
            .collect::<Vec<_>>()
    };
    assert!(stage("tag__chunk").ports.is_empty());
    assert!(attachments("tag__chunk").is_empty());
    let [row] = stage("tag__map").ports.as_slice() else {
        panic!("`tag__map` has one port row");
    };
    let PortRelationInfo::Asks { requests, .. } = &row.relation else {
        panic!("`tag__map` asks its model");
    };
    let [request] = requests.as_slice() else {
        panic!("`tag__map` has one request");
    };
    let chat = "obzenflow.ai.chat_completion";
    assert_eq!(
        (row.port.as_str(), request.effect_type.as_str()),
        ("ChatModel", chat)
    );
    let call = MiddlewareOperation::Effect {
        effect_type: chat.to_string(),
    };
    assert_eq!(
        attachments("tag__map"),
        [
            (MiddlewareFamily::Retry, call.clone()),
            (MiddlewareFamily::CircuitBreaker, call)
        ]
    );
}

#[tokio::test]
async fn a_zero_reduce_trigger_fails_the_build_naming_the_stage() {
    let result = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let out = DiscardSink::<BuildOnlyOut>::new();
        let digest = ai::map(SumMap)
            .chunks(1)
            .reduce(SumReduce)
            .every_n_chunks(0);

        Ok(flow! {
            name: "amr_zero_trigger",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        })
    })
    .build(build_context(&models(), "deterministic"))
    .await;

    let error = match result {
        Ok(_) => panic!("a window that never reduces cannot build"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains("stage `digest`: `.every_n_chunks(0)` can never reduce; use 1 or more"),
        "{error}"
    );
}

#[tokio::test]
async fn a_build_without_a_chat_provider_fails_naming_the_stage() {
    let result = FlowDefinition::materialize(|_| {
        let items = ValuesSource::new(Vec::<BuildOnlyItem>::new());
        let out = DiscardSink::<BuildOnlyOut>::new();
        let digest = digest();

        Ok(flow! {
            name: "amr_no_provider",
            journals: memory_journals(),
            stages: {
                items = source!(BuildOnlyItem => items);
                digest = ai!(BuildOnlyItem -> BuildOnlyOut => digest);
                out = sink!(BuildOnlyOut => out);
            },

            topology: {
                items |> digest;
                digest |> out;
            }
        })
    })
    .build(obzenflow_runtime::run_context::FlowBuildContext::new(
        fake_ai::runtime_config([chat_model("deterministic")], Default::default()),
    ))
    .await;

    let error = match result {
        Ok(_) => panic!("an ai! stage needs a chat model resolver"),
        Err(error) => error.to_string(),
    };
    assert!(
        error.contains(
            "stage `digest`: this build has no ChatModelResolver; enable the `ai` feature or install one with FlowBuildContext::with_ai_models"
        ),
        "{error}"
    );
}
