use std::{
    cell::RefCell,
    collections::BTreeMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, DurableAgentExt, PromptRequest,
    codex::{Model, OpenAiAuth, transport::ResponsesTransport},
    durability::DurableSession,
};
use nanocode_agent_core::SpawnOptions;
use nanocode_backend_codex::durability::CodexExtract;
use nanocode_durability_core::{FactLogs, Outcome};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, ThinkingRetention};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools as GateTools, Window};
use nanocode_subagents::facts;
use nanocode_sync::Atom;
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use super::{Invariant, Run, workload::Workload};
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

pub const COVERAGE: &[&str] = &[
    "codex_children_crash_between_turns",
    "codex_children_crash_in_model_call",
    "codex_children_reopened_with_history",
    "codex_children_tool_rounds",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    ChildInMemory,
    PromptTwice,
}

pub const ALL: [Mutation; 2] = [Mutation::ChildInMemory, Mutation::PromptTwice];

impl Mutation {
    pub const fn name(self) -> &'static str {
        match self {
            Self::ChildInMemory => "codex_children_in_memory",
            Self::PromptTwice => "codex_children_prompt_twice",
        }
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::ChildInMemory => Invariant::D5,
            Self::PromptTwice => Invariant::D2,
        }
    }

    const fn codex(self) -> nanocode_backend_codex::sim::Mutation {
        match self {
            Self::ChildInMemory => nanocode_backend_codex::sim::Mutation::FactsChildInMemory,
            Self::PromptTwice => nanocode_backend_codex::sim::Mutation::HistoryDiffedStale,
        }
    }
}

const SCOPE: &str = "write-set-codex-children";
const REOPENED: &str = "write-set-codex-children-reopened";
const ROOT: &str = "0190f5a2-7c1e-7000-8000-0000005c0de1";
const SPAWN_CALL: &str = "call_spawn_codex_child";
const BASE_URL: &str = "http://model.sim/v1";
const TOOL: &str = "act";
const MARK: &str = "CHILDTURN ";
const TURNS: (u64, u64) = (2, 4);
const ROUNDS: u64 = 3;
const SEEN_TURNS: u64 = 2;
const EPOCH_LIMIT: Duration = Duration::from_secs(600);

struct Shared {
    rounds: Vec<u64>,
    bodies: Atom<Vec<String>>,
    runs: Atom<BTreeMap<(u64, u64), u64>>,
    unclosed: AtomicU64,
}

fn prompt(turn: u64) -> String {
    format!("{MARK}{turn}")
}

fn request_id(turn: u64) -> String {
    format!("codex-child-turn-{turn}")
}

fn done(turn: u64) -> String {
    format!("done {turn}")
}

fn position(body: &Value) -> Option<(u64, u64)> {
    let input = body["input"].as_array()?;
    let (at, turn) = input.iter().enumerate().rev().find_map(|(at, item)| {
        (item["role"] == "user")
            .then(|| item["content"].as_array())
            .flatten()?
            .iter()
            .find_map(|part| part["text"].as_str()?.strip_prefix(MARK)?.parse().ok())
            .map(|turn| (at, turn))
    })?;
    let answered = input[at..]
        .iter()
        .filter(|item| item["type"] == "function_call_output")
        .count() as u64;
    Some((turn, answered))
}

struct Wire {
    shared: Arc<Shared>,
    hold: Option<usize>,
}

impl nanocode::http::Layer for Wire {
    fn send<'a>(
        &'a self,
        request: nanocode::http::Request,
        _next: nanocode::http::Next<'a>,
    ) -> nanocode::http::BoxFuture<'a, Result<nanocode::http::Response, nanocode::http::Error>>
    {
        Box::pin(async move {
            let body = request.body.collect().await?;
            drop(request);
            let text = String::from_utf8_lossy(&body).into_owned();
            let parsed: Value = serde_json::from_str(&text).unwrap_or_default();
            let mut sent = 0;
            self.shared.bodies.update(|bodies| {
                sent = bodies.len();
                bodies.push(text.clone());
            });
            if self.hold == Some(sent) {
                return std::future::pending().await;
            }
            let (turn, answered) = position(&parsed).unwrap_or((u64::MAX, 0));
            let wanted = self
                .shared
                .rounds
                .get(usize::try_from(turn).unwrap_or(usize::MAX))
                .copied()
                .unwrap_or(0);
            let item = if answered < wanted {
                json!({
                    "type": "function_call",
                    "id": format!("fc_{turn}_{answered}"),
                    "call_id": format!("call_{turn}_{answered}"),
                    "name": TOOL,
                    "arguments": json!({"turn": turn, "round": answered}).to_string(),
                })
            } else {
                json!({
                    "type": "message",
                    "id": format!("msg_{turn}"),
                    "role": "assistant",
                    "content": [{"type": "output_text", "text": done(turn)}],
                })
            };
            let id = format!("resp_{turn}_{answered}");
            let events = [
                json!({"type": "response.created", "response": {"id": id}}),
                json!({"type": "response.output_item.done", "output_index": 0, "item": item}),
                json!({"type": "response.completed", "response": {"id": id, "status": "completed", "output": [], "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}}),
            ];
            let sse: String = events
                .iter()
                .map(|event| {
                    format!(
                        "event: {}\ndata: {event}\n\n",
                        event["type"].as_str().unwrap_or_default()
                    )
                })
                .collect();
            Ok(nanocode::http::Response::new(
                nanocode_http::types::StatusCode::OK,
                crate::steercarry::event_stream(),
                Box::pin(nanocode_sync::stream::once(
                    async move { Ok(sse.into_bytes()) },
                )),
            ))
        })
    }
}

struct Act(Arc<Shared>);

impl nanocode::FunctionHandler for Act {
    fn call<'a>(
        &'a self,
        _name: &'a str,
        input: Value,
        _context: nanocode::tools::ToolContext<'a>,
    ) -> nanocode::HostFuture<'a, Result<Value, String>> {
        Box::pin(async move {
            let field = |key: &str| input.get(key).and_then(Value::as_u64).unwrap_or(u64::MAX);
            let key = (field("turn"), field("round"));
            self.0
                .runs
                .update(|runs| *runs.entry(key).or_default() += 1);
            Ok(Value::String(format!("ran {}.{}", key.0, key.1)))
        })
    }
}

struct External;

impl GateTools for External {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

fn config(memory: Arc<MemoryGates>) -> GateConfig {
    GateConfig {
        store: memory,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(CodexExtract::new(false, vec![TOOL.to_owned()])),
        tools: Arc::new(External),
        workspace: None,
    }
}

fn catalog(shared: &Arc<Shared>) -> Result<nanocode::Tools, String> {
    nanocode::Tools::builder()
        .without_defaults()
        .exposure(nanocode_tool_host::ToolExposure::DirectOnly)
        .tool(nanocode::FunctionTool::new(
            TOOL,
            "Record one step of the child's work",
            json!({"type": "object", "properties": {"turn": {"type": "integer"}, "round": {"type": "integer"}}}),
            Arc::new(Act(Arc::clone(shared))),
        ))
        .build()
        .map_err(|error| format!("codex child tools: {error}"))
}

async fn child(
    memory: Arc<MemoryGates>,
    shared: Arc<Shared>,
    hold: Option<usize>,
    turns: std::ops::Range<u64>,
    prompted: Option<u64>,
) -> Result<(), String> {
    let gates = Arc::new(GateFacts::new(config(memory)));
    let state = DurableSession::open(GateStateStore::new(Arc::clone(&gates)), ROOT)
        .await
        .map_err(|error| format!("open the parent session: {error}"))?;
    let openai = nanocode::OpenAi::builder(OpenAiAuth::api_key("sk-sim"))
        .api_base_url(BASE_URL)
        .transport(ResponsesTransport::Https)
        .http_layer(Wire {
            shared: Arc::clone(&shared),
            hold,
        })
        .model(Model::Luna)
        .store(false)
        .build()
        .map_err(|error| format!("openai client: {error}"))?;
    let (parent, _) = nanocode::Agent::builder(openai)
        .tools(catalog(&shared)?)
        .workspace(std::env::temp_dir())
        .durability(state)
        .await
        .map_err(|error| format!("facts-only parent: {error}"))?
        .build()
        .map_err(|error| format!("build the parent: {error}"))?;
    let session = facts::child_state(ROOT, SPAWN_CALL);
    let (child, _): (Agent, _) = parent
        .spawn_with(SpawnOptions::new().session_id(session.clone()))
        .await
        .map_err(|error| format!("spawn the child: {error}"))?;
    let log = gates.scoped(&session, false);
    let mut after = 0;
    for turn in turns {
        let id = request_id(turn);
        let request = PromptRequest::new(prompt(turn)).request_id(id.clone());
        if prompted != Some(turn) {
            let value = serde_json::value::to_raw_value(&request.prompt)
                .map_err(|error| format!("child turn {turn} prompt: {error}"))?;
            let prompted = facts::prompted(&id, value)
                .map_err(|error| format!("child turn {turn} prompt: {error}"))?;
            after = facts::append(&*log, after, facts::stored(prompted))
                .await
                .map_err(|error| format!("child turn {turn} prompt: {error}"))?;
        }
        let answer = child
            .prompt(request)
            .await
            .map_err(|error| format!("child turn {turn}: {error}"))?
            .result()
            .await
            .map_err(|error| format!("child turn {turn} result: {error}"))?
            .final_message()
            .to_owned();
        if answer != done(turn) {
            return Err(format!("child turn {turn} answered {answer:?}"));
        }
        let closed = facts::finished(&id, after, Outcome::Completed)
            .map_err(|error| format!("child turn {turn} close: {error}"))?;
        match facts::append(&*log, after, closed).await {
            Ok(seq) => after = seq,
            Err(_) => {
                shared.unclosed.fetch_add(1, Ordering::AcqRel);
            }
        }
    }
    Ok(())
}

fn epoch(
    seed: u64,
    clock: &Arc<Clock>,
    scope: &str,
    work: impl Future<Output = Result<(), String>>,
) -> (Ended, Option<Result<(), String>>) {
    crate::host::entered(seed, clock, || {
        let result = RefCell::new(None);
        let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, scope));
        let task: Task<'_> = Box::pin(async {
            result.replace(Some(work.await));
        });
        let limit = u64::try_from(EPOCH_LIMIT.as_nanos()).expect("the deadline fits in u64");
        let ended = executor.run(vec![task], Some(clock.now_ns() + limit));
        while !crate::host::spawned().is_empty() {}
        (ended, result.into_inner())
    })
}

fn finished(what: &str, outcome: (Ended, Option<Result<(), String>>)) -> Result<(), String> {
    match outcome {
        (Ended::Finished, Some(Ok(()))) => Ok(()),
        (ended, Some(Err(error))) => Err(format!("{what} ended {ended:?}: {error}")),
        (ended, other) => Err(format!("{what} ended {ended:?} with {other:?}")),
    }
}

fn first_difference(left: &str, right: &str) -> usize {
    left.bytes()
        .zip(right.bytes())
        .take_while(|(left, right)| left == right)
        .count()
}

fn around(text: &str, at: usize) -> String {
    String::from_utf8_lossy(&text.as_bytes()[at.saturating_sub(160)..(at + 160).min(text.len())])
        .into_owned()
}

fn prompt_ids(bodies: &[String]) -> BTreeMap<u64, String> {
    let mut ids = BTreeMap::new();
    for body in bodies {
        let Ok(body) = serde_json::from_str::<Value>(body) else {
            continue;
        };
        for item in body["input"].as_array().into_iter().flatten() {
            let turn = (item["role"] == "user")
                .then(|| item["content"].as_array())
                .flatten()
                .and_then(|content| {
                    content.iter().find_map(|part| {
                        part["text"]
                            .as_str()?
                            .strip_prefix(MARK)?
                            .parse::<u64>()
                            .ok()
                    })
                });
            if let (Some(turn), Some(id)) = (turn, item["id"].as_str()) {
                ids.entry(turn).or_insert_with(|| id.to_owned());
            }
        }
    }
    ids
}

fn shared(rounds: &[u64]) -> Arc<Shared> {
    Arc::new(Shared {
        rounds: rounds.to_vec(),
        bodies: Atom::default(),
        runs: Atom::default(),
        unclosed: AtomicU64::new(0),
    })
}

fn starts(bodies: &[String]) -> Vec<usize> {
    let mut seen = None;
    bodies
        .iter()
        .enumerate()
        .filter_map(|(at, body)| {
            let turn = serde_json::from_str::<Value>(body)
                .ok()
                .and_then(|body| position(&body))
                .map(|(turn, _)| turn);
            (turn != seen).then(|| {
                seen = turn;
                at
            })
        })
        .collect()
}

fn scenario(run: &mut Run) -> Result<(), String> {
    let seed = run.seed;
    let turns = run.rng.range(TURNS.0, TURNS.1);
    let rounds: Vec<u64> = (0..turns).map(|_| run.rng.below(ROUNDS)).collect();
    if rounds.iter().any(|&rounds| rounds > 0) {
        run.cover("codex_children_tool_rounds");
    }
    let clock = Clock::new();
    let reference = shared(&rounds);
    finished(
        "the never-crashed child",
        epoch(
            seed,
            &clock,
            SCOPE,
            child(
                Arc::new(MemoryGates::new()),
                Arc::clone(&reference),
                None,
                0..turns,
                None,
            ),
        ),
    )?;
    let expected = reference.bodies.read(Clone::clone);
    let first_turns = starts(&expected);
    if first_turns.len() as u64 != turns {
        return Err(format!(
            "the never-crashed child sent {} turns of requests, not {turns}",
            first_turns.len()
        ));
    }
    let crashed = run.rng.range(1, turns - 1);
    let in_call = run.rng.below(2) == 0;
    let memory = Arc::new(MemoryGates::new());
    let live = shared(&rounds);
    let (resumed_from, kept) = if in_call {
        run.cover("codex_children_crash_in_model_call");
        let held = first_turns[usize::try_from(crashed).expect("a turn index fits in usize")];
        let first = epoch(
            seed,
            &clock,
            SCOPE,
            child(Arc::clone(&memory), Arc::clone(&live), Some(held), 0..turns, None),
        );
        if !matches!(first, (Ended::Crashed | Ended::Stuck, None)) {
            return Err(format!(
                "the child never crashed in its model call {held}: {:?}",
                first.0
            ));
        }
        (held, held + 1)
    } else {
        run.cover("codex_children_crash_between_turns");
        finished(
            "the child before its crash",
            epoch(
                seed,
                &clock,
                SCOPE,
                child(Arc::clone(&memory), Arc::clone(&live), None, 0..crashed, None),
            ),
        )?;
        let sent = live.bodies.read(Vec::len);
        (sent, sent)
    };
    let before = live.bodies.read(Clone::clone);
    if before.len() != kept || before[..] != expected[..kept] {
        return Err(format!(
            "the child sent {} requests before its crash where the never-crashed child sent {kept}",
            before.len()
        ));
    }
    finished(
        "the reopened child",
        epoch(
            seed,
            &clock,
            REOPENED,
            child(
                Arc::clone(&memory),
                Arc::clone(&live),
                None,
                crashed..turns,
                in_call.then_some(crashed),
            ),
        ),
    )?;
    let bodies = live.bodies.read(Clone::clone);
    let wanted = &expected[resumed_from..];
    let minted = prompt_ids(&bodies[kept..]);
    let named = prompt_ids(wanted);
    let fresh: Vec<(String, String)> = (crashed..turns)
        .filter_map(|turn| {
            let item = |id: &String| {
                format!(
                    r#""id":"{id}","role":"user","content":[{{"type":"input_text","text":"{}""#,
                    prompt(turn)
                )
            };
            Some((item(minted.get(&turn)?), item(named.get(&turn)?)))
        })
        .collect();
    run.count("codex_children_fresh_ids", fresh.len() as u64);
    let resumed: Vec<String> = bodies[kept..]
        .iter()
        .map(|body| {
            fresh.iter().fold(body.clone(), |body, (minted, named)| {
                body.replace(minted, named)
            })
        })
        .collect();
    run.checked(Invariant::D5);
    if let Some((at, (sent, wanted))) = resumed
        .iter()
        .zip(wanted)
        .enumerate()
        .find(|(_, (sent, wanted))| sent != wanted)
    {
        let byte = first_difference(sent, wanted);
        run.fail(
            Invariant::D5,
            format!(
                "codex_children_resume_render: request {at} of the child reopened before turn {crashed} differs from the never-crashed child at byte {byte}: sent ...{}... wanted ...{}...",
                around(sent, byte),
                around(wanted, byte)
            ),
        );
    } else if resumed.len() != wanted.len() {
        run.fail(
            Invariant::D5,
            format!(
                "codex_children_resume_render: the child reopened before turn {crashed} sent {} requests where the never-crashed child sent {}",
                resumed.len(),
                wanted.len()
            ),
        );
    } else {
        run.cover("codex_children_reopened_with_history");
    }
    for (what, sent) in [("never-crashed", &expected), ("reopened", &bodies)] {
        let Some(last) = sent.last() else {
            continue;
        };
        for turn in 0..turns {
            run.checked(Invariant::D2);
            let held = last
                .matches(&format!(r#""text":"{}""#, prompt(turn)))
                .count();
            if held != 1 {
                run.fail(
                    Invariant::D2,
                    format!(
                        "codex_children_prompt_once: the {what} child's last request holds turn {turn}'s prompt {held} times"
                    ),
                );
            }
        }
    }
    run.checked(Invariant::D1);
    let unclosed =
        reference.unclosed.load(Ordering::Acquire) + live.unclosed.load(Ordering::Acquire);
    if unclosed > 0 {
        run.fail(
            Invariant::D1,
            format!("codex_children_turn_closed: {unclosed} child turns could not log their close"),
        );
    }
    run.checked(Invariant::D3);
    let runs = live.runs.read(Clone::clone);
    let wanted_runs = reference.runs.read(Clone::clone);
    if let Some(((turn, round), times)) = runs.iter().find(|(_, times)| **times != 1) {
        run.fail(
            Invariant::D3,
            format!(
                "codex_children_tool_once: the child's tool call {turn}.{round} ran {times} times"
            ),
        );
    } else if runs.keys().ne(wanted_runs.keys()) {
        run.fail(
            Invariant::D3,
            format!(
                "codex_children_tool_once: the child ran tool calls {:?} where the never-crashed child ran {:?}",
                runs.keys().collect::<Vec<_>>(),
                wanted_runs.keys().collect::<Vec<_>>()
            ),
        );
    }
    run.count("codex_children_requests", bodies.len() as u64);
    run.count("codex_children_appends", memory.meter().appends);
    for body in &bodies {
        run.mix(body.as_bytes());
    }
    Ok(())
}

pub fn drive(run: &mut Run, _workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::CodexChildren(*mutation)));
    nanocode_backend_codex::sim::mutate(
        mutation.map_or(nanocode_backend_codex::sim::Mutation::None, Mutation::codex),
    );
    let scenario = scenario(run);
    nanocode_backend_codex::sim::mutate(nanocode_backend_codex::sim::Mutation::None);
    if let Err(error) = scenario {
        run.fail(Invariant::D1, format!("codex_children: {error}"));
    }
}
