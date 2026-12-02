use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        ClaudeToolReply, ClaudeTools, Escalation, EscalationTrigger, ToolDefinition,
        ToolResultContent,
        durability::{ClaudeExtract, ClaudeFold},
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
};
use nanocode_durability_core::{
    DurableFold, Fact, Marker, Outcome, TurnStatus, commit_fact, fold_facts,
};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, Meter, Reads, Status, ThinkingRetention};
use nanocode_gates::{
    Extract, GateConfig, GateFacts, GateStateStore, Policy, Tools, Window, Workspace,
};
use nanocode_sync::Atom;
use nanocode_tool_host::{
    ToolOutput,
    effects::{EffectClass, Recovered},
    embedded::HostFuture,
};
use nanocode_workspace_fs::{Batch, Blob, Digest, Entry, Failure, Manifest, PARENT_MODE, Store};
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

const SCOPE: &str = "backend-facts-gates";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e03";
const OPERATION: &str = "gated-turn";
const MODEL: &str = "claude-haiku-5-5";
const ESCALATED: &str = "claude-opus-4-6";
const TOOL: &str = "exec";
const LOOK: &str = "look";
const PROMPT: &str = "run the gated tool rounds";
const DONE: &str = "done";
const SUMMARIZED: &str = "rounds-summarized-";
const COMPACTION_PROMPT: &str = "CRITICAL: Respond with TEXT ONLY.";
const CONTINUED: &str = "This session is being continued from a previous conversation";
const HOST_CRASHED: &str = "interrupted by a host crash";
const DIRECTORY: &str = "src";
const VIEWED: &str = "src/look.rs";
const VIEWED_FILE: &str = "fn look() {}\n\tlet seen = 1;\n";
const FILE_MODE: u32 = 0o644;
const VERSION: u64 = 1;
const MAX_ROUNDS: u64 = 4;
const COMPACT_ODDS: u64 = 4;
const COMPACTED_GATE: usize = 2;
const COMPACTED_ROUNDS: u64 = 2;
const COMPACTED_MAX_ROUNDS: u64 = 8;
const THOUGHT: &str = "weighing the next gated round";
const SIGNATURE: &str = "sig-gated-round";
const SEEN_TURNS: u64 = 1;
const PLAIN_TOKENS: u64 = 1;
const COMPACT_LIMIT: u64 = 2_048;
const COMPACT_TOKENS: u64 = 2 * COMPACT_LIMIT;
const CRASH_AFTER: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);

struct Shared {
    rounds: u64,
    reads: bool,
    compact: bool,
    receipts: bool,
    escalate: bool,
    bodies: Atom<Vec<String>>,
    ran: Atom<Vec<String>>,
    runs: AtomicU64,
    looks: AtomicU64,
}

impl Shared {
    fn new(rounds: u64, reads: bool, compact: bool, receipts: bool, escalate: bool) -> Arc<Self> {
        Arc::new(Self {
            rounds,
            reads,
            compact,
            receipts,
            escalate,
            bodies: Atom::default(),
            ran: Atom::default(),
            runs: AtomicU64::new(0),
            looks: AtomicU64::new(0),
        })
    }
}

struct Wire {
    shared: Arc<Shared>,
    epoch: u64,
    hold: Option<usize>,
}

fn texts(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(text) => out.push(text.clone()),
        Value::Array(items) => items.iter().for_each(|item| texts(item, out)),
        Value::Object(fields) => fields.values().for_each(|field| texts(field, out)),
        _ => {}
    }
}

fn summarized(body: &Value) -> u64 {
    let mut found = Vec::new();
    texts(&body["messages"], &mut found);
    found
        .iter()
        .filter_map(|text| {
            let at = text.rfind(SUMMARIZED)? + SUMMARIZED.len();
            let digits: String = text[at..]
                .chars()
                .take_while(char::is_ascii_digit)
                .collect();
            digits.parse::<u64>().ok()
        })
        .max()
        .unwrap_or_default()
}

fn results(body: &Value) -> u64 {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| block["type"] == "tool_result")
        .count() as u64
}

fn compacting(body: &str) -> bool {
    serde_json::from_str::<Value>(body)
        .is_ok_and(|body| body.get("compaction").is_some() || compaction(&body))
}

fn compaction(body: &Value) -> bool {
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .is_some_and(|last| {
            let mut found = Vec::new();
            texts(&last["content"], &mut found);
            found.iter().any(|text| text.contains(COMPACTION_PROMPT))
        })
}

fn sse(id: &str, blocks: &[(Value, Vec<Value>)], stop: &str, input_tokens: u64) -> String {
    let mut list = vec![(
        "message_start",
        json!({"type":"message_start","message":{"id":id,"type":"message","role":"assistant","model":MODEL,"content":[],"stop_reason":null,"stop_sequence":null,"usage":{"input_tokens":input_tokens,"output_tokens":0}}}),
    )];
    for (index, (block, deltas)) in blocks.iter().enumerate() {
        list.push((
            "content_block_start",
            json!({"type":"content_block_start","index":index,"content_block":block}),
        ));
        for delta in deltas {
            list.push((
                "content_block_delta",
                json!({"type":"content_block_delta","index":index,"delta":delta}),
            ));
        }
        list.push((
            "content_block_stop",
            json!({"type":"content_block_stop","index":index}),
        ));
    }
    list.push((
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":stop,"stop_sequence":null},"usage":{"output_tokens":1}}),
    ));
    list.push(("message_stop", json!({"type":"message_stop"})));
    list.into_iter()
        .map(|(name, event)| format!("event: {name}\ndata: {event}\n\n"))
        .collect()
}

fn text_block(text: &str) -> (Value, Vec<Value>) {
    (
        json!({"type": "text", "text": ""}),
        vec![json!({"type": "text_delta", "text": text})],
    )
}

fn thinking_block(answered: u64) -> (Value, Vec<Value>) {
    (
        json!({"type": "thinking", "thinking": "", "signature": ""}),
        vec![
            json!({"type": "thinking_delta", "thinking": format!("{THOUGHT} {answered}")}),
            json!({"type": "signature_delta", "signature": SIGNATURE}),
        ],
    )
}

fn tool_block(id: String, name: &str) -> (Value, Vec<Value>) {
    (
        json!({"type": "tool_use", "id": id, "name": name, "input": {}}),
        vec![json!({"type": "input_json_delta", "partial_json": "{}"})],
    )
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            let index = self.shared.bodies.update(|bodies| {
                bodies.push(text.clone());
                bodies.len() - 1
            });
            if self.hold == Some(index) {
                return std::future::pending().await;
            }
            let per_round = if self.shared.reads { 2 } else { 1 };
            let answered = summarized(&body) + results(&body) / per_round;
            let message = format!("msg_{}_{answered}_{}", self.epoch, results(&body));
            let tokens = if self.shared.compact {
                COMPACT_TOKENS
            } else {
                PLAIN_TOKENS
            };
            let sse = if body.get("compaction").is_some() {
                sse(&message, &[text_block(DONE)], "end_turn", tokens)
            } else if compaction(&body) {
                sse(
                    &message,
                    &[text_block(&format!("{SUMMARIZED}{answered}"))],
                    "end_turn",
                    tokens,
                )
            } else if answered < self.shared.rounds {
                let mut blocks = vec![
                    thinking_block(answered),
                    tool_block(format!("toolu_gate_{answered}"), TOOL),
                ];
                if self.shared.reads {
                    blocks.push(tool_block(format!("toolu_look_{answered}"), LOOK));
                }
                sse(&message, &blocks, "tool_use", tokens)
            } else {
                sse(&message, &[text_block(DONE)], "end_turn", tokens)
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct Classes {
    shared: Arc<Shared>,
}

impl Tools for Classes {
    fn effect(&self, tool: &str) -> EffectClass {
        if tool == LOOK {
            EffectClass::None
        } else {
            EffectClass::External
        }
    }

    fn reads(&self, tool: &str) -> bool {
        tool == LOOK
    }

    fn viewed(&self, tool: &str, _input: &[u8]) -> Option<String> {
        (tool == LOOK).then(|| VIEWED.to_owned())
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a nanocode_gatelog::Key,
    ) -> HostFuture<'a, Result<Recovered, String>> {
        let receipt = self
            .shared
            .ran
            .read(|ran| ran.last().cloned())
            .filter(|_| self.shared.receipts);
        Box::pin(async move {
            Ok(receipt.map_or(Recovered::Unknown, |text| {
                Recovered::Output(ToolOutput::text(text))
            }))
        })
    }
}

struct Files {
    manifest: Manifest,
    blob: Blob,
}

impl Files {
    fn new() -> Self {
        let blob = Blob::new(nanocode_bytes::Bytes::from(VIEWED_FILE.as_bytes().to_vec()));
        let mut entries = std::collections::BTreeMap::new();
        entries.insert(
            DIRECTORY.to_owned(),
            Entry::Dir {
                mode: PARENT_MODE,
                mtime_ns: 0,
            },
        );
        entries.insert(
            VIEWED.to_owned(),
            Entry::File {
                digest: *blob.digest(),
                size: blob.bytes().len() as u64,
                mode: FILE_MODE,
                mtime_ns: 0,
                link: None,
            },
        );
        Self {
            manifest: Manifest::from_entries(VERSION, entries)
                .expect("the viewed workspace is valid"),
            blob,
        }
    }
}

impl Store for Files {
    fn load<'a>(
        &'a self,
        _workspace: &'a str,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<Manifest, Failure>> {
        Box::pin(std::future::ready(Ok(self.manifest.clone())))
    }

    fn commit<'a>(
        &'a self,
        _workspace: &'a str,
        _batch: &'a Batch,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<u64, Failure>> {
        Box::pin(std::future::ready(Ok(self.manifest.version())))
    }

    fn blob<'a>(
        &'a self,
        _digest: &'a Digest,
    ) -> nanocode_durability_core::StoreFuture<'a, Result<Blob, Failure>> {
        Box::pin(std::future::ready(Ok(self.blob.clone())))
    }
}

impl Workspace for Files {
    fn manifest(&self) -> Manifest {
        self.manifest.clone()
    }

    fn store(&self) -> &dyn Store {
        self
    }
}

fn numbered(file: &str) -> String {
    file.split('\n')
        .enumerate()
        .map(|(index, line)| format!("{}\t{line}", index + 1))
        .collect::<Vec<_>>()
        .join("\n")
}

fn config(gates: Arc<MemoryGates>, shared: Arc<Shared>) -> GateConfig {
    GateConfig {
        store: gates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned(), LOOK.to_owned()])),
        tools: Arc::new(Classes { shared }),
        workspace: Some(Arc::new(Files::new())),
    }
}

fn definition(name: &str, description: &str) -> ToolDefinition {
    ToolDefinition {
        name: name.into(),
        description: description.into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    }
}

fn catalog(shared: Arc<Shared>) -> ClaudeTools {
    let looked = Arc::clone(&shared);
    ClaudeTools::new()
        .tool_with_context(definition(TOOL, "a side-effecting tool"), move |_, _| {
            let shared = Arc::clone(&shared);
            async move {
                let run = shared.runs.fetch_add(1, Ordering::AcqRel);
                let text = format!("ran {run}");
                shared.ran.update(|ran| ran.push(text.clone()));
                Ok(ClaudeToolReply::success(ToolResultContent::Text(text)))
            }
        })
        .tool_with_context(definition(LOOK, "a read-only tool"), move |_, _| {
            let shared = Arc::clone(&looked);
            async move {
                shared.looks.fetch_add(1, Ordering::AcqRel);
                Ok(ClaudeToolReply::success(ToolResultContent::Text(numbered(
                    VIEWED_FILE,
                ))))
            }
        })
}

struct Refolded {
    request: Option<Vec<u8>>,
    reads: Reads,
    meter: Meter,
}

async fn refolded(gates: &MemoryGates, shared: Arc<Shared>) -> Result<Refolded, String> {
    let copy = Arc::new(gates.copied());
    let facts = GateFacts::new(config(Arc::clone(&copy), shared));
    let log = facts.log(SESSION);
    let folded = fold_facts::<ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("refold the gate log: {error}"))?;
    let request = if folded.seq() == 0 {
        None
    } else {
        Some(
            folded
                .state()
                .request()
                .map_err(|error| format!("render the refolded gate log: {error}"))?,
        )
    };
    Ok(Refolded {
        request,
        reads: copy.reads(),
        meter: copy.meter(),
    })
}

async fn turn(gates: Arc<MemoryGates>, wire: Wire) -> Result<String, String> {
    let shared = Arc::clone(&wire.shared);
    let compact = shared.compact;
    let escalate = shared.escalate;
    let facts = Arc::new(GateFacts::new(config(gates, Arc::clone(&shared))));
    let log = facts.log(SESSION);
    let state = DurableSession::open(GateStateStore::new(facts), SESSION)
        .await
        .map_err(|error| error.to_string())?;
    let client = ClaudeClient::messages_api(
        "http://model.sim/v1",
        "sk-sim",
        RESPONSE_TIMEOUT,
        RESPONSE_TIMEOUT,
    )
    .map_err(|error| error.to_string())?
    .with_transport(wire);
    let builder = Claude::builder(client, MODEL).session_id(SESSION);
    let builder = match escalate {
        true => builder.escalate(Escalation {
            model: ESCALATED.to_owned(),
            trigger: EscalationTrigger::ContextTokens(std::num::NonZeroU64::MIN),
        }),
        false => builder,
    };
    let (agent, _): (Agent, _) = builder
        .tools_factory(move |_| Ok(catalog(Arc::clone(&shared))))
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    if compact {
        agent
            .set_auto_compact_token_limit(Some(COMPACT_LIMIT))
            .await
            .map_err(|error| error.to_string())?;
    }
    let text = agent
        .prompt(PromptRequest::new(PROMPT).request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map(|result| result.final_message().to_owned())
        .map_err(|error| error.to_string())?;
    let folded = fold_facts::<ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("fold the finished turn: {error}"))?;
    let finished = Fact::Marker(Marker::Status {
        turn: OPERATION.to_owned(),
        status: TurnStatus::Finished {
            last: folded.seq(),
            outcome: Outcome::Completed,
            result: serde_json::value::to_raw_value(&Value::Null)
                .map_err(|error| error.to_string())?,
        },
    });
    commit_fact(&*log, folded, finished)
        .await
        .map_err(|error| format!("claude_gates_close_failed: {error}"))?;
    Ok(text)
}

fn epoch(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &Arc<MemoryGates>,
    wire: Wire,
    limit: Duration,
) -> (Ended, Option<Result<String, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let gates = Arc::clone(gates);
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(turn(gates, wire).await));
    });
    let ended = executor.run(
        vec![task],
        Some(clock.now_ns() + u64::try_from(limit.as_nanos()).expect("the deadline fits in u64")),
    );
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

fn refold(
    seed: u64,
    clock: &Arc<Clock>,
    gates: &MemoryGates,
    shared: &Arc<Shared>,
) -> Result<Refolded, String> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let shared = Arc::clone(shared);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(refolded(gates, shared).await));
    });
    executor.run(vec![task], None);
    out.into_inner().ok_or("the refold never finished")?
}

fn first_difference(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

fn open_round(request: &[u8]) -> bool {
    serde_json::from_slice::<Value>(request).is_ok_and(|body| {
        body["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|last| last["role"] == "assistant" || round_results(last))
    })
}

fn round_results(message: &Value) -> bool {
    message["role"] == "user"
        && message["content"].as_array().is_some_and(|blocks| {
            !blocks.is_empty() && blocks.iter().all(|block| block["type"] == "tool_result")
        })
}

fn compacted(request: &[u8]) -> bool {
    serde_json::from_slice::<Value>(request).is_ok_and(|body| {
        let mut found = Vec::new();
        texts(&body["messages"][0], &mut found);
        found.iter().any(|text| text.contains(CONTINUED))
    })
}

fn crashed_looks(body: &Value) -> usize {
    body["messages"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter(|block| {
            block["type"] == "tool_result"
                && block["tool_use_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("toolu_look_"))
                && block["content"].to_string().contains(HOST_CRASHED)
        })
        .count()
}

fn viewed_round_trip() -> Result<(), String> {
    let extract = ClaudeExtract::new(vec![LOOK.to_owned()]);
    let wire = nanocode_tool_host::ToolOutput::text(numbered(VIEWED_FILE))
        .into_wire()
        .map_err(|error| error.to_string())?;
    let output = serde_json::value::to_raw_value(&wire).map_err(|error| error.to_string())?;
    match extract.content(&output) {
        Some((Status::Ok, bytes)) if bytes == VIEWED_FILE.as_bytes() => {}
        other => {
            return Err(format!(
                "claude_view_content: a whole-file Read result does not give back its file: {other:?}"
            ));
        }
    }
    let rebuilt = extract.contained(Status::Ok, VIEWED_FILE.as_bytes())?;
    if rebuilt.get() != output.get() {
        return Err(format!(
            "claude_view_contained: a file view rebuilds {} instead of {}",
            rebuilt.get(),
            output.get()
        ));
    }
    Ok(())
}

fn reference(seed: u64, clock: &Arc<Clock>, shared: &Arc<Shared>) -> Result<Vec<String>, String> {
    let gates = Arc::new(MemoryGates::new());
    let wire = Wire {
        shared: Arc::clone(shared),
        epoch: 0,
        hold: None,
    };
    match epoch(seed, clock, &gates, wire, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => Ok(shared.bodies.read(Clone::clone)),
        outcome => Err(format!("the uncrashed gated Claude turn: {outcome:?}")),
    }
}

fn resumed_matches(
    shape: &str,
    live: &[String],
    resumed: &[String],
    (crash, compact): (usize, bool),
) -> Result<(), String> {
    let Some(from) = live
        .len()
        .checked_sub(resumed.len())
        .filter(|from| *from == crash || (compact && *from < crash))
    else {
        return Err(format!(
            "claude_gates_resumed_requests: the resumed turn ({shape}) sent {} requests where the uncrashed turn sent {} from the crash on",
            resumed.len(),
            live.len() - crash
        ));
    };
    if let Some((index, (live, resumed))) = live[from..]
        .iter()
        .zip(resumed)
        .enumerate()
        .find(|(_, (live, resumed))| live != resumed)
    {
        let at = first_difference(live.as_bytes(), resumed.as_bytes());
        return Err(format!(
            "claude_gates_resumed_requests: resumed request {index} ({shape}) differs from the uncrashed turn's request {} at byte {at}: live {:?} resumed {:?}",
            from + index,
            &live[at.saturating_sub(120)..(at + 120).min(live.len())],
            &resumed[at.saturating_sub(120)..(at + 120).min(resumed.len())]
        ));
    }
    Ok(())
}

#[derive(Clone, Copy)]
struct Draws {
    rounds: u64,
    reads: bool,
    compact: bool,
    receipts: bool,
    escalate: bool,
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    viewed_round_trip()?;
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let compact = rng.below(COMPACT_ODDS) != 0;
    let (fewest, most) = if compact {
        (COMPACTED_ROUNDS, COMPACTED_MAX_ROUNDS)
    } else {
        (1, MAX_ROUNDS)
    };
    let draws = Draws {
        rounds: fewest + rng.below(most + 1 - fewest),
        reads: rng.below(2) == 1,
        compact,
        receipts: !compact || rng.below(COMPACT_ODDS) != 0,
        escalate: rng.below(COMPACT_ODDS) != 0,
    };
    crate::host::entered(seed, &clock, || {
        let live = reference(
            seed,
            &clock,
            &Shared::new(
                draws.rounds,
                draws.reads,
                draws.compact,
                draws.receipts,
                draws.escalate,
            ),
        )?;
        let settled = live
            .iter()
            .position(|body| compacting(body))
            .map_or(0, |at| at + COMPACTED_GATE);
        let mut crashes = vec![
            usize::try_from(rng.below(live.len() as u64)).expect("a request index fits usize"),
        ];
        crashes.extend(
            live.len()
                .checked_sub(settled)
                .filter(|after| *after > 0 && settled > 0)
                .map(|after| {
                    settled
                        + usize::try_from(rng.below(after as u64))
                            .expect("a request index fits usize")
                }),
        );
        crashes.extend(live.iter().position(|body| body.contains(ESCALATED)));
        crashes.sort_unstable();
        crashes.dedup();
        crashes.into_iter().try_fold(FNV_OFFSET, |digest, crash| {
            crash_and_resume(seed, &clock, &live, crash, draws)
                .map(|sent| fnv(digest, &sent.to_le_bytes()))
        })
    })
}

fn crash_and_resume(
    seed: u64,
    clock: &Arc<Clock>,
    live: &[String],
    crash: usize,
    draws: Draws,
) -> Result<u64, String> {
    let Draws {
        rounds,
        reads,
        compact,
        receipts,
        escalate,
    } = draws;
    let shape = format!(
        "rounds {rounds}, crash at request {crash} of {}, reads {reads}, compact {compact}, receipts {receipts}, escalate {escalate}",
        live.len()
    );
    let shared = Shared::new(rounds, reads, compact, receipts, escalate);
    let gates = Arc::new(MemoryGates::new());
    let held = Wire {
        shared: Arc::clone(&shared),
        epoch: 0,
        hold: Some(crash),
    };
    let first = epoch(seed, clock, &gates, held, CRASH_AFTER);
    if first != (Ended::Crashed, None) {
        return Err(format!(
            "the gated Claude turn never crashed ({shape}): {first:?}"
        ));
    }
    let sent = shared.bodies.read(Vec::len);
    let expected = refold(seed, clock, &gates, &shared)?.request;
    let resumed = Wire {
        shared: Arc::clone(&shared),
        epoch: 1,
        hold: None,
    };
    match epoch(seed, clock, &gates, resumed, RESPONSE_TIMEOUT) {
        (Ended::Finished, Some(Ok(text))) if text == DONE => {}
        outcome => {
            return Err(format!(
                "the resumed gated Claude turn ({shape}): {outcome:?}"
            ));
        }
    }
    let bodies = shared.bodies.read(Clone::clone);
    let resent = bodies
        .get(sent)
        .ok_or("the resumed turn sent no model request")?;
    if let Some(expected) = expected.as_ref().filter(|expected| !open_round(expected))
        && expected.as_slice() != resent.as_bytes()
    {
        let at = first_difference(expected, resent.as_bytes());
        return Err(format!(
            "claude_gates_resume_render: the first request after a crash ({shape}) differs from the refolded gate log at byte {at}: refolded {:?} sent {:?}",
            String::from_utf8_lossy(
                &expected[at.saturating_sub(120)..(at + 120).min(expected.len())]
            ),
            &resent[at.saturating_sub(120)..(at + 120).min(resent.len())]
        ));
    }
    if !bodies[sent..]
        .iter()
        .any(|body| body.contains(HOST_CRASHED))
    {
        resumed_matches(&shape, live, &bodies[sent..], (crash, compact))?;
    }
    let resent: Value = serde_json::from_str(resent).map_err(|error| error.to_string())?;
    let crashed = crashed_looks(&resent);
    if crashed > 0 {
        return Err(format!(
            "claude_gates_read_rerun: the first request after a crash ({shape}) reports {crashed} read-only calls as interrupted instead of running them again"
        ));
    }
    let last = bodies.last().ok_or("no model request")?;
    let prompts = last.matches(PROMPT).count();
    if prompts != 1 && !last.contains(CONTINUED) {
        return Err(format!(
            "claude_gates_prompt_once: the last request ({shape}) holds the prompt {prompts} times"
        ));
    }
    let runs = shared.runs.load(Ordering::Acquire);
    if runs > rounds {
        return Err(format!(
            "claude_gates_effect_once: {runs} tool runs for {rounds} tool calls ({shape})"
        ));
    }
    let ended = refold(seed, clock, &gates, &shared)?;
    if ended.request.as_deref().is_some_and(compacted) && ended.reads.gates >= ended.meter.appends {
        return Err(format!(
            "claude_gates_compaction_root: a compacted session ({shape}) reopens by reading {} of its {} gates",
            ended.reads.gates, ended.meter.appends
        ));
    }
    Ok(bodies
        .iter()
        .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
}
