use std::{
    cell::RefCell,
    num::NonZeroU64,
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
    durability::{DurableSession, MemoryBlobStore},
};
use nanocode_durability_core::{BlobUrl, DurableFold, fold_facts};
use nanocode_gatelog::{
    AtRisk, Codec, Entry, GateStore, MemoryGates, Resume, Session, ThinkingRetention,
};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools, Window};
use nanocode_sync::Atom;
use nanocode_tool_host::{effects::EffectClass, image::ImageHistory};
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

const SCOPE: &str = "backend-facts-standing";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e04";
const OPERATION: &str = "standing-turn";
const MODEL: &str = "claude-haiku-5-5";
const ESCALATED: &str = "claude-opus-4-6";
const TOOL: &str = "exec";
const PROMPT: &str = "run the escalating tool rounds";
const DONE: &str = "done";
const PNG: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";
const MIN_ROUNDS: u64 = 2;
const MORE_ROUNDS: u64 = 2;
const SEEN_TURNS: u64 = 1;
const CRASH_AFTER: Duration = Duration::from_secs(5);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);

struct Shared {
    rounds: u64,
    image: String,
    bodies: Atom<Vec<String>>,
    runs: AtomicU64,
}

struct Wire {
    shared: Arc<Shared>,
    epoch: u64,
    hold: Option<u64>,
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

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let text = String::from_utf8_lossy(request.body.as_bytes()).into_owned();
            let body: Value = serde_json::from_str(&text).expect("Claude sends a JSON request");
            self.shared
                .bodies
                .update(|bodies| bodies.push(text.clone()));
            let answered = results(&body);
            if self.hold == Some(answered) {
                return std::future::pending().await;
            }
            let message = format!("msg_{}_{answered}", self.epoch);
            let sse = if answered < self.shared.rounds {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "tool_use", "id": format!("toolu_standing_{answered}"), "name": TOOL, "input": {}}),
                    Some(json!({"type": "input_json_delta", "partial_json": "{}"})),
                    "tool_use",
                )
            } else {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": DONE})),
                    "end_turn",
                )
            };
            Ok(HttpResponse::new(
                nanocode_http::types::StatusCode::OK,
                super::stream::event_stream(),
                Box::pin(nanocode_sync::stream::once(async { Ok(sse.into_bytes()) })),
            ))
        })
    }
}

struct External;

impl Tools for External {
    fn effect(&self, _tool: &str) -> EffectClass {
        EffectClass::External
    }
}

fn config(gates: Arc<MemoryGates>) -> GateConfig {
    GateConfig {
        store: gates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(SEEN_TURNS),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned()])),
        tools: Arc::new(External),
        workspace: None,
    }
}

fn catalog(shared: Arc<Shared>) -> ClaudeTools {
    let definition = ToolDefinition {
        name: TOOL.into(),
        description: "a side-effecting tool that returns an image".into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    ClaudeTools::new().tool_with_context(definition, move |_, _| {
        let shared = Arc::clone(&shared);
        async move {
            let run = shared.runs.fetch_add(1, Ordering::AcqRel);
            Ok(ClaudeToolReply::success(ToolResultContent::Blocks(vec![
                json!({"type": "text", "text": format!("ran {run}")}),
                json!({"type": "image", "source": {"type": "url", "url": shared.image}}),
            ])))
        }
    })
}

async fn refolded(gates: &MemoryGates) -> Result<Option<Vec<u8>>, String> {
    let facts = GateFacts::new(config(Arc::new(gates.copied())));
    let log = facts.log(SESSION);
    let folded = fold_facts::<ClaudeFold>(&*log)
        .await
        .map_err(|error| format!("refold the gate log: {error}"))?;
    if folded.seq() == 0 {
        return Ok(None);
    }
    folded
        .state()
        .request()
        .map(Some)
        .map_err(|error| format!("render the refolded gate log: {error}"))
}

async fn templates(gates: &MemoryGates) -> Result<usize, String> {
    let session = Session::new(SESSION);
    let mut resume = Resume::new(session.key());
    let head = gates
        .live(&session, &mut resume)
        .await
        .map_err(|error| format!("read the gate log: {error}"))?;
    let live = resume
        .finish(head)
        .map_err(|error| format!("index the gate log: {error}"))?;
    Ok(live
        .entries()
        .iter()
        .filter(|entry| matches!(entry.entry, Entry::Template(_)))
        .count())
}

async fn turn(
    gates: Arc<MemoryGates>,
    blobs: MemoryBlobStore,
    wire: Wire,
) -> Result<String, String> {
    let shared = Arc::clone(&wire.shared);
    let facts = Arc::new(GateFacts::new(config(gates)));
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
    let (agent, _): (Agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .escalate(Escalation {
            model: ESCALATED.to_owned(),
            trigger: EscalationTrigger::ContextTokens(NonZeroU64::MIN),
        })
        .images(ImageHistory::default().with_blob_store(Arc::new(blobs)))
        .tools_factory(move |_| Ok(catalog(Arc::clone(&shared))))
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    agent
        .prompt(PromptRequest::new(PROMPT).request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map(|result| result.final_message().to_owned())
        .map_err(|error| error.to_string())
}

fn settle<T>(
    seed: u64,
    clock: &Arc<Clock>,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let out = RefCell::new(None);
    let task: Task<'_> = Box::pin(async {
        out.replace(Some(work.await));
    });
    executor.run(vec![task], None);
    out.into_inner()
}

fn epoch(
    seed: u64,
    clock: &Arc<Clock>,
    (gates, blobs): (&Arc<MemoryGates>, &MemoryBlobStore),
    wire: Wire,
    limit: Duration,
) -> (Ended, Option<Result<String, String>>) {
    let result = RefCell::new(None);
    let mut executor = Executor::new(Arc::clone(clock), Rng::derive(seed, SCOPE));
    let gates = Arc::clone(gates);
    let blobs = blobs.clone();
    let task: Task<'_> = Box::pin(async {
        result.replace(Some(turn(gates, blobs, wire).await));
    });
    let ended = executor.run(
        vec![task],
        Some(clock.now_ns() + u64::try_from(limit.as_nanos()).expect("the deadline fits in u64")),
    );
    while !crate::host::spawned().is_empty() {}
    (ended, result.into_inner())
}

fn first_difference(left: &[u8], right: &[u8]) -> usize {
    left.iter()
        .zip(right)
        .take_while(|(left, right)| left == right)
        .count()
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let rounds = MIN_ROUNDS + rng.below(MORE_ROUNDS);
    let crash = MIN_ROUNDS + rng.below(rounds + 1 - MIN_ROUNDS);
    crate::host::entered(seed, &clock, || {
        let gates = Arc::new(MemoryGates::new());
        let blobs = MemoryBlobStore::new();
        let image = settle(seed, &clock, BlobUrl::store_data_url(&blobs, PNG))
            .ok_or("storing the host image never finished")?
            .map_err(|error| format!("store the host image: {error}"))?
            .ok_or("the host image is not a data URL")?
            .to_string();
        let stored = blobs.len();
        let shared = Arc::new(Shared {
            rounds,
            image,
            bodies: Atom::default(),
            runs: AtomicU64::new(0),
        });
        let held = Wire {
            shared: Arc::clone(&shared),
            epoch: 0,
            hold: Some(crash),
        };
        let first = epoch(seed, &clock, (&gates, &blobs), held, CRASH_AFTER);
        if first != (Ended::Crashed, None) {
            return Err(format!(
                "the escalating Claude turn never crashed at model call {crash}: {first:?}"
            ));
        }
        let sent = shared.bodies.read(Vec::len);
        let expected =
            settle(seed, &clock, refolded(&gates)).ok_or("the refold never finished")??;
        let written = settle(seed, &clock, templates(&gates))
            .ok_or("the template count never finished")??;
        let resumed = Wire {
            shared: Arc::clone(&shared),
            epoch: 1,
            hold: None,
        };
        match epoch(seed, &clock, (&gates, &blobs), resumed, RESPONSE_TIMEOUT) {
            (Ended::Finished, Some(Ok(text))) if text == DONE => {}
            outcome => {
                let sent = shared.bodies.read(|bodies| {
                    bodies
                        .iter()
                        .map(|body| {
                            let body: Value = serde_json::from_str(body).unwrap_or_default();
                            format!("{}:{}", body["model"], results(&body))
                        })
                        .collect::<Vec<_>>()
                });
                return Err(format!(
                    "the resumed escalating Claude turn (rounds {rounds}, crash at call {crash}): {outcome:?} after requests {sent:?}"
                ));
            }
        }
        let bodies = shared.bodies.read(Clone::clone);
        let resent = bodies
            .get(sent)
            .ok_or("the resumed turn sent no model request")?;
        let expected = expected.ok_or("the crashed turn left an empty gate log")?;
        if expected.as_slice() != resent.as_bytes() {
            let at = first_difference(&expected, resent.as_bytes());
            return Err(format!(
                "claude_standing_resume_render: the first request after a crash at call {crash} differs from the refolded gate log at byte {at}: refolded {:?} sent {:?}",
                String::from_utf8_lossy(
                    &expected[at.saturating_sub(120)..(at + 120).min(expected.len())]
                ),
                &resent[at.saturating_sub(120)..(at + 120).min(resent.len())]
            ));
        }
        let rewritten = settle(seed, &clock, templates(&gates))
            .ok_or("the template count never finished")??;
        if rewritten != written {
            return Err(format!(
                "claude_standing_no_new_template: the resumed turn wrote {} template entries after a crash at call {crash}",
                rewritten - written
            ));
        }
        if blobs.len() != stored {
            return Err(format!(
                "claude_standing_images_inline: a facts-only session stored {} image blobs outside its gate log",
                blobs.len() - stored
            ));
        }
        let held = String::from_utf8_lossy(&expected);
        if held.contains(&shared.image) || !held.contains("\"type\":\"base64\"") {
            return Err(format!(
                "claude_standing_images_inline: the gate log names the host image {} instead of holding its bytes",
                shared.image
            ));
        }
        Ok(bodies
            .iter()
            .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
    })
}
