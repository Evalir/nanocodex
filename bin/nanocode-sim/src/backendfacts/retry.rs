use std::{
    cell::RefCell,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode::{
    Agent, Claude, ClaudeClient, DurableAgentExt, PromptRequest,
    claude::{
        ClaudeToolReply, ClaudeTools, ToolDefinition, ToolResultContent,
        durability::ClaudeExtract,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, ThinkingRetention};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools, Window};
use nanocode_sync::Atom;
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

const SCOPE: &str = "backend-facts-retry";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005a7e04";
const OPERATION: &str = "retried-turn";
const MODEL: &str = "claude-haiku-5-5";
const TOOL: &str = "exec";
const PROMPT: &str = "run the retried tool rounds";
const DONE: &str = "done";
const MAX_ROUNDS: u64 = 3;
const SEEN_TURNS: u64 = 1;
const OVERLOADED: u16 = 529;
const OVERLOADED_BODY: &str =
    r#"{"type":"error","error":{"type":"overloaded_error","message":"Overloaded"}}"#;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(3_600);

struct Shared {
    rounds: u64,
    overloaded_at: u64,
    overloading: AtomicBool,
    overloaded: AtomicU64,
    bodies: Atom<Vec<String>>,
    runs: AtomicU64,
}

struct Wire {
    shared: Arc<Shared>,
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

fn json_headers() -> nanocode_http::types::HeaderMap {
    let mut headers = nanocode_http::types::HeaderMap::new();
    headers.insert(
        nanocode_http::types::header::CONTENT_TYPE,
        nanocode_http::types::HeaderValue::from_static("application/json"),
    );
    headers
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
            if self.shared.overloading.load(Ordering::Acquire)
                && answered == self.shared.overloaded_at
            {
                self.shared.overloaded.fetch_add(1, Ordering::AcqRel);
                return Ok(HttpResponse::new(
                    nanocode_http::types::StatusCode::from_u16(OVERLOADED)
                        .expect("an overloaded status is valid"),
                    json_headers(),
                    Box::pin(nanocode_sync::stream::once(async {
                        Ok(OVERLOADED_BODY.as_bytes().to_vec())
                    })),
                ));
            }
            let message = format!("msg_retry_{answered}");
            let sse = if answered < self.shared.rounds {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "tool_use", "id": format!("toolu_retry_{answered}"), "name": TOOL, "input": {}}),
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
        description: "a side-effecting tool".into(),
        input_schema: json!({"type": "object"}).into(),
        strict: None,
        defer_loading: false,
        cache_control: None,
    };
    ClaudeTools::new().tool_with_context(definition, move |_, _| {
        let shared = Arc::clone(&shared);
        async move {
            let run = shared.runs.fetch_add(1, Ordering::AcqRel);
            Ok(ClaudeToolReply::success(ToolResultContent::Text(format!(
                "ran {run}"
            ))))
        }
    })
}

async fn retried(shared: Arc<Shared>) -> Result<(String, usize), String> {
    let gates = Arc::new(MemoryGates::new());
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
    .with_transport(Wire {
        shared: Arc::clone(&shared),
    });
    let tools = Arc::clone(&shared);
    let (agent, _): (Agent, _) = Claude::builder(client, MODEL)
        .session_id(SESSION)
        .tools_factory(move |_| Ok(catalog(Arc::clone(&tools))))
        .durability(state)
        .await
        .map_err(|error| error.to_string())?
        .build()
        .map_err(|error| error.to_string())?;
    let first = agent
        .prompt(PromptRequest::new(PROMPT).request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await;
    if let Ok(result) = first {
        return Err(format!(
            "the overloaded model call never failed the attempt: {:?}",
            result.final_message()
        ));
    }
    shared.overloading.store(false, Ordering::Release);
    let resent = shared.bodies.read(Vec::len);
    agent
        .prompt(PromptRequest::new(PROMPT).request_id(OPERATION))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map(|result| (result.final_message().to_owned(), resent))
        .map_err(|error| error.to_string())
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let rounds = 1 + rng.below(MAX_ROUNDS);
    let overloaded_at = rng.below(rounds + 1);
    let shared = Arc::new(Shared {
        rounds,
        overloaded_at,
        overloading: AtomicBool::new(true),
        overloaded: AtomicU64::new(0),
        bodies: Atom::default(),
        runs: AtomicU64::new(0),
    });
    crate::host::entered(seed, &clock, || {
        let result = RefCell::new(None);
        let mut executor = Executor::new(Arc::clone(&clock), Rng::derive(seed, SCOPE));
        let task: Task<'_> = Box::pin(async {
            result.replace(Some(retried(Arc::clone(&shared)).await));
        });
        let ended = executor.run(
            vec![task],
            Some(
                clock.now_ns()
                    + u64::try_from(DEADLINE.as_nanos()).expect("the deadline fits in u64"),
            ),
        );
        while !crate::host::spawned().is_empty() {}
        let resent = match (ended, result.into_inner()) {
            (Ended::Finished, Some(Ok((text, resent)))) if text == DONE => resent,
            outcome => {
                return Err(format!(
                    "the retried Claude turn (rounds {rounds}, overloaded at call {overloaded_at}): {outcome:?}"
                ));
            }
        };
        let bodies = shared.bodies.read(Clone::clone);
        let overloaded = resent
            .checked_sub(1)
            .and_then(|last| bodies.get(last))
            .ok_or("the overloaded attempt sent no model request")?;
        let retried = bodies
            .get(resent)
            .ok_or("the retried attempt sent no model request")?;
        if overloaded != retried {
            return Err(format!(
                "claude_facts_retry_resumes: the retried request after an overloaded call {overloaded_at} is not the request the attempt sent ({} B then {} B)",
                overloaded.len(),
                retried.len()
            ));
        }
        let last = bodies.last().ok_or("no model request")?;
        let prompts = last.matches(PROMPT).count();
        if prompts != 1 {
            return Err(format!(
                "claude_facts_retry_prompt_once: the last request holds the prompt {prompts} times"
            ));
        }
        let runs = shared.runs.load(Ordering::Acquire);
        if runs != rounds {
            return Err(format!(
                "claude_facts_retry_effect_once: {runs} tool runs for {rounds} tool calls"
            ));
        }
        Ok(bodies
            .iter()
            .fold(FNV_OFFSET, |digest, body| fnv(digest, body.as_bytes())))
    })
}
