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
        ClaudeToolReply, ClaudeTools, ToolDefinition, ToolResultContent,
        durability::ClaudeExtract,
        transport::{HttpError, HttpFuture, HttpRequest, HttpResponse, HttpTransport},
    },
    durability::DurableSession,
};
use nanocode_gatelog::{AtRisk, Codec, MemoryGates, ThinkingRetention};
use nanocode_gates::{GateConfig, GateFacts, GateStateStore, Policy, Tools, Window};
use nanocode_tool_host::effects::EffectClass;
use serde_json::{Value, json};

use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::{FNV_OFFSET, Rng, fnv},
};

const SCOPE: &str = "backend-facts-resend";
const SESSION: &str = "0190f5a2-7c1e-7000-8000-0000005e5e0d";
const MODEL: &str = "claude-haiku-5-5";
const TOOL: &str = "exec";
const MAX_WINDOW: u64 = 4;
const MAX_EXTRA_TURNS: u64 = 3;
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(60);
const DEADLINE: Duration = Duration::from_secs(3_600);

struct Shared {
    requests: AtomicU64,
    runs: AtomicU64,
}

struct Wire {
    shared: Arc<Shared>,
}

fn answered(body: &Value) -> bool {
    body["messages"]
        .as_array()
        .and_then(|messages| messages.last())
        .and_then(|message| message["content"].as_array())
        .is_some_and(|content| content.iter().any(|block| block["type"] == "tool_result"))
}

impl HttpTransport for Wire {
    fn post(&self, request: HttpRequest) -> HttpFuture<'_, Result<HttpResponse, HttpError>> {
        Box::pin(async move {
            let body: Value = serde_json::from_slice(request.body.as_bytes())
                .expect("Claude sends a JSON request");
            let at = self.shared.requests.fetch_add(1, Ordering::AcqRel);
            let message = format!("resend_{at}");
            let sse = if answered(&body) {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "text", "text": ""}),
                    Some(json!({"type": "text_delta", "text": format!("done {at}")})),
                    "end_turn",
                )
            } else {
                crate::server::events(
                    MODEL,
                    &message,
                    &json!({"type": "tool_use", "id": format!("toolu_resend_{at}"), "name": TOOL, "input": {}}),
                    Some(json!({"type": "input_json_delta", "partial_json": "{}"})),
                    "tool_use",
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

fn request(turn: u64) -> PromptRequest {
    PromptRequest::new(format!("turn {turn}: run the tool once"))
        .request_id(format!("resend-{turn}"))
}

async fn resent(
    shared: Arc<Shared>,
    window: u64,
    turns: u64,
    again: u64,
) -> Result<(Vec<String>, String), String> {
    let gates = Arc::new(MemoryGates::new());
    let config = GateConfig {
        store: gates,
        policy: Policy {
            codec: Codec::Plain,
            at_risk: AtRisk { max: None },
            seen: Window::Turns(window),
            thinking: ThinkingRetention::Session,
        },
        extract: Arc::new(ClaudeExtract::new(vec![TOOL.to_owned()])),
        tools: Arc::new(External),
        workspace: None,
    };
    let state = DurableSession::open(
        GateStateStore::new(Arc::new(GateFacts::new(config))),
        SESSION,
    )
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
    let mut finals = Vec::new();
    for turn in 0..turns {
        let result = agent
            .prompt(request(turn))
            .await
            .map_err(|error| error.to_string())?
            .result()
            .await
            .map_err(|error| format!("turn {turn}: {error}"))?;
        finals.push(result.final_message().to_owned());
    }
    let result = agent
        .prompt(request(again))
        .await
        .map_err(|error| error.to_string())?
        .result()
        .await
        .map_err(|error| format!("resent turn {again}: {error}"))?;
    Ok((finals, result.final_message().to_owned()))
}

pub(super) fn run(seed: u64) -> Result<u64, String> {
    let clock = Clock::new();
    let mut rng = Rng::derive(seed, SCOPE);
    let window = 1 + rng.below(MAX_WINDOW);
    let turns = window + rng.below(MAX_EXTRA_TURNS + 1);
    let again = turns - window + rng.below(window);
    let shared = Arc::new(Shared {
        requests: AtomicU64::new(0),
        runs: AtomicU64::new(0),
    });
    crate::host::entered(seed, &clock, || {
        let result = RefCell::new(None);
        let mut executor = Executor::new(Arc::clone(&clock), Rng::derive(seed, SCOPE));
        let task: Task<'_> = Box::pin(async {
            result.replace(Some(
                resent(Arc::clone(&shared), window, turns, again).await,
            ));
        });
        let ended = executor.run(
            vec![task],
            Some(
                clock.now_ns()
                    + u64::try_from(DEADLINE.as_nanos()).expect("the deadline fits in u64"),
            ),
        );
        while !crate::host::spawned().is_empty() {}
        let (finals, answer) = match (ended, result.into_inner()) {
            (Ended::Finished, Some(Ok(outcome))) => outcome,
            outcome => {
                return Err(format!(
                    "the resent Claude turn (window {window}, turns {turns}, resent {again}): {outcome:?}"
                ));
            }
        };
        let runs = shared.runs.load(Ordering::Acquire);
        if runs != turns {
            return Err(format!(
                "claude_facts_resend_in_window_once: turn {again} resent inside a {window}-turn resend window after {turns} turns ran the tool again ({runs} runs)"
            ));
        }
        let original = usize::try_from(again)
            .ok()
            .and_then(|at| finals.get(at))
            .ok_or("the resent turn never ran")?;
        if *original != answer {
            return Err(format!(
                "claude_facts_resend_in_window_answer: turn {again} answered {original:?}, then {answer:?} when resent"
            ));
        }
        Ok(finals
            .iter()
            .fold(FNV_OFFSET, |digest, text| fnv(digest, text.as_bytes())))
    })
}
