use std::sync::Arc;

pub use nanocode_code_mode::remote::{Carried, RemoteBarrier};
use nanocode_tools::{EffectKey, ToolContext, ToolInput, ToolOutput};
pub use nanocode_turnlog::EffectClass;

use crate::embedded::HostFuture;

pub struct EffectCall<'a> {
    pub call_id: &'a str,
    pub effect: EffectClass,
    pub input: &'a ToolInput,
    pub session_id: &'a str,
    pub tool: &'a str,
    pub turn_id: Option<&'a str>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecordClass {
    Reproducible,
    #[default]
    Recorded,
}

pub enum Recovered {
    Output(ToolOutput),
    NotDispatched,
    Unknown,
}

pub trait EffectGate: Send + Sync + 'static {
    fn effect(&self, tool: &str) -> EffectClass;

    fn record(&self, _tool: &str) -> RecordClass {
        RecordClass::Recorded
    }

    fn before<'a>(&'a self, call: EffectCall<'a>) -> HostFuture<'a, Result<(), String>>;

    fn key(&self, _call_id: &str) -> Option<EffectKey> {
        None
    }

    fn recover<'a>(
        &'a self,
        _tool: &'a str,
        _key: &'a EffectKey,
    ) -> HostFuture<'a, Result<Recovered, String>> {
        Box::pin(async { Ok(Recovered::Unknown) })
    }

    fn after<'a>(&'a self, call_id: &'a str, output: &'a ToolOutput) -> HostFuture<'a, ()>;

    fn settle(&self) -> HostFuture<'_, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn abandon<'a>(
        &'a self,
        _call_id: &'a str,
    ) -> HostFuture<'a, Result<Option<ToolOutput>, String>> {
        Box::pin(async { Ok(None) })
    }
}

pub(crate) async fn gated<'c, E, F>(
    gate: Option<&Arc<dyn EffectGate>>,
    tool: &str,
    input: ToolInput,
    context: ToolContext<'c>,
    run: impl FnOnce(ToolInput, ToolContext<'c>) -> F,
) -> Result<ToolOutput, E>
where
    F: Future<Output = Result<ToolOutput, E>>,
{
    let Some(gate) = gate else {
        return run(input, context).await;
    };
    if !gate.effect(tool).needs_row() {
        if let Err(error) = gate.settle().await {
            return Ok(ToolOutput::error(format!(
                "tool `{tool}` was not run because the turn log could not be saved: {error}"
            )));
        }
        return run(input, context).await;
    }
    let recorded = gate
        .before(EffectCall {
            call_id: context.call_id(),
            effect: EffectClass::External,
            input: &input,
            session_id: context.session_id(),
            tool,
            turn_id: context.turn_id(),
        })
        .await;
    if let Err(error) = recorded {
        return Ok(ToolOutput::error(format!(
            "tool `{tool}` was not run because its call could not be recorded durably: {error}"
        )));
    }
    let context = context.with_effect_key(gate.key(context.call_id()));
    let output = run(input, context).await?;
    gate.after(context.call_id(), &output).await;
    Ok(output)
}
