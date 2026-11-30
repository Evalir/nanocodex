pub const COMMANDS: [(&str, &str, &str); 39] = [
    (
        "/model",
        "[model]",
        "choose the model, thinking and speed for a new thread; tempo/<model> runs on the Tempo gateway; /default saves them for every new session",
    ),
    (
        "/harness",
        "[codex|claude]",
        "run the thread on the Codex or Claude harness",
    ),
    (
        "/thinking",
        "[none|low|medium|high|xhigh|max|ultra]",
        "set the thinking level, or open the thinking dial",
    ),
    (
        "/effort",
        "[none|low|medium|high|xhigh|max|ultra]",
        "set the thinking level, or open the thinking dial",
    ),
    (
        "/fast",
        "[standard|fast|ultrafast]",
        "set the service tier, or cycle it",
    ),
    (
        "/btw",
        "[question]",
        "open the side pane: a forked side thread that never interrupts the turn; /btw agent|stop #id for its subagents",
    ),
    ("/resume", "", "resume a saved session"),
    (
        "/sessions",
        "",
        "list this workspace's saved sessions to resume one",
    ),
    (
        "/login",
        "codex|claude|google|antigravity|google-ai-plan|vertex|tempo|opencode",
        "sign in with ChatGPT, Claude, Google (Antigravity subscription), Vertex AI, Tempo ID or OpenCode; explicit Google API key, gateway and Vertex configuration is preserved",
    ),
    (
        "/fund",
        "[usd]",
        "buy MACH by card on Tempo ID for the Tempo account that pays for tools and tempo/ models",
    ),
    (
        "/account",
        "",
        "open Tempo ID and show the Tempo account nanocode pays from",
    ),
    (
        "/pass",
        "[email|code]",
        "answer an MPP service that asks for an email pass; alone declines",
    ),
    ("/new", "", "start a new session"),
    (
        "/rename",
        "[title]",
        "name this session; alone names it from its latest messages",
    ),
    (
        "/agents",
        "[all]",
        "toggle the tree of active subagents; all lists finished ones too",
    ),
    ("/compact", "", "compact the conversation context"),
    (
        "/context",
        "",
        "token usage for the last turn and the session",
    ),
    ("/copy", "", "copy the last reply to the clipboard"),
    ("/theme", "[auto|dark|light]", "choose the theme"),
    ("/skills", "", "insert a skill from this workspace"),
    ("/image", "", "attach an image from the clipboard"),
    ("/detach", "", "remove pending image attachments"),
    (
        "/default",
        "[harness] [model] [thinking] [tier] | reset",
        "show or save the harness, model, thinking and tier new sessions start with, as nc default does",
    ),
    ("/session", "", "show session, model and tool details"),
    (
        "/id",
        "",
        "show the session id and copy it to the clipboard",
    ),
    (
        "/runner",
        "[list|connect <url>|listen <address>|select [name]|disconnect <name>|stop-listening]",
        "list, connect, listen, select or disconnect hands",
    ),
    ("/expand", "", "expand or collapse tools and reasoning"),
    (
        "/quiet",
        "",
        "toggle one line per reasoning step and tool call for this session; failures keep their output",
    ),
    (
        "/mouse",
        "",
        "toggle mouse capture for native text selection",
    ),
    ("/help", "", "show key bindings"),
    ("/clear", "", "start a new session"),
    (
        "/collapse",
        "",
        "send the side pane's conversation to its thread and close it",
    ),
    ("/split", "", "open the side thread in a new terminal pane"),
    (
        "/close",
        "",
        "close the side pane without touching the thread",
    ),
    (
        "/zoom",
        "",
        "toggle the focused pane between split and full width",
    ),
    (
        "/agent",
        "[#id|role]",
        "focus a subagent and message it; alone returns to the main thread",
    ),
    (
        "/stop",
        "[#id|role]",
        "close a subagent and its children for good; alone closes the focused one; esc esc only interrupts",
    ),
    (
        "/reload",
        "",
        "restart all nc windows with the newest binary, continuing active turns and queued prompts",
    ),
    ("/quit", "", "exit nanocode"),
];

use std::borrow::Cow;

use nanocode_arguments::{Alias, Argument, Command, Group, Matches, Parser};

use crate::app::App;

static RUNNER: Command = Command::new("/runner")
    .about("Manage runner connections and listeners")
    .without_help_subcommand()
    .subcommands(&[
        Command::new("list").aliases(&[Alias::hidden("status")]),
        Command::new("connect").groups(&[Group::named(
            "Connect",
            &[
                Argument::positional("url", "URL", Parser::Text).required(),
                Argument::value("token", "TOKEN", Parser::Text).long("token"),
                Argument::value("name", "NAME", Parser::Text).long("name"),
                Argument::flag("replace").long("replace"),
            ],
        )]),
        Command::new("listen").groups(&[Group::named(
            "Listen",
            &[
                Argument::positional("address", "ADDRESS", Parser::SocketAddress).required(),
                Argument::value("token", "TOKEN", Parser::Text).long("token"),
            ],
        )]),
        Command::new("select")
            .about(
                "Run this session's exec cells on hand NAME, or on this machine without a name; scripts reach other hands with a hand argument on each tool call",
            )
            .groups(&[Group::named(
                "Select",
                &[Argument::positional("name", "NAME", Parser::Text)],
            )]),
        Command::new("disconnect").groups(&[Group::named(
            "Disconnect",
            &[Argument::positional("name", "NAME", Parser::Text).required()],
        )]),
        Command::new("stop-listening"),
    ]);

pub struct RunnerCommand {
    pub action: Option<RunnerAction>,
}

pub enum RunnerAction {
    List,
    Connect {
        url: String,
        token: Option<String>,
        name: Option<String>,
        replace: bool,
    },
    Listen {
        address: std::net::SocketAddr,
        token: Option<String>,
    },
    Select {
        name: Option<String>,
    },
    Disconnect {
        name: String,
    },
    StopListening,
}

impl RunnerCommand {
    pub fn try_parse_from<I, T>(arguments: I) -> Result<Self, nanocode_arguments::Error>
    where
        I: IntoIterator<Item = T>,
        T: Into<std::ffi::OsString>,
    {
        let matches = RUNNER.parse_from(arguments)?;
        Ok(Self {
            action: matches
                .subcommand()
                .map(|(name, matches)| RunnerAction::from_matches(name, matches)),
        })
    }
}

impl RunnerAction {
    fn from_matches(name: &str, matches: &Matches) -> Self {
        match name {
            "list" => Self::List,
            "connect" => Self::Connect {
                url: matches.text("url").expect("url is required"),
                token: matches.text("token"),
                name: matches.text("name"),
                replace: matches.flag("replace"),
            },
            "listen" => Self::Listen {
                address: matches.address("address").expect("address is required"),
                token: matches.text("token"),
            },
            "select" => Self::Select {
                name: matches.text("name"),
            },
            "disconnect" => Self::Disconnect {
                name: matches.text("name").expect("name is required"),
            },
            "stop-listening" => Self::StopListening,
            other => unreachable!("{other} is not a /runner subcommand"),
        }
    }
}

pub struct Candidate {
    pub label: Cow<'static, str>,
    pub detail: Cow<'static, str>,
    pub completion: String,
}

pub struct Choice {
    text: String,
    label: Cow<'static, str>,
}

pub enum Popup {
    Choices {
        candidates: Vec<Candidate>,
        selected: Option<usize>,
    },
    Usage {
        command: &'static str,
        usage: &'static str,
        about: &'static str,
    },
}

fn listed(
    extra: Option<(&'static str, &'static str)>,
) -> impl Iterator<Item = (&'static str, &'static str, &'static str)> {
    COMMANDS
        .iter()
        .copied()
        .chain(extra.map(|(command, about)| (command, "", about)))
}

fn matching<'a>(
    prefix: &'a str,
    extra: Option<(&'static str, &'static str)>,
) -> impl Iterator<Item = (&'static str, &'static str)> + 'a {
    let exact = listed(extra).filter(move |(command, _, _)| *command == prefix);
    let longer = listed(extra)
        .filter(move |(command, _, _)| *command != prefix && command.starts_with(prefix));
    exact
        .chain(longer)
        .map(|(command, _, about)| (command, about))
}

impl App {
    pub(crate) fn command_popup(&self) -> Option<Popup> {
        let text = self.composer.text();
        if self.overlay.is_some() || !text.starts_with('/') || text.contains('\n') {
            return None;
        }
        let extra = self.host.config.clients.panel_command();
        let Some((name, _)) = text.split_once(' ') else {
            let candidates = matching(text, extra)
                .map(|(command, about)| Candidate {
                    label: command.into(),
                    detail: about.into(),
                    completion: format!("{command} "),
                })
                .collect::<Vec<_>>();
            return (!candidates.is_empty()).then(|| Popup::Choices {
                selected: Some(self.chosen(&candidates).unwrap_or(0)),
                candidates,
            });
        };
        match self.agent_argument_candidates(text) {
            Some(candidates) => Some(Popup::Choices {
                selected: self.chosen(&candidates),
                candidates,
            }),
            None => listed(extra)
                .find(|(command, usage, _)| *command == name && !usage.is_empty())
                .map(|(command, usage, about)| Popup::Usage {
                    command,
                    usage,
                    about,
                }),
        }
    }

    pub(crate) fn choose_command(&mut self, candidate: &Candidate) {
        self.command_choice = Some(Choice {
            text: self.composer.text().to_owned(),
            label: candidate.label.clone(),
        });
    }

    fn chosen(&self, candidates: &[Candidate]) -> Option<usize> {
        let choice = self
            .command_choice
            .as_ref()
            .filter(|choice| choice.text == self.composer.text())?;
        candidates
            .iter()
            .position(|candidate| candidate.label == choice.label)
    }
}
