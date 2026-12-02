use std::{collections::BTreeSet, ops::Range, sync::Arc};

use nanocode::{
    backend::Prompt,
    session_host::{Submission, Submitted, TurnState},
    turnlog::{OneLog, OneLogStore, Policy},
};
use nanocode_durability_core::{
    EncodedPayload, OwnerId, OwnerToken, StateStore, StoreError, StoreRecord, StoredState,
};
use nanocode_turnlog::{LogHost, MemoryLog, Record, Row, SCAN_END, rows};
use serde_json::{Map, Value, json};

use crate::rng::Rng;
use crate::threadscope::{World, driven, flag, raw};

const SCOPE: &str = "tail";
const STATE: &str = "agent";
const BODY_BYTES: Range<u64> = 256..2_049;
const MESSAGE_BYTES: Range<u64> = 128..1_025;
const BOUND_TURNS: Range<u64> = 2..9;
const TURNS_PER_BOUND: Range<u64> = 4..7;
const REOPEN_EVERY: Range<u64> = 1..9;
const PAGE_MESSAGES: Range<u64> = 4..33;
const RETAIN_FINISHED: usize = 16;
const RETIRED_MAX: usize = 1_000_000;
const SNAPSHOT_RATIO: usize = 2;
const SNAPSHOTS_SLACK: u64 = 16;
const RUNS_TURNS: Range<u64> = 32..49;
const RUNS_REPLACES: Range<u64> = 2..7;
const RUNS_READ_RECENT: usize = 32;
const RUNS_READ_STRIDE: usize = 61;
const RUNS_TAIL_ROWS: usize = 1_024;
const RUNS_ROWS: Range<u64> = 2..9;
const RUNS_ROWS_PPM: u64 = 500_000;
const ROWS_BOUND: Range<u64> = 2..9;
const BEYOND_RETAINED: Range<u64> = 1..17;
const FLIP_BEFORE: Range<u64> = 16..33;
const FLIP_AFTER: Range<u64> = 2..17;
const FLIP_REPLACES: Range<u64> = 4..9;
const FLIP_ROWS: Range<u64> = 3..9;
const FLIP_REOPEN_PPM: u64 = 500_000;
const FLIP_INTERIOR_PAGES: usize = 1;

#[derive(Clone, Copy)]
struct Shape {
    body: usize,
    message: usize,
    page: usize,
    scrambled: bool,
}

struct Opened {
    log: Arc<OneLog>,
    store: OneLogStore,
    owner: OwnerToken,
}

type Resumed = (StoredState, Vec<(String, Option<String>)>, (usize, usize));

fn prose(at: usize, what: &str, bytes: usize) -> String {
    let mut text = String::with_capacity(bytes);
    let mut line = 0;
    while text.len() < bytes {
        text.push_str(&format!(
            "{what} {at}, line {line}: the model answers as it always does. "
        ));
        line += 1;
    }
    text
}

fn hash(kind: u64, at: usize) -> String {
    format!("b3:{:064x}", (kind << 48) + at as u64)
}

fn keyed(shape: Shape, kind: u64, at: usize) -> String {
    if !shape.scrambled {
        return hash(kind, at);
    }
    let ordered = (kind << 48) + at as u64;
    let mut mixed = ordered.wrapping_add(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^= mixed >> 31;
    format!("b3:{mixed:016x}{ordered:048x}")
}

fn inline(value: &Value) -> nanocode_durability_core::Text {
    format!("={value}").into()
}

fn records(shape: Shape, at: usize) -> Vec<StoreRecord> {
    let page = at / shape.page;
    let page_keys: Vec<String> = (page * shape.page..=at)
        .map(|key| keyed(shape, 1, key))
        .collect();
    let pages: Vec<String> = (0..page)
        .map(|sealed| keyed(shape, 2, sealed * shape.page + shape.page - 1))
        .chain(std::iter::once(keyed(shape, 2, at)))
        .collect();
    vec![
        StoreRecord {
            key: keyed(shape, 1, at),
            value: inline(
                &json!({"role": "assistant", "text": prose(at, "message", shape.message)}),
            ),
        },
        StoreRecord {
            key: keyed(shape, 2, at),
            value: inline(&json!({"messages": page_keys})),
        },
        StoreRecord {
            key: keyed(shape, 3, at),
            value: inline(&json!({"pages": pages})),
        },
    ]
}

fn policy(bound: Option<(usize, Option<usize>)>) -> Policy {
    Policy {
        restarts: u64::MAX,
        retain_finished: Some(RETAIN_FINISHED),
        retired_max: Some(RETIRED_MAX),
        snapshot_ratio: SNAPSHOT_RATIO,
        max_tail_bytes: bound.map(|(bytes, _)| bytes),
        max_tail_rows: bound.and_then(|(_, rows)| rows),
        ..Policy::default()
    }
}

async fn open(host: &Arc<MemoryLog>, policy: Policy) -> Result<Opened, StoreError> {
    let log = nanocode::turnlog::thread_scope_sim::open(
        Arc::clone(host) as Arc<dyn LogHost>,
        SCOPE,
        policy,
    )
    .await?;
    let mut store = log.store();
    let owner = store.acquire(STATE, OwnerId::new()).await?.owner;
    Ok(Opened { log, store, owner })
}

async fn acquired(log: Arc<OneLog>) -> Result<Opened, StoreError> {
    let mut store = log.store();
    let owner = store.acquire(STATE, OwnerId::new()).await?.owner;
    Ok(Opened { log, store, owner })
}

async fn unread(host: &Arc<MemoryLog>, policy: Policy, at: usize) -> Result<Opened, String> {
    let log = nanocode::turnlog::thread_scope_sim::open(
        Arc::clone(host) as Arc<dyn LogHost>,
        SCOPE,
        policy,
    )
    .await
    .map_err(|error| format!("the log opens: {error}"))?;
    for turn in 0..FLIP_ROWS.end {
        let request = format!("unread-{at}-{turn}");
        let submission = Submission {
            request_id: request.clone(),
            prompt: Prompt::new(prose(at, "unread", BODY_BYTES.start as usize)),
            hand: None,
            metadata: raw(&json!({ "unread": at, "turn": turn })),
        };
        match log.submit(&submission).await {
            Ok(Submitted::Accepted { .. }) => {}
            answer => return Err(format!("an unread turn submits as {answer:?}")),
        }
        match log.start(&request).await {
            Ok(Some(_)) => {}
            answer => return Err(format!("an unread turn starts as {answer:?}")),
        }
        match log
            .finish(&request, TurnState::Completed, &Map::new())
            .await
        {
            Ok(Some(_)) => {}
            answer => return Err(format!("an unread turn finishes as {answer:?}")),
        }
    }
    acquired(log)
        .await
        .map_err(|error| format!("the state is acquired: {error}"))
}

async fn turn(opened: &mut Opened, shape: Shape, at: usize) -> Result<u64, String> {
    churned(opened, shape, at, false, 1).await
}

async fn churned(
    opened: &mut Opened,
    shape: Shape,
    at: usize,
    scratch: bool,
    replaces: usize,
) -> Result<u64, String> {
    let before = opened.log.stats().await.snapshots;
    let request = format!("turn-{at}");
    let submission = Submission {
        request_id: request.clone(),
        prompt: Prompt::new(prose(at, "question", shape.body)),
        hand: None,
        metadata: raw(&json!({ "seq": at })),
    };
    match opened.log.submit(&submission).await {
        Ok(Submitted::Accepted { .. }) => {}
        answer => return Err(format!("turn {at} submits as {answer:?}")),
    }
    match opened.log.start(&request).await {
        Ok(Some(_)) => {}
        answer => return Err(format!("turn {at} starts as {answer:?}")),
    }
    let store = &mut opened.store;
    store
        .collect_unreachable(STATE)
        .await
        .map_err(|error| format!("turn {at} marks: {error}"))?;
    for step in 0..replaces {
        let key = at * replaces + step;
        if key > 0 {
            let read: Vec<usize> = if scratch {
                (key.saturating_sub(RUNS_READ_RECENT)..key)
                    .chain((0..key).step_by(RUNS_READ_STRIDE))
                    .collect()
            } else {
                (0..key).collect()
            };
            let held: Vec<String> = read
                .iter()
                .map(|key| keyed(shape, 1, *key))
                .chain(read.iter().map(|key| keyed(shape, 2, *key)))
                .chain(std::iter::once(keyed(shape, 3, key - 1)))
                .collect();
            store
                .read_records(STATE, &held)
                .await
                .map_err(|error| format!("turn {at} reads: {error}"))?;
        }
        let payload = json!({"turn": at, "history": keyed(shape, 3, key)}).to_string();
        let mut written = records(shape, key);
        if scratch {
            written.push(StoreRecord {
                key: keyed(shape, 4, key),
                value: inline(&json!({"scratch": prose(key, "scratch", shape.message)})),
            });
        }
        store
            .replace(STATE, &opened.owner, key as u64, &payload, &written)
            .await
            .map_err(|error| format!("turn {at} replaces: {error}"))?;
    }
    let result = Map::from_iter([(
        "text".to_owned(),
        Value::String(prose(at, "answer", shape.body)),
    )]);
    match opened
        .log
        .finish(&request, TurnState::Completed, &result)
        .await
    {
        Ok(Some(_)) => {}
        answer => return Err(format!("turn {at} finishes as {answer:?}")),
    }
    Ok(opened.log.stats().await.snapshots - before)
}

struct Tail {
    rows: usize,
    plain: usize,
    row_max: usize,
}

async fn tail(host: &Arc<MemoryLog>) -> Result<Tail, StoreError> {
    let stored = host.load(SCOPE).await?;
    let decoded = rows(&stored)?;
    let last = decoded.iter().rposition(|row| row.snapshot);
    let after = last.map_or(&decoded[..], |at| &decoded[at + 1..]);
    let mut placed = BTreeSet::new();
    for row in after {
        for record in row.records()? {
            if let Record::Placed { row, rows, .. } = record {
                placed.extend(row..row + rows);
            }
        }
    }
    let counted: Vec<&Row> = after
        .iter()
        .filter(|row| !placed.contains(&row.seq))
        .collect();
    Ok(Tail {
        rows: counted.len(),
        plain: counted.iter().map(|row| row.plain.len()).sum(),
        row_max: counted.iter().map(|row| row.plain.len()).max().unwrap_or(0),
    })
}

async fn resumed(host: &Arc<MemoryLog>, policy: Policy) -> Result<Resumed, StoreError> {
    let log = nanocode::turnlog::thread_scope_sim::open(
        Arc::clone(host) as Arc<dyn LogHost>,
        SCOPE,
        policy,
    )
    .await?;
    let mut store = log.store();
    let state = store.acquire(STATE, OwnerId::new()).await?.state;
    let mut queue: Vec<String> = state
        .payload
        .as_deref()
        .map(|payload| {
            EncodedPayload::references(payload)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    let mut keys = Vec::new();
    let mut reached = Vec::new();
    while let Some(key) = queue.pop() {
        if keys.contains(&key) {
            continue;
        }
        keys.push(key.clone());
        let value = store.read_record(STATE, &key).await?;
        if let Some(value) = &value {
            queue.extend(EncodedPayload::references(value).map(str::to_owned));
        }
        reached.push((key, value));
    }
    reached.sort();
    let turns = log
        .read(|fold| (fold.retired_turns(), fold.turns().len()))
        .await;
    Ok((state, reached, turns))
}

fn bounded(world: &World, host: &Arc<MemoryLog>, bound: (usize, Option<usize>), at: usize) -> bool {
    let (bound, rows_bound) = bound;
    let Some(read) = driven(world, "a tail read", tail(host)) else {
        return false;
    };
    match read {
        Ok(Tail { rows, .. }) if rows_bound.is_some_and(|bound| rows >= bound) => {
            flag(
                &world.wrong,
                format!(
                    "tail: after turn {at} a reopen replays {rows} tail rows, at or past the bound {rows_bound:?}"
                ),
            );
            false
        }
        Ok(Tail {
            rows,
            plain,
            row_max,
        }) if plain >= bound + row_max => {
            flag(
                &world.wrong,
                format!(
                    "tail: after turn {at} a reopen reads {plain} plain tail bytes in {rows} rows, past the bound {bound} plus its largest row {row_max}"
                ),
            );
            false
        }
        Ok(_) => true,
        Err(error) => {
            flag(&world.wrong, format!("tail: the log decodes: {error}"));
            false
        }
    }
}

fn agree(
    world: &World,
    sides: (&Arc<MemoryLog>, &Arc<MemoryLog>),
    bound: (usize, Option<usize>),
    at: usize,
) -> bool {
    let left = driven(
        world,
        "a bounded resume",
        resumed(sides.0, policy(Some(bound))),
    );
    let right = driven(world, "an unbounded resume", resumed(sides.1, policy(None)));
    match (left, right) {
        (Some(Ok(left)), Some(Ok(right))) if left == right => true,
        (Some(Ok(_)), Some(Ok(_))) => {
            flag(
                &world.wrong,
                format!(
                    "tail: after turn {at} the bounded log resumes another state or other turns than the unbounded one"
                ),
            );
            false
        }
        (Some(Err(error)), _) | (_, Some(Err(error))) => {
            flag(
                &world.wrong,
                format!("tail: after turn {at} a resume fails: {error}"),
            );
            false
        }
        _ => false,
    }
}

fn opened(world: &World, host: &Arc<MemoryLog>, policy: Policy) -> Option<Opened> {
    match driven(world, "a turn log open", open(host, policy))? {
        Ok(opened) => Some(opened),
        Err(error) => {
            flag(&world.wrong, format!("tail: the log opens: {error}"));
            None
        }
    }
}

pub(crate) fn run(rng: &mut Rng, world: &World) {
    let shape = Shape {
        body: usize::try_from(rng.range(BODY_BYTES.start, BODY_BYTES.end))
            .expect("a byte count fits"),
        message: usize::try_from(rng.range(MESSAGE_BYTES.start, MESSAGE_BYTES.end))
            .expect("a byte count fits"),
        page: usize::try_from(rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end))
            .expect("a page size fits"),
        scrambled: false,
    };
    let bound_turns = rng.range(BOUND_TURNS.start, BOUND_TURNS.end);
    let turns = bound_turns * rng.range(TURNS_PER_BOUND.start, TURNS_PER_BOUND.end);
    let turn_plain = 2 * shape.body + shape.message;
    let bound = usize::try_from(bound_turns).expect("a turn count fits") * turn_plain;
    let rows_bound =
        usize::try_from(rng.range(ROWS_BOUND.start, ROWS_BOUND.end)).expect("a row count fits");
    let limits = (bound, Some(rows_bound));
    let reopen = rng.range(REOPEN_EVERY.start, REOPEN_EVERY.end);
    let (left, right) = (Arc::new(MemoryLog::new()), Arc::new(MemoryLog::new()));
    let (Some(mut bounded_log), Some(mut unbounded_log)) = (
        opened(world, &left, policy(Some(limits))),
        opened(world, &right, policy(None)),
    ) else {
        return;
    };
    let mut snapshots = 0;
    for at in 0..turns {
        if at % reopen == 0 {
            let (Some(reopened), Some(other)) = (
                opened(world, &left, policy(Some(limits))),
                opened(world, &right, policy(None)),
            ) else {
                return;
            };
            (bounded_log, unbounded_log) = (reopened, other);
        }
        let at = usize::try_from(at).expect("a turn fits");
        for (side, log) in [
            ("bounded", &mut bounded_log),
            ("unbounded", &mut unbounded_log),
        ] {
            match driven(world, "a turn", turn(log, shape, at)) {
                Some(Ok(taken)) if side == "bounded" => snapshots += taken,
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    flag(&world.wrong, format!("tail: the {side} log: {error}"));
                    return;
                }
                None => return,
            }
        }
        if !bounded(world, &left, limits, at) || !agree(world, (&left, &right), limits, at) {
            return;
        }
    }
    let plain_total = turns * turn_plain as u64;
    let Some(Ok(rows_total)) = driven(world, "a row count", left.scan(SCOPE, 0, SCAN_END)) else {
        flag(&world.wrong, "tail: the bounded log scans".to_owned());
        return;
    };
    let rows_total = rows_total.len() as u64;
    if snapshots
        > 2 * plain_total / bound as u64 + 2 * rows_total / rows_bound as u64 + SNAPSHOTS_SLACK
    {
        flag(
            &world.wrong,
            format!(
                "tail: the bounds {bound} bytes and {rows_bound} rows take {snapshots} snapshots in {turns} turns of {turn_plain} plain bytes and {rows_total} rows"
            ),
        );
    }
}

struct Defaults {
    retain: usize,
    tail: usize,
    rows: Option<usize>,
    row: usize,
}

fn kept(world: &World, opened: &Opened, defaults: &Defaults, at: usize) -> bool {
    let Some(turns) = driven(
        world,
        "a default log's turns",
        opened.log.read(|fold| fold.turns().len()),
    ) else {
        return false;
    };
    if turns > defaults.retain {
        flag(
            &world.wrong,
            format!(
                "defaults: after turn {at} a reopened default log holds {turns} turns, past its retention {}",
                defaults.retain
            ),
        );
        return false;
    }
    true
}

fn capped(world: &World, host: &Arc<MemoryLog>, defaults: &Defaults, at: usize) -> bool {
    let Some(loaded) = driven(world, "a default log's rows", host.load(SCOPE)) else {
        return false;
    };
    let widest = match loaded {
        Ok(stored) => stored.iter().map(|(_, body)| body.len()).max().unwrap_or(0),
        Err(error) => {
            flag(&world.wrong, format!("defaults: the log loads: {error}"));
            return false;
        }
    };
    if widest > defaults.row {
        flag(
            &world.wrong,
            format!(
                "defaults: after turn {at} a default log stores a {widest} byte row, past its row bound {}",
                defaults.row
            ),
        );
        return false;
    }
    bounded(world, host, (defaults.tail, defaults.rows), at)
}

fn same(world: &World, sides: (&Arc<MemoryLog>, &Arc<MemoryLog>), at: usize) -> bool {
    let left = driven(
        world,
        "a default resume",
        resumed(sides.0, Policy::default()),
    );
    let right = driven(
        world,
        "an unbounded resume",
        resumed(sides.1, Policy::unbounded()),
    );
    match (left, right) {
        (Some(Ok((state, reached, (retired, kept)))), Some(Ok((other, others, (_, all)))))
            if state == other && reached == others && retired + kept == all =>
        {
            true
        }
        (Some(Ok(_)), Some(Ok(_))) => {
            flag(
                &world.wrong,
                format!(
                    "defaults: after turn {at} the default log resumes another state or loses turns the unbounded one keeps"
                ),
            );
            false
        }
        (Some(Err(error)), _) | (_, Some(Err(error))) => {
            flag(
                &world.wrong,
                format!("defaults: after turn {at} a resume fails: {error}"),
            );
            false
        }
        _ => false,
    }
}

pub(crate) fn defaults(rng: &mut Rng, world: &World) {
    let defaults = Defaults {
        retain: Policy::RETAIN_FINISHED,
        tail: Policy::MAX_TAIL_BYTES,
        rows: Policy::default().max_tail_rows,
        row: Policy::MAX_ROW_BYTES,
    };
    let shape = Shape {
        body: usize::try_from(rng.range(BODY_BYTES.start, BODY_BYTES.end))
            .expect("a byte count fits"),
        message: usize::try_from(rng.range(MESSAGE_BYTES.start, MESSAGE_BYTES.end))
            .expect("a byte count fits"),
        page: usize::try_from(rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end))
            .expect("a page size fits"),
        scrambled: false,
    };
    let beyond = usize::try_from(rng.range(BEYOND_RETAINED.start, BEYOND_RETAINED.end))
        .expect("a turn count fits");
    let turns = defaults.retain + beyond;
    let reopen = rng.range(REOPEN_EVERY.start, REOPEN_EVERY.end);
    let (left, right) = (Arc::new(MemoryLog::new()), Arc::new(MemoryLog::new()));
    let (Some(mut bounded_log), Some(mut unbounded_log)) = (
        opened(world, &left, Policy::default()),
        opened(world, &right, Policy::unbounded()),
    ) else {
        return;
    };
    for at in 0..turns {
        let step = u64::try_from(at).expect("a turn fits");
        if step % reopen == 0 {
            let (Some(reopened), Some(other)) = (
                opened(world, &left, Policy::default()),
                opened(world, &right, Policy::unbounded()),
            ) else {
                return;
            };
            if !kept(world, &reopened, &defaults, at) {
                return;
            }
            (bounded_log, unbounded_log) = (reopened, other);
        }
        for (side, log) in [
            ("default", &mut bounded_log),
            ("unbounded", &mut unbounded_log),
        ] {
            match driven(world, "a turn", turn(log, shape, at)) {
                Some(Ok(_)) => {}
                Some(Err(error)) => {
                    flag(&world.wrong, format!("defaults: the {side} log: {error}"));
                    return;
                }
                None => return,
            }
        }
        if !capped(world, &left, &defaults, at) || !same(world, (&left, &right), at) {
            return;
        }
    }
    let Some(reopened) = opened(world, &left, Policy::default()) else {
        return;
    };
    kept(world, &reopened, &defaults, turns);
}

pub(crate) fn run_released(rng: &mut Rng, world: &World) {
    released();
    run(rng, world);
    unreleased();
}

pub(crate) fn defaults_released(rng: &mut Rng, world: &World) {
    released();
    defaults(rng, world);
    unreleased();
}

fn released() {
    nanocode_turnlog::sim::release_paged_root(true);
    nanocode_turnlog::sim::release_paged_blobs(true);
    nanocode_turnlog::sim::release_index_runs(true);
}

fn unreleased() {
    nanocode_turnlog::sim::release_index_runs(false);
    nanocode_turnlog::sim::release_paged_blobs(false);
    nanocode_turnlog::sim::release_paged_root(false);
}

fn runs_policy(rows: Option<usize>) -> Policy {
    Policy {
        restarts: u64::MAX,
        retain_finished: Some(RETAIN_FINISHED),
        retired_max: Some(RETIRED_MAX),
        snapshot_ratio: SNAPSHOT_RATIO,
        snapshot_rows: rows,
        max_tail_rows: Some(Policy::MAX_TAIL_ROWS),
        snapshot_cost_ratio: Some(Policy::SNAPSHOT_COST_RATIO),
        ..Policy::unbounded()
    }
}

fn on<T>(world: &World, what: &str, future: impl Future<Output = T>) -> Option<T> {
    released();
    let driven = driven(world, what, future);
    unreleased();
    driven
}

fn runs_resumed(
    world: &World,
    (host, shape): (&Arc<MemoryLog>, Shape),
    policy: &Policy,
    (turn, last): (usize, usize),
) -> bool {
    let Some(read) = on(world, "an index-run resume", resumed(host, policy.clone())) else {
        return false;
    };
    let (state, reached, _) = match read {
        Ok(read) => read,
        Err(error) => {
            flag(
                &world.wrong,
                format!("runs: after write {last} a resume fails: {error}"),
            );
            return false;
        }
    };
    let payload = json!({"turn": turn, "history": keyed(shape, 3, last)}).to_string();
    let missing = reached.iter().find(|(_, value)| value.is_none());
    if state.revision != last as u64 + 1 || state.payload.as_deref() != Some(payload.as_str()) {
        flag(
            &world.wrong,
            format!(
                "runs: after write {last} a resume reads revision {} of the state, not the newest",
                state.revision
            ),
        );
        return false;
    }
    if let Some((key, _)) = missing {
        flag(
            &world.wrong,
            format!(
                "runs: after write {last} a resume finds no record {key} that the state reaches"
            ),
        );
        return false;
    }
    true
}

pub(crate) fn runs(rng: &mut Rng, world: &World) {
    let shape = Shape {
        body: usize::try_from(rng.range(BODY_BYTES.start, BODY_BYTES.end))
            .expect("a byte count fits"),
        message: usize::try_from(rng.range(MESSAGE_BYTES.start, MESSAGE_BYTES.end))
            .expect("a byte count fits"),
        page: usize::try_from(rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end))
            .expect("a page size fits"),
        scrambled: false,
    };
    let turns =
        usize::try_from(rng.range(RUNS_TURNS.start, RUNS_TURNS.end)).expect("a turn count fits");
    let replaces =
        usize::try_from(rng.range(RUNS_REPLACES.start, RUNS_REPLACES.end)).expect("a count fits");
    let rows = rng.chance(RUNS_ROWS_PPM).then(|| {
        usize::try_from(rng.range(RUNS_ROWS.start, RUNS_ROWS.end)).expect("a row count fits")
    });
    let policy = runs_policy(rows);
    let reopen = rng.range(REOPEN_EVERY.start, REOPEN_EVERY.end);
    let host = Arc::new(MemoryLog::new());
    let opened = |world: &World| match on(world, "an index-run open", open(&host, policy.clone()))?
    {
        Ok(opened) => Some(opened),
        Err(error) => {
            flag(&world.wrong, format!("runs: the log opens: {error}"));
            None
        }
    };
    let Some(mut log) = opened(world) else {
        return;
    };
    let (mut fresh, mut written) = (0_u64, 0_u64);
    let (mut paid, mut appended, mut paid_max) = (0_u64, 0_u64, 0_u64);
    let counted = |world: &World, log: &Opened| {
        on(world, "stats", log.log.stats()).map_or((0, 0, 0, 0), |stats| {
            (
                stats.run_fresh,
                stats.run_entries,
                stats.snapshot_bytes - stats.run_bytes,
                stats.row_bytes,
            )
        })
    };
    for at in 0..turns {
        let step = u64::try_from(at).expect("a turn fits");
        if step % reopen == 0 {
            if at > 0 && !runs_resumed(world, (&host, shape), &policy, (at - 1, at * replaces - 1))
            {
                return;
            }
            let Some(reopened) = opened(world) else {
                return;
            };
            log = reopened;
        }
        let before = counted(world, &log);
        match on(
            world,
            "an index-run turn",
            churned(&mut log, shape, at, true, replaces),
        ) {
            Some(Ok(_)) => {}
            Some(Err(error)) => {
                flag(&world.wrong, format!("runs: the log: {error}"));
                return;
            }
            None => return,
        }
        let after = counted(world, &log);
        fresh += after.0 - before.0;
        written += after.1 - before.1;
        paid += after.2 - before.2;
        paid_max = paid_max.max(after.2 - before.2);
        appended += after.3 - before.3;
        let Some(Ok(Tail { rows, .. })) = driven(world, "a tail read", tail(&host)) else {
            flag(&world.wrong, "runs: the log's tail reads".to_owned());
            return;
        };
        if rows > RUNS_TAIL_ROWS {
            flag(
                &world.wrong,
                format!(
                    "runs: after turn {at} a reopen replays {rows} tail rows, past {RUNS_TAIL_ROWS}"
                ),
            );
            return;
        }
        let Some((runs, entries)) = on(
            world,
            "the run count",
            log.log
                .read(|fold| (fold.index_runs(), fold.index_run_entries())),
        ) else {
            return;
        };
        let bound = 1 + entries.max(1).ilog2() as usize;
        if runs > bound {
            flag(
                &world.wrong,
                format!(
                    "runs: after turn {at} the index holds {runs} runs for {entries} owners, more than 1 + log2 of them"
                ),
            );
            return;
        }
    }
    drop(log);
    if !runs_resumed(
        world,
        (&host, shape),
        &policy,
        (turns - 1, turns * replaces - 1),
    ) {
        return;
    }
    let ratio = Policy::SNAPSHOT_COST_RATIO as u64;
    if rows.is_none() && paid > appended / ratio + paid_max {
        flag(
            &world.wrong,
            format!(
                "runs: {turns} turns append {appended} bytes and snapshots write {paid} bytes besides index runs, more than 1/{ratio} of the appended bytes plus the largest turn's {paid_max}"
            ),
        );
        return;
    }
    let levels = 1 + u64::from(fresh.max(1).ilog2());
    if written > levels * fresh {
        flag(
            &world.wrong,
            format!(
                "runs: {turns} turns index {fresh} changes in runs that write {written} entries, more than 1 + log2 of them per change"
            ),
        );
    }
}

pub(crate) fn flipped(rng: &mut Rng, world: &World) {
    nanocode_turnlog::sim::split_interiors(Some(FLIP_INTERIOR_PAGES));
    flip(rng, world);
    nanocode_turnlog::sim::split_interiors(None);
}

fn flip(rng: &mut Rng, world: &World) {
    let shape = Shape {
        body: usize::try_from(rng.range(BODY_BYTES.start, BODY_BYTES.end))
            .expect("a byte count fits"),
        message: usize::try_from(rng.range(MESSAGE_BYTES.start, MESSAGE_BYTES.end))
            .expect("a byte count fits"),
        page: usize::try_from(rng.range(PAGE_MESSAGES.start, PAGE_MESSAGES.end))
            .expect("a page size fits"),
        scrambled: true,
    };
    let before =
        usize::try_from(rng.range(FLIP_BEFORE.start, FLIP_BEFORE.end)).expect("a turn count fits");
    let after =
        usize::try_from(rng.range(FLIP_AFTER.start, FLIP_AFTER.end)).expect("a turn count fits");
    let replaces =
        usize::try_from(rng.range(FLIP_REPLACES.start, FLIP_REPLACES.end)).expect("a count fits");
    let rows =
        usize::try_from(rng.range(FLIP_ROWS.start, FLIP_ROWS.end)).expect("a row count fits");
    let policy = runs_policy(Some(rows));
    let reopen = rng.range(REOPEN_EVERY.start, REOPEN_EVERY.end);
    let reopen_at_flip = rng.chance(FLIP_REOPEN_PPM);
    let host = Arc::new(MemoryLog::new());
    let mut log: Option<Opened> = None;
    for at in 0..before + after {
        let flipped = at >= before;
        let step = u64::try_from(at).expect("a turn fits");
        if log.is_none() || step % reopen == 0 || (at == before && reopen_at_flip) {
            if flipped && !runs_resumed(world, (&host, shape), &policy, (at - 1, at * replaces - 1))
            {
                return;
            }
            let opening = unread(&host, policy.clone(), at);
            let opened = if flipped {
                on(world, "a flipped open", opening)
            } else {
                driven(world, "an unflipped open", opening)
            };
            match opened {
                Some(Ok(opened)) => log = Some(opened),
                Some(Err(error)) => {
                    flag(
                        &world.wrong,
                        format!(
                            "flip: at turn {at} of a flip to index runs at turn {before}, {error}"
                        ),
                    );
                    return;
                }
                None => return,
            }
        }
        let Some(opened) = log.as_mut() else {
            return;
        };
        let turn = churned(opened, shape, at, true, replaces);
        let done = if flipped {
            on(world, "a flipped turn", turn)
        } else {
            driven(world, "an unflipped turn", turn)
        };
        match done {
            Some(Ok(_)) => {}
            Some(Err(error)) => {
                flag(
                    &world.wrong,
                    format!("flip: turn {at} of a flip to index runs at turn {before}: {error}"),
                );
                return;
            }
            None => return,
        }
    }
    drop(log);
    let turns = before + after;
    runs_resumed(
        world,
        (&host, shape),
        &policy,
        (turns - 1, turns * replaces - 1),
    );
}
