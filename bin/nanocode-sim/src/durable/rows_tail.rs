use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use nanocode_durability_core::{
    COLD_TAIL_ROWS, OwnerId, OwnerToken, RowStore, Sql, SqlDialect, SqlRow, SqlStatement,
    StateStore, StoreError, StoreFuture, StoreRecord, Tail,
    sim::{self as durability_sim, Mutation as DurabilityRule},
};
use nanocode_sync::{Atom, block_on};

use super::DurableMutation;
use crate::rng::Rng;

const STATE: &str = "tail-state";
const STEPS_MAX: u64 = 160;
const RECORDS_MAX: u64 = 4;
const VALUE_BYTES_MAX: u64 = 6_000;
const WIDE_VALUE_BYTES_MAX: u64 = 40_000;
const WIDE_PPM: u64 = 30_000;
const COMMIT_PPM: u64 = 700_000;
const SWITCH_PPM: u64 = 40_000;
const COMPACT_PPM: u64 = 300_000;
const BOUNDED_PPM: u64 = 500_000;
const ROWS_PPM: u64 = 800_000;
const FAIL_PPM: u64 = 100_000;
const RETRIES_MAX: u64 = 64;
const COLD_CALLS_MAX: u64 = 2;
const PAGE_SELECT: &str = "INSERT INTO state_pages (id, page, keys, body) SELECT id, ";
const LISTINGS: [&str; 2] = [
    "SELECT CAST(page AS TEXT), CASE WHEN page IN",
    "SELECT id, CAST(page AS TEXT), keys FROM state_pages",
];
const TAIL_PAGES: u64 = (i64::MAX as u64 >> 1) + 1;
pub(super) const SHARED_PAGE: u64 = i64::MAX as u64;
const LONG_PPM: u64 = 750_000;
const LONG_EXTRA_MAX: u64 = 96;
const LONG_COMPACT_PPM: u64 = 20_000;
const LONG_COLD_PPM: u64 = 4_000;

#[derive(Clone, Default)]
pub(crate) struct Head {
    pub(crate) owner: String,
    pub(crate) fence: u64,
    pub(crate) revision: u64,
    pub(crate) payload: Option<String>,
    pub(crate) tail: String,
    pub(crate) pages: u64,
}

#[derive(Clone, Default)]
pub(crate) struct Tables {
    pub(crate) heads: BTreeMap<String, Head>,
    pub(crate) pages: BTreeMap<(String, u64), (String, String)>,
}

#[derive(Clone, Copy, Default)]
struct Effect {
    inserted: u64,
    deleted: u64,
    tail_changed: bool,
    pages_changed: bool,
}

#[derive(Clone, Copy, Default)]
struct Ledger {
    appended: u64,
    folded: u64,
    folds: u64,
    fold_rows: u64,
}

pub(crate) struct TailHost {
    pub(crate) tables: Atom<Tables>,
    rng: Atom<Rng>,
    calls: AtomicU64,
    listed: AtomicU64,
    effect: Atom<Effect>,
    ledger: Atom<Ledger>,
}

fn param<'a>(statement: &SqlStatement<'a>, at: usize) -> &'a str {
    statement.params[at]
}

fn number(statement: &SqlStatement<'_>, at: usize) -> u64 {
    param(statement, at)
        .parse()
        .expect("a row store counter parameter is a number")
}

fn row(values: Vec<Option<String>>) -> SqlRow {
    values
}

fn owned(head: &Head, statement: &SqlStatement<'_>, owner: usize, fence: usize) -> bool {
    head.owner == param(statement, owner) && head.fence == number(statement, fence)
}

fn compacting(head: Option<&Head>, statement: &SqlStatement<'_>) -> bool {
    head.is_some_and(|head| {
        owned(head, statement, 3, 4)
            && head.revision == number(statement, 1)
            && head.pages == number(statement, 2)
    })
}

impl TailHost {
    pub(crate) fn new(seed: u64, name: &str) -> Arc<Self> {
        Arc::new(Self {
            tables: Atom::new(Tables::default()),
            rng: Atom::new(Rng::derive(seed, name)),
            calls: AtomicU64::new(0),
            listed: AtomicU64::new(0),
            effect: Atom::new(Effect::default()),
            ledger: Atom::new(Ledger::default()),
        })
    }

    fn execute(&self, statements: &[SqlStatement<'_>]) -> Result<Vec<Vec<SqlRow>>, StoreError> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let writes = statements
            .iter()
            .any(|statement| !statement.sql.starts_with("SELECT"));
        if writes && self.rng.update(|rng| rng.chance(FAIL_PPM)) {
            return Err(StoreError::Busy);
        }
        let mut tables = self.tables.get().as_ref().clone();
        let before = tables.heads.get(STATE).cloned().unwrap_or_default();
        let mut effect = Effect::default();
        let mut ledger = *self.ledger.get();
        let mut results = Vec::with_capacity(statements.len());
        for statement in statements {
            let rows = Self::statement(&mut tables, statement, &mut effect, &mut ledger)?;
            if LISTINGS
                .iter()
                .any(|listing| statement.sql.starts_with(listing))
            {
                self.listed.fetch_add(rows.len() as u64, Ordering::Relaxed);
            }
            results.push(rows);
        }
        if writes {
            let after = tables.heads.get(STATE).cloned().unwrap_or_default();
            effect.tail_changed = before.tail != after.tail;
            effect.pages_changed = before.pages != after.pages;
            self.effect.set(effect);
            self.ledger.set(ledger);
        }
        self.tables.set(tables);
        Ok(results)
    }

    fn statement(
        tables: &mut Tables,
        statement: &SqlStatement<'_>,
        effect: &mut Effect,
        ledger: &mut Ledger,
    ) -> Result<Vec<SqlRow>, StoreError> {
        let sql = statement.sql;
        let id = statement
            .params
            .first()
            .map_or_else(String::new, |id| (*id).to_owned());
        if sql.starts_with("INSERT INTO state_rows (id, owner, fence, revision, payload, tail, pages, expires)") {
            let head = tables.heads.entry(id).or_default();
            head.owner = param(statement, 1).to_owned();
            head.fence += 1;
            return Ok(vec![row(vec![
                Some(head.fence.to_string()),
                Some(head.revision.to_string()),
                head.payload.clone(),
                Some(head.tail.len().to_string()),
                Some(head.pages.to_string()),
            ])]);
        }
        if sql.starts_with("UPDATE state_rows SET revision") {
            let Some(head) = tables.heads.get_mut(&id) else {
                return Ok(Vec::new());
            };
            let sealed = sql.contains("tail = '', pages = pages + 1");
            if !owned(head, statement, 1, 2)
                || head.revision != number(statement, 3)
                || (sealed && head.tail.len() as u64 != number(statement, 6))
            {
                return Ok(Vec::new());
            }
            head.revision = number(statement, 4);
            head.payload = Some(param(statement, 5).to_owned());
            if sql.contains("tail = tail ||") {
                head.tail.push_str(param(statement, 6));
                ledger.appended += param(statement, 6).len() as u64;
            } else if sealed {
                head.tail.clear();
                head.pages += 1;
            } else if sql.contains("pages = pages + 1") {
                head.pages += 1;
            }
            return Ok(vec![row(vec![
                Some(head.revision.to_string()),
                Some(head.pages.to_string()),
            ])]);
        }
        if sql.starts_with("INSERT INTO state_pages (id, page, keys, body) SELECT shared.key") {
            let Some(head) = tables.heads.get(&id) else {
                return Ok(Vec::new());
            };
            if !owned(head, statement, 1, 2) || head.revision != number(statement, 3) {
                return Ok(Vec::new());
            }
            let page = number(statement, 4);
            let shared: Vec<serde_json::Value> =
                serde_json::from_str(param(statement, 5)).expect("shared records are JSON");
            for record in shared {
                let key = record["key"].as_str().expect("a shared record has a key").to_owned();
                let body = record["body"].as_str().expect("a shared record has a body");
                match tables.pages.get_mut(&(key.clone(), page)) {
                    Some((refs, _)) => {
                        let counted: u64 = refs.parse().expect("a shared record counts its states");
                        *refs = (counted + 1).to_string();
                    }
                    None => {
                        tables
                            .pages
                            .insert((key, page), ("1".to_owned(), body.to_owned()));
                        effect.inserted += 1;
                    }
                }
            }
            return Ok(Vec::new());
        }
        if sql.starts_with("UPDATE state_pages SET keys")
            || sql.starts_with("DELETE FROM state_pages WHERE page =")
        {
            if !compacting(tables.heads.get(&id), statement) {
                return Ok(Vec::new());
            }
            let page = number(statement, 5);
            let dropped: Vec<String> =
                serde_json::from_str(param(statement, 6)).expect("unshared keys are JSON");
            for key in dropped {
                let at = (key, page);
                if sql.starts_with("UPDATE") {
                    if let Some((refs, _)) = tables.pages.get_mut(&at) {
                        let counted: i64 = refs.parse().expect("a shared record counts its states");
                        *refs = (counted - 1).to_string();
                    }
                } else if tables.pages.get(&at).is_some_and(|(refs, _)| refs == "0") {
                    tables.pages.remove(&at);
                }
            }
            return Ok(Vec::new());
        }
        if let Some(rest) = sql.strip_prefix(PAGE_SELECT) {
            let Some(head) = tables.heads.get(&id).cloned() else {
                return Ok(Vec::new());
            };
            let (page, keys, body) = if rest.starts_with("pages,") {
                let tailed = sql.contains("octet_length(tail)");
                if !owned(&head, statement, 1, 2)
                    || head.revision != number(statement, 3)
                    || (tailed && head.tail.len() as u64 != number(statement, 6))
                {
                    return Ok(Vec::new());
                }
                (head.pages, param(statement, 4), param(statement, 5))
            } else if rest.starts_with("CAST($5") {
                if !owned(&head, statement, 1, 2) || head.revision != number(statement, 3) {
                    return Ok(Vec::new());
                }
                ledger.appended += param(statement, 6).len() as u64;
                (number(statement, 4), param(statement, 5), param(statement, 6))
            } else if rest.starts_with("CAST($4") {
                if !owned(&head, statement, 6, 7)
                    || head.revision != number(statement, 1)
                    || head.pages != number(statement, 2)
                {
                    return Ok(Vec::new());
                }
                ledger.folded += param(statement, 5).len() as u64;
                (number(statement, 3), param(statement, 4), param(statement, 5))
            } else {
                panic!("the tail check runs no other page insert: {sql}");
            };
            if tables.pages.contains_key(&(id.clone(), page)) {
                return Err(StoreError::Backend(format!(
                    "duplicate key: page {page} of {id} already exists"
                )));
            }
            tables
                .pages
                .insert((id, page), (keys.to_owned(), body.to_owned()));
            effect.inserted += 1;
            return Ok(Vec::new());
        }
        if sql.starts_with("DELETE FROM state_pages WHERE id = $1::text AND ") {
            let Some(head) = tables.heads.get(&id).cloned() else {
                return Ok(Vec::new());
            };
            if !owned(&head, statement, 3, 4)
                || head.revision != number(statement, 1)
                || head.pages != number(statement, 2)
            {
                return Ok(Vec::new());
            }
            let listed: Option<Vec<String>> = sql
                .contains("page IN")
                .then(|| serde_json::from_str(param(statement, 5)).expect("a page list is JSON"));
            let doomed: Vec<(String, u64)> = tables
                .pages
                .keys()
                .filter(|(state, page)| {
                    *state == id
                        && listed
                            .as_ref()
                            .is_none_or(|listed| listed.contains(&page.to_string()))
                })
                .cloned()
                .collect();
            if listed.is_some() && !doomed.is_empty() {
                ledger.folds += 1;
                ledger.fold_rows += doomed.len() as u64;
            }
            for key in doomed {
                tables.pages.remove(&key);
                effect.deleted += 1;
            }
            return Ok(Vec::new());
        }
        if sql.starts_with("UPDATE state_rows SET swept = revision")
            || sql.starts_with("UPDATE state_rows SET tail = '', pages = CAST($4")
        {
            let collected = sql.starts_with("UPDATE state_rows SET tail");
            let (owner, fence) = if collected { (4, 5) } else { (3, 4) };
            let Some(head) = tables.heads.get_mut(&id) else {
                return Ok(Vec::new());
            };
            if !owned(head, statement, owner, fence)
                || head.revision != number(statement, 1)
                || head.pages != number(statement, 2)
            {
                return Ok(Vec::new());
            }
            if collected {
                head.tail.clear();
                head.pages = number(statement, 3);
            }
            return Ok(vec![row(vec![Some(head.pages.to_string())])]);
        }
        let head = tables.heads.get(&id);
        if sql.starts_with("SELECT tail, CAST(pages") {
            return Ok(head
                .map(|head| {
                    row(vec![
                        Some(head.tail.clone()),
                        Some(head.pages.to_string()),
                        Some(head.revision.to_string()),
                    ])
                })
                .into_iter()
                .collect());
        }
        if sql.starts_with("SELECT CAST(revision AS TEXT), payload") {
            return Ok(head
                .and_then(|head| {
                    head.payload
                        .clone()
                        .map(|payload| row(vec![Some(head.revision.to_string()), Some(payload)]))
                })
                .into_iter()
                .collect());
        }
        if sql.starts_with("SELECT owner, CAST(fence AS TEXT), CAST(revision") {
            return Ok(head
                .map(|head| {
                    row(vec![
                        Some(head.owner.clone()),
                        Some(head.fence.to_string()),
                        Some(head.revision.to_string()),
                    ])
                })
                .into_iter()
                .collect());
        }
        if sql.starts_with("SELECT id, tail, CAST(pages") {
            return Ok(tables
                .heads
                .iter()
                .map(|(id, head)| {
                    row(vec![
                        Some(id.clone()),
                        Some(head.tail.clone()),
                        Some(head.pages.to_string()),
                        Some(head.revision.to_string()),
                    ])
                })
                .collect());
        }
        if sql.starts_with("SELECT id, CAST(page AS TEXT), keys FROM state_pages") {
            return Ok(tables
                .pages
                .iter()
                .filter(|((_, page), _)| *page < SHARED_PAGE)
                .map(|((id, page), (keys, _))| {
                    row(vec![Some(id.clone()), Some(page.to_string()), Some(keys.clone())])
                })
                .collect());
        }
        let pages = tables
            .pages
            .range((id.clone(), u64::MIN)..=(id.clone(), u64::MAX));
        if sql.starts_with("SELECT CAST(page AS TEXT), CASE WHEN page IN") {
            let known: Vec<String> =
                serde_json::from_str(param(statement, 1)).expect("known pages are JSON");
            return Ok(pages
                .map(|((_, page), (keys, _))| {
                    let page = page.to_string();
                    let keys = (!known.contains(&page)).then(|| keys.clone());
                    row(vec![Some(page), keys])
                })
                .collect());
        }
        if sql.starts_with("SELECT CAST(page AS TEXT), keys, CASE WHEN substr(body") {
            let first = if sql.contains("AND page >= CAST($2") {
                number(statement, 1)
            } else {
                u64::MIN
            };
            return Ok(pages
                .filter(|((_, page), _)| *page >= first)
                .map(|((_, page), (keys, body))| {
                    row(vec![Some(page.to_string()), Some(keys.clone()), Some(body.clone())])
                })
                .collect());
        }
        if sql.contains("AND page = CAST($2") {
            let page = number(statement, 1);
            return Ok(tables
                .pages
                .get(&(id, page))
                .map(|(_, body)| row(vec![Some(body.clone())]))
                .into_iter()
                .collect());
        }
        panic!("the tail check runs only row store statements: {sql}");
    }
}

impl Sql for TailHost {
    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn transaction<'a>(
        &'a self,
        _: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        let answer = self.execute(statements);
        Box::pin(async move { answer })
    }

    fn dialect(&self) -> SqlDialect {
        SqlDialect::Postgres
    }
}

const fn rule(mutation: DurableMutation) -> DurabilityRule {
    match mutation {
        DurableMutation::TailRewritten => DurabilityRule::RowsTailRewritten,
        DurableMutation::LoadSkipsTail => DurabilityRule::RowsLoadSkipsTail,
        DurableMutation::FoldDropsTail => DurabilityRule::RowsFoldDropsTail,
        DurableMutation::FoldSkipsBound => DurabilityRule::RowsFoldSkipsBound,
        DurableMutation::FoldEverySweep => DurabilityRule::RowsFoldEverySweep,
        DurableMutation::EvictsWritten => DurabilityRule::RowsEvictsWritten,
        DurableMutation::FoldReloads => DurabilityRule::RowsFoldReloads,
        _ => DurabilityRule::None,
    }
}

struct Writer {
    store: RowStore<TailHost>,
    tail: Tail,
    owner: OwnerToken,
    revision: u64,
    warm: bool,
}

fn store(host: &Arc<TailHost>, rng: &mut Rng, tail: Tail) -> Result<RowStore<TailHost>, String> {
    let store = RowStore::shared(Arc::clone(host)).migrated();
    let store = if rng.chance(BOUNDED_PPM) {
        store.bounded(rng.range(1, RECORDS_MAX * STEPS_MAX) as usize)
    } else {
        store
    };
    store
        .tail(tail)
        .map_err(|error| format!("a released row tail format is refused: {error}"))
}

fn writer(
    host: &Arc<TailHost>,
    rng: &mut Rng,
    tail: Tail,
    name: usize,
) -> Result<Writer, String> {
    let mut store = store(host, rng, tail)?;
    for _ in 0..RETRIES_MAX {
        match block_on(store.acquire(STATE, OwnerId::from(format!("writer-{name}")))) {
            Ok(owned) => {
                return Ok(Writer {
                    store,
                    tail,
                    owner: owned.owner,
                    revision: owned.state.revision,
                    warm: false,
                });
            }
            Err(StoreError::Busy) => {}
            Err(error) => return Err(format!("acquiring the tail state failed: {error}")),
        }
    }
    Err("acquiring the tail state stayed busy".to_owned())
}

fn tail_rows(host: &TailHost) -> usize {
    host.tables
        .get()
        .pages
        .range((STATE.to_owned(), TAIL_PAGES)..=(STATE.to_owned(), u64::MAX))
        .count()
}

fn bounded(host: &TailHost, when: &str) -> Result<(), String> {
    let rows = tail_rows(host);
    if rows > COLD_TAIL_ROWS {
        return Err(format!(
            "a cold load {when} replays {rows} tail rows, more than {COLD_TAIL_ROWS}"
        ));
    }
    let ledger = *host.ledger.get();
    if ledger.folds * COLD_TAIL_ROWS as u64 > ledger.fold_rows {
        return Err(format!(
            "{} folds {when} took only {} tail rows, where each fold waits for {COLD_TAIL_ROWS}",
            ledger.folds, ledger.fold_rows
        ));
    }
    Ok(())
}

fn reads(
    store: &mut RowStore<TailHost>,
    host: &TailHost,
    model: &BTreeMap<String, String>,
    cold: bool,
    when: &str,
) -> Result<(), String> {
    let keys: Vec<String> = model.keys().cloned().collect();
    for _ in 0..RETRIES_MAX {
        let calls = host.calls.load(Ordering::Relaxed);
        let read = block_on(store.read_records(STATE, &keys));
        let used = host.calls.load(Ordering::Relaxed) - calls;
        let values = match read {
            Ok(values) => values,
            Err(StoreError::Busy) => continue,
            Err(error) => return Err(format!("reading every record {when} failed: {error}")),
        };
        if cold {
            bounded(host, when)?;
        }
        if cold && used > COLD_CALLS_MAX {
            return Err(format!(
                "a cold load of {} records {when} took {used} round trips, not at most {COLD_CALLS_MAX}",
                keys.len()
            ));
        }
        for (key, value) in keys.iter().zip(values) {
            if value.as_deref() != model.get(key).map(String::as_str) {
                return Err(format!("record {key} {when} reads {:?}", value.map(|value| value.len())));
            }
        }
        return Ok(());
    }
    Err(format!("reading every record {when} stayed busy"))
}

fn committed(
    writer: &mut Writer,
    host: &TailHost,
    model: &mut BTreeMap<String, String>,
    records: &[StoreRecord],
) -> Result<(), String> {
    let payload = format!("payload-{}", writer.revision + 1);
    for _ in 0..RETRIES_MAX {
        let calls = host.calls.load(Ordering::Relaxed);
        let listed = host.listed.load(Ordering::Relaxed);
        let folds = host.ledger.get().folds;
        match block_on(writer.store.replace(
            STATE,
            &writer.owner,
            writer.revision,
            &payload,
            records,
        )) {
            Ok(revision) => {
                writer.revision = revision;
                let calls = host.calls.load(Ordering::Relaxed) - calls;
                let listed = host.listed.load(Ordering::Relaxed) - listed;
                let folded = host.ledger.get().folds != folds;
                if writer.warm && (listed > 0 || (!folded && calls != 1)) {
                    return Err(format!(
                        "an append to a warm writer took {calls} round trips and read {listed} listed pages (folded {folded}), where it reads none and takes one round trip unless it folds"
                    ));
                }
                writer.warm = true;
                let effect = *host.effect.get();
                let fresh = records.iter().any(|record| !model.contains_key(&record.key));
                for record in records {
                    model
                        .entry(record.key.clone())
                        .or_insert_with(|| record.value.to_string());
                }
                if writer.tail == Tail::Rows
                    && (effect.tail_changed
                        || effect.pages_changed
                        || effect.inserted != u64::from(fresh)
                        || effect.deleted > 0)
                {
                    return Err(format!(
                        "a row tail append wrote {} rows, deleted {}, changed the tail {} and the page count {}, where it writes one row and a head update that keeps both",
                        effect.inserted, effect.deleted, effect.tail_changed, effect.pages_changed
                    ));
                }
                return Ok(());
            }
            Err(StoreError::Busy) => {}
            Err(error) => return Err(format!("a commit failed: {error}")),
        }
    }
    Err("a commit stayed busy".to_owned())
}

fn compacted(writer: &mut Writer, host: &TailHost) -> Result<(), String> {
    let examined = match block_on(writer.store.examine(STATE)) {
        Ok(Some(examined)) => examined,
        Ok(None) | Err(StoreError::Busy) => return Ok(()),
        Err(error) => return Err(format!("examining the tail state failed: {error}")),
    };
    match block_on(writer.store.compact(&examined, &writer.owner)) {
        Ok(_) | Err(StoreError::Busy) => {}
        Err(error) => return Err(format!("compacting the tail state failed: {error}")),
    }
    bounded(host, "after a compaction")?;
    let ledger = *host.ledger.get();
    if ledger.folded > ledger.appended {
        return Err(format!(
            "compaction wrote {} bytes of folded pages from {} bytes of appended tail",
            ledger.folded, ledger.appended
        ));
    }
    Ok(())
}

pub(super) fn run(seed: u64, mutation: DurableMutation) -> Result<(), String> {
    let mut rng = Rng::derive(seed, "durable-rows-tail");
    let host = TailHost::new(seed, "durable-rows-tail-host");
    durability_sim::release_tail_rows(true);
    durability_sim::mutate(rule(mutation));
    let checked = steps(&mut rng, &host);
    durability_sim::mutate(DurabilityRule::None);
    durability_sim::release_tail_rows(false);
    checked
}

fn steps(rng: &mut Rng, host: &Arc<TailHost>) -> Result<(), String> {
    let pick = |rng: &mut Rng| {
        if rng.chance(ROWS_PPM) {
            Tail::Rows
        } else {
            Tail::Column
        }
    };
    let mut writers = 0;
    let tail = pick(rng);
    let mut current = writer(host, rng, tail, writers)?;
    let mut model: BTreeMap<String, String> = BTreeMap::new();
    let mut next = 0_u64;
    for _ in 0..rng.range(1, STEPS_MAX + 1) {
        if rng.chance(COMMIT_PPM) {
            let records: Vec<StoreRecord> = (0..rng.range(0, RECORDS_MAX + 1))
                .map(|_| {
                    next += 1;
                    let bytes = if rng.chance(WIDE_PPM) {
                        rng.range(1, WIDE_VALUE_BYTES_MAX)
                    } else {
                        rng.range(1, VALUE_BYTES_MAX)
                    };
                    let letter = char::from(b'a' + (next % 26) as u8);
                    StoreRecord {
                        key: format!("key-{next}"),
                        value: letter.to_string().repeat(bytes as usize).into(),
                    }
                })
                .collect();
            committed(&mut current, host, &mut model, &records)?;
        } else if rng.chance(SWITCH_PPM) {
            writers += 1;
            let tail = pick(rng);
            current = writer(host, rng, tail, writers)?;
        } else if rng.chance(COMPACT_PPM) {
            compacted(&mut current, host)?;
            reads(&mut current.store, host, &model, false, "after a compaction")?;
        } else {
            let mut cold = store(host, rng, Tail::Column)?;
            reads(&mut cold, host, &model, true, "on a cold load")?;
        }
    }
    if rng.chance(LONG_PPM) {
        writers += 1;
        current = writer(host, rng, Tail::Rows, writers)?;
        let appends = COLD_TAIL_ROWS as u64 + rng.range(1, LONG_EXTRA_MAX + 1);
        for _ in 0..appends {
            next += 1;
            let record = StoreRecord {
                key: format!("key-{next}"),
                value: next.to_string().into(),
            };
            committed(&mut current, host, &mut model, &[record])?;
            if rng.chance(LONG_COMPACT_PPM) {
                compacted(&mut current, host)?;
            }
            if rng.chance(LONG_COLD_PPM) {
                let mut cold = store(host, rng, Tail::Column)?;
                reads(&mut cold, host, &model, true, "on a cold load after many appends")?;
            }
        }
        let mut cold = store(host, rng, Tail::Column)?;
        reads(&mut cold, host, &model, true, "on a cold load after many appends")?;
    }
    compacted(&mut current, host)?;
    let mut cold = store(host, rng, Tail::Column)?;
    reads(&mut cold, host, &model, true, "on a cold load after the last compaction")?;
    reads(&mut current.store, host, &model, false, "from the writer")
}
