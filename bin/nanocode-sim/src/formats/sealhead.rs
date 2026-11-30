use std::{
    cell::RefCell,
    collections::{HashMap, HashSet},
    rc::Rc,
};

use nanocode_durability::MemoryStore;
use nanocode_durability_core::{
    EncodedPayload, JournalState, OwnedState, OwnerId, OwnerToken, RetainedCheckpoint, StateStore,
    StoreError, StoreFuture, StoreRecord, StoredState, Transition, sim as durability_sim,
};

use super::FormatsStats;
use crate::{
    executor::{Clock, Ended, Executor, Task},
    rng::Rng,
};

const STATE: &str = "sealed-head";
const POINTS: [u64; 3] = [40, 220, 1_000];
const ADVANCES: u64 = 3;
const WINDOW: u64 = 16;
const GROWTH_MAX: u64 = 2;
const STEER_PPM: u64 = 200_000;
const FANOUT: u64 = 16;
const SPINE_BATCHES: u64 = 1;
const DESCENT_BATCHES: u64 = 2;
const CONVERTED: u64 = FANOUT * FANOUT + POINTS[0];
const CONTINUED: u64 = 2 * FANOUT * FANOUT + FANOUT;
const PACED: u64 = 30_000;
const PACED_FORMAT: u8 = 9;

struct Metered {
    store: MemoryStore,
    ahead: HashMap<String, String>,
    widest: u64,
    written: u64,
}

impl Metered {
    fn wrote(&mut self, bytes: usize) {
        let bytes = bytes as u64;
        self.widest = self.widest.max(bytes);
        self.written += bytes;
    }
}

fn record_bytes(records: &[StoreRecord]) -> usize {
    records
        .iter()
        .map(|record| record.key.len() + record.value.len())
        .sum()
}

impl StateStore for Metered {
    fn read_record<'a>(
        &'a mut self,
        state_id: &'a str,
        key: &'a str,
    ) -> StoreFuture<'a, Result<Option<String>, StoreError>> {
        Box::pin(async move {
            let stored = self.store.read_record(state_id, key).await?;
            Ok(stored.or_else(|| self.ahead.get(key).cloned()))
        })
    }

    fn read_records<'a>(
        &'a mut self,
        state_id: &'a str,
        keys: &'a [String],
    ) -> StoreFuture<'a, Result<Vec<Option<String>>, StoreError>> {
        Box::pin(async move {
            let stored = self.store.read_records(state_id, keys).await?;
            Ok(stored
                .into_iter()
                .zip(keys)
                .map(|(value, key)| value.or_else(|| self.ahead.get(key).cloned()))
                .collect())
        })
    }

    fn peek<'a>(&'a mut self, state_id: &'a str) -> StoreFuture<'a, Result<StoredState, StoreError>> {
        self.store.peek(state_id)
    }

    fn acquire<'a>(
        &'a mut self,
        state_id: &'a str,
        owner_id: OwnerId,
    ) -> StoreFuture<'a, Result<OwnedState, StoreError>> {
        self.store.acquire(state_id, owner_id)
    }

    fn replace<'a>(
        &'a mut self,
        state_id: &'a str,
        owner: &'a OwnerToken,
        expected_revision: u64,
        payload: &'a str,
        records: &'a [StoreRecord],
    ) -> StoreFuture<'a, Result<u64, StoreError>> {
        self.wrote(payload.len() + record_bytes(records));
        self.store
            .replace(state_id, owner, expected_revision, payload, records)
    }

    fn put_records<'a>(
        &'a mut self,
        _state_id: &'a str,
        records: &'a [StoreRecord],
    ) -> StoreFuture<'a, Result<bool, StoreError>> {
        self.wrote(record_bytes(records));
        self.ahead.extend(
            records
                .iter()
                .map(|record| (record.key.clone(), record.value.to_string())),
        );
        Box::pin(async { Ok(true) })
    }
}

struct Live {
    store: Metered,
    owner: OwnerToken,
    journal: JournalState,
    steers: Vec<String>,
}

#[derive(Clone, Copy)]
struct Point {
    sealed: u64,
    head: u64,
    digits: u64,
    per_write: u64,
}

fn digits(value: u64) -> u64 {
    u64::from(value.checked_ilog10().unwrap_or(0)) + 1
}

fn levels(sealed: u64) -> u64 {
    u64::from(sealed.ilog(FANOUT)) + 1
}

fn encoded(text: String) -> Result<EncodedPayload, String> {
    EncodedPayload::encode(&text)
        .map_err(|error| format!("sealed head: a payload encodes: {error}"))
}

fn spine_ref_bytes() -> Result<u64, String> {
    let reference = encoded("spine".to_owned())?.reference();
    let text = serde_json::to_string(&reference)
        .map_err(|error| format!("sealed head: a reference encodes: {error}"))?;
    Ok(text.len() as u64 + 1)
}

async fn open(rng: &mut Rng, turns: u64) -> Result<Live, String> {
    let mut store =
        MemoryStore::new().map_err(|error| format!("sealed head: a store opens: {error}"))?;
    let owner = store
        .acquire(STATE, OwnerId::new())
        .await
        .map_err(|error| format!("sealed head: the state is acquired: {error}"))?
        .owner;
    let mut live = Live {
        store: Metered {
            store,
            ahead: HashMap::new(),
            widest: 0,
            written: 0,
        },
        owner,
        journal: JournalState::default(),
        steers: Vec::new(),
    };
    for number in 0..turns {
        turn(rng, &mut live, number).await?;
    }
    Ok(live)
}

async fn write(live: &mut Live, transition: Transition) -> Result<(u64, u64), String> {
    let held = live.journal.revision();
    let revision = held + 1;
    live.journal
        .apply_transition(revision, transition)
        .map_err(|error| format!("sealed head: a transition applies: {error}"))?;
    live.journal
        .prepare_seal(&mut live.store, STATE, &mut HashSet::new())
        .await
        .map_err(|error| format!("sealed head: receipts prepare to seal: {error}"))?;
    live.journal
        .seal_receipts()
        .map_err(|error| format!("sealed head: receipts seal: {error}"))?;
    let records = live.journal.stage_records();
    let payload = live
        .journal
        .checkpoint_payload::<()>(None)
        .map_err(|error| format!("sealed head: the head encodes: {error}"))?;
    let bytes = payload.len()
        + records
            .iter()
            .map(|record| record.key.len() + record.value.len())
            .sum::<usize>();
    let landed = live
        .store
        .replace(STATE, &live.owner, held, &payload, &records)
        .await
        .map_err(|error| format!("sealed head: the head is replaced: {error}"))?;
    if landed != revision {
        return Err(format!(
            "sealed head: a replace at revision {held} lands at {landed}"
        ));
    }
    Ok((payload.len() as u64, bytes as u64))
}

async fn turn(rng: &mut Rng, live: &mut Live, number: u64) -> Result<(u64, u64), String> {
    let operation_id = format!("op-{number}");
    let mut written = 0;
    let (_, bytes) = write(
        live,
        Transition::OperationAccepted {
            operation_id: operation_id.clone(),
            input: encoded(format!("input {number}"))?,
        },
    )
    .await?;
    written += bytes;
    if rng.chance(STEER_PPM) {
        let message_id = format!("steer-{number}");
        let (_, bytes) = write(
            live,
            Transition::SteerAccepted {
                message_id: Some(message_id.clone()),
                operation_id: operation_id.clone(),
                steer_index: 1,
                accepted_after_model_call_index: 0,
                input: encoded(format!("steer {number}"))?,
                input_key: Some(format!("steer-input-{number}")),
            },
        )
        .await?;
        written += bytes;
        let (_, bytes) = write(
            live,
            Transition::SteerWithdrawn {
                operation_id: operation_id.clone(),
                steer_index: 1,
            },
        )
        .await?;
        written += bytes;
        live.steers.push(message_id);
    }
    for step in 0..ADVANCES {
        let (_, bytes) = write(
            live,
            Transition::ExecutionAdvanced {
                operation_id: operation_id.clone(),
                continuation: encoded(format!("continuation {number} {step}"))?,
            },
        )
        .await?;
        written += bytes;
    }
    let (head, bytes) = write(
        live,
        Transition::OperationCompleted {
            operation_id,
            checkpoint: encoded(format!("checkpoint {number}"))?,
            output: encoded(format!("output {number}"))?,
        },
    )
    .await?;
    Ok((head, written + bytes))
}

async fn cold(live: &mut Live) -> Result<JournalState, String> {
    let stored = live
        .store
        .peek(STATE)
        .await
        .map_err(|error| format!("sealed head: the head is read: {error}"))?;
    let payload = stored
        .payload
        .ok_or("sealed head: the stored head has no payload")?;
    let retained: RetainedCheckpoint<serde_json::Value> = serde_json::from_str(&payload)
        .map_err(|error| format!("sealed head: the stored head decodes: {error}"))?;
    JournalState::from_checkpoint(stored.revision, retained.nanocode_durable_state)
        .map_err(|error| format!("sealed head: the stored head opens: {error}"))
}

async fn probe(live: &mut Live, id: &str) -> Result<(JournalState, u64, u64), String> {
    let mut state = cold(live).await?;
    let before = durability_sim::record_reads();
    let pages = state
        .probe_receipts(&mut live.store, STATE, &mut HashSet::new(), id)
        .await
        .map_err(|error| format!("sealed head: a probe for {id} reads: {error}"))?;
    Ok((state, pages, durability_sim::record_reads() - before))
}

async fn hydrate(live: &mut Live) -> Result<(), String> {
    let mut pages = live.journal.receipt_pages();
    while !pages.is_empty() {
        let loaded = EncodedPayload::load_many(&pages, &mut live.store, STATE)
            .await
            .map_err(|error| format!("sealed head: receipt pages load: {error}"))?;
        pages = live
            .journal
            .absorb_receipt_pages(loaded)
            .map_err(|error| format!("sealed head: receipt pages absorb: {error}"))?;
    }
    Ok(())
}

async fn refuses(live: &mut Live, operation_id: &str, sealed: u64) -> Result<(u64, u64), String> {
    let (state, pages, reads) = probe(live, operation_id).await?;
    let pages_bound = levels(sealed) + DESCENT_BATCHES;
    if pages > pages_bound || reads > SPINE_BATCHES + DESCENT_BATCHES {
        return Err(format!(
            "sealed head: a cold admission of sealed {operation_id} after {sealed} sealed operations reads {pages} pages in {reads} round trips, over {pages_bound} pages in {}",
            SPINE_BATCHES + DESCENT_BATCHES
        ));
    }
    if state.operation(operation_id).is_none() || !state.receipts_exclude(operation_id) {
        return Err(format!(
            "sealed head: a cold probe after {sealed} sealed operations does not find sealed operation {operation_id}"
        ));
    }
    let mut again = state;
    let refused = again.apply_transition(
        again.revision() + 1,
        Transition::OperationAccepted {
            operation_id: operation_id.to_owned(),
            input: encoded(format!("again {operation_id}"))?,
        },
    );
    if refused.is_ok() {
        return Err(format!(
            "sealed head: sealed operation {operation_id} is admitted again after {sealed} sealed operations"
        ));
    }
    Ok((reads, pages))
}

async fn steer_found(live: &mut Live, message_id: &str, sealed: u64) -> Result<u64, String> {
    let (state, pages, reads) = probe(live, message_id).await?;
    let found = state
        .operations()
        .values()
        .any(|operation| operation.steer_receipts.contains_key(message_id));
    if pages > levels(sealed) + DESCENT_BATCHES
        || reads > SPINE_BATCHES + DESCENT_BATCHES
        || !found
        || !state.receipts_exclude_steer(message_id)
    {
        return Err(format!(
            "sealed head: a cold probe for steer {message_id} after {sealed} sealed operations reads {pages} pages in {reads} round trips and finds it: {found}"
        ));
    }
    Ok(reads)
}

async fn excludes_fresh(live: &mut Live, sealed: u64) -> Result<u64, String> {
    let fresh = format!("fresh-{sealed}");
    let (state, pages, reads) = probe(live, &fresh).await?;
    if pages > levels(sealed)
        || reads != SPINE_BATCHES
        || !state.receipts_exclude(&fresh)
        || state.operation(&fresh).is_some()
    {
        return Err(format!(
            "sealed head: a cold admission of new operation {fresh} after {sealed} sealed operations reads {pages} pages in {reads} round trips and is not excluded"
        ));
    }
    Ok(reads)
}

async fn reopen(live: &mut Live, sealed: u64) -> Result<(), String> {
    let mut reopened = cold(live).await?;
    let before = durability_sim::record_reads();
    reopened
        .read_receipt_spine(&mut live.store, STATE, &mut HashSet::new())
        .await
        .map_err(|error| format!("sealed head: the receipt spine is read: {error}"))?;
    let reads = durability_sim::record_reads() - before;
    if reads != SPINE_BATCHES {
        return Err(format!(
            "sealed head: a cold load after {sealed} sealed operations reads the receipt spine in {reads} round trips"
        ));
    }
    live.journal = reopened;
    Ok(())
}

async fn dedupes(
    rng: &mut Rng,
    live: &mut Live,
    sealed: u64,
    stats: &mut FormatsStats,
) -> Result<(), String> {
    let sampled = format!("op-{}", rng.below(sealed));
    let mut reads = 0;
    for operation_id in ["op-0".to_owned(), sampled] {
        let (read, pages) = refuses(live, &operation_id, sealed).await?;
        reads = reads.max(read);
        stats.paged_probe_pages = stats.paged_probe_pages.max(pages);
    }
    if let Some(message_id) = live.steers.first().cloned() {
        reads = reads.max(steer_found(live, &message_id, sealed).await?);
    }
    reads = reads.max(excludes_fresh(live, sealed).await?);
    stats.paged_round_trips = stats.paged_round_trips.max(reads);
    reopen(live, sealed).await
}

async fn paged(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    let mut live = open(rng, 0).await?;
    let (head, _) = turn(rng, &mut live, 0).await?;
    let mut sealed = 1;
    let base = Point {
        sealed,
        head,
        digits: digits(sealed) + digits(live.journal.revision()),
        per_write: 0,
    };
    dedupes(rng, &mut live, sealed, stats).await?;
    let per_level = spine_ref_bytes()?;
    let mut first: Option<Point> = None;
    for point in POINTS {
        let mut head = base.head;
        let mut window = (0, 0);
        while sealed < point {
            let (bytes, written) = turn(rng, &mut live, sealed).await?;
            head = bytes;
            sealed += 1;
            if point - sealed < WINDOW {
                window = (window.0 + written, window.1 + 1);
            }
        }
        let at = Point {
            sealed,
            head,
            digits: digits(sealed) + digits(live.journal.revision()),
            per_write: window.0 / window.1.max(1),
        };
        stats.paged_head_bytes = stats.paged_head_bytes.max(head);
        let grown = base.head + at.digits - base.digits
            + (levels(sealed) - levels(base.sealed)) * per_level;
        if at.head > grown {
            return Err(format!(
                "sealed head: the head holds {} bytes after {} sealed operations where {} after {} bound it to {grown}",
                at.head, at.sealed, base.head, base.sealed
            ));
        }
        if let Some(first) = first {
            if at.per_write > first.per_write * GROWTH_MAX {
                return Err(format!(
                    "sealed head: a turn writes {} bytes after {} sealed operations, {} after {}",
                    at.per_write, at.sealed, first.per_write, first.sealed
                ));
            }
        } else {
            first = Some(at);
        }
        dedupes(rng, &mut live, sealed, stats).await?;
    }
    Ok(())
}

async fn converted(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    durability_sim::release_state_formats(false);
    let mut live = open(rng, CONVERTED).await?;
    let legacy = live.journal.format();
    durability_sim::release_state_formats(true);
    if legacy >= JournalState::NEWEST_FORMAT {
        return Err(format!(
            "sealed head: a state written before format {} is released holds format {legacy}",
            JournalState::NEWEST_FORMAT
        ));
    }
    live.journal = cold(&mut live).await?;
    if !live.journal.receipts_exclude(&format!("op-{CONVERTED}")) {
        hydrate(&mut live).await?;
    }
    let before = durability_sim::record_reads();
    let (head, written) = turn(rng, &mut live, CONVERTED).await?;
    stats.converted_bytes = stats.converted_bytes.max(written);
    if live.journal.format() != JournalState::NEWEST_FORMAT
        || durability_sim::record_reads() == before
    {
        return Err(format!(
            "sealed head: the first owner write after format {} is released leaves a format {legacy} state at format {}",
            JournalState::NEWEST_FORMAT,
            live.journal.format()
        ));
    }
    let again = durability_sim::record_reads();
    let (next, _) = turn(rng, &mut live, CONVERTED + 1).await?;
    let reread = durability_sim::record_reads() - again;
    if reread != 0 || next > head + digits(CONVERTED + 2) {
        return Err(format!(
            "sealed head: an owner write after the conversion reads {reread} records and writes a {next} byte head after {head}"
        ));
    }
    let sealed = CONVERTED + 2;
    for number in 0..sealed {
        refuses(&mut live, &format!("op-{number}"), sealed).await?;
    }
    for message_id in live.steers.clone() {
        steer_found(&mut live, &message_id, sealed).await?;
    }
    excludes_fresh(&mut live, sealed).await?;
    reopen(&mut live, sealed).await?;
    for number in sealed..CONTINUED {
        turn(rng, &mut live, number).await?;
    }
    dedupes(rng, &mut live, CONTINUED, stats).await
}

async fn sealed(live: &mut Live, number: u64) -> Result<(), String> {
    let operation_id = format!("op-{number}");
    write(
        live,
        Transition::OperationAccepted {
            operation_id: operation_id.clone(),
            input: encoded(format!("input {number}"))?,
        },
    )
    .await?;
    write(
        live,
        Transition::OperationCompleted {
            operation_id,
            checkpoint: encoded(format!("checkpoint {number}"))?,
            output: encoded(format!("output {number}"))?,
        },
    )
    .await?;
    Ok(())
}

async fn paced(rng: &mut Rng, stats: &mut FormatsStats) -> Result<(), String> {
    durability_sim::release_state_formats(false);
    let mut live = open(rng, 0).await?;
    live.journal
        .write_format(PACED_FORMAT)
        .map_err(|error| format!("sealed head: format {PACED_FORMAT} is written: {error}"))?;
    for number in 0..PACED {
        sealed(&mut live, number).await?;
    }
    let legacy = live.journal.format();
    durability_sim::release_state_formats(true);
    live.journal = cold(&mut live).await?;
    if !live.journal.receipts_exclude(&format!("op-{PACED}")) {
        hydrate(&mut live).await?;
    }
    live.store.widest = 0;
    live.store.written = 0;
    turn(rng, &mut live, PACED).await?;
    let (widest, written) = (live.store.widest, live.store.written);
    stats.paced_write_bytes = stats.paced_write_bytes.max(widest);
    stats.paced_converted_bytes = stats.paced_converted_bytes.max(written);
    let bound = JournalState::CONVERSION_WRITE_BYTES as u64;
    if live.journal.format() != JournalState::NEWEST_FORMAT || widest > bound {
        return Err(format!(
            "sealed head: converting a format {legacy} state of {PACED} sealed operations leaves format {} and writes {widest} of its {written} bytes in one write, over the {bound} byte conversion write",
            live.journal.format()
        ));
    }
    let sealed = PACED + 1;
    let mut trips = 0;
    for operation_id in ["op-0".to_owned(), format!("op-{}", rng.below(PACED))] {
        let (mut state, _, reads) = probe(&mut live, &operation_id).await?;
        trips = trips.max(reads);
        let again = state.apply_transition(
            state.revision() + 1,
            Transition::OperationAccepted {
                operation_id: operation_id.clone(),
                input: encoded(format!("again {operation_id}"))?,
            },
        );
        if again.is_ok() || !state.receipts_exclude(&operation_id) {
            return Err(format!(
                "sealed head: sealed operation {operation_id} is not refused from a cold probe after converting {sealed} sealed operations"
            ));
        }
    }
    let fresh = format!("fresh-{sealed}");
    let (state, _, reads) = probe(&mut live, &fresh).await?;
    if !state.receipts_exclude(&fresh) || state.operation(&fresh).is_some() {
        return Err(format!(
            "sealed head: new operation {fresh} is not excluded from a cold probe after converting {sealed} sealed operations"
        ));
    }
    stats.paced_round_trips = stats.paced_round_trips.max(trips.max(reads));
    Ok(())
}

pub(super) fn sealed_head(
    seed: u64,
    rng: &mut Rng,
    stats: &mut FormatsStats,
) -> Result<(), String> {
    durability_sim::release_state_formats(true);
    let slot = Rc::new(RefCell::new(None));
    let task: Task<'_> = {
        let slot = Rc::clone(&slot);
        Box::pin(async move {
            let checked = match paged(rng, stats).await {
                Ok(()) => match converted(rng, stats).await {
                    Ok(()) => paced(rng, stats).await,
                    Err(error) => Err(error),
                },
                Err(error) => Err(error),
            };
            *slot.borrow_mut() = Some(checked);
        })
    };
    let run =
        Executor::new(Clock::new(), Rng::derive(seed, "formats sealed head")).run(vec![task], None);
    durability_sim::release_state_formats(false);
    if run != Ended::Finished {
        return Err(format!("sealed head: the check did not finish: {run:?}"));
    }
    slot.borrow_mut()
        .take()
        .ok_or_else(|| "sealed head: the check never answered".to_owned())?
}
