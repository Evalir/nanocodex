use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::num::NonZeroU64;
use std::sync::Arc;

use nanocode_durability_core::{
    Migration, Settle, Sql, SqlAccess, SqlDialect, SqlParam, SqlQuery, SqlSink, StoreError,
    StoreFuture, migrate_format,
};
use nanocode_sync::{Atom, Notify, OrdMap, OrdSet, Vector};

use crate::formats::SHARD_FAMILY;
use crate::sim::{self, Mutation};
use crate::sql::{Rows, invalid, present, signed, unsigned};
use crate::sqlite::{blob, int};
use crate::store::{
    ChunkKey, ChunkSink, GateError, GateStore, Head, LiveSink, Session, Tip, check,
};
use crate::wire::{Encoded, Hash, Kind, pack_chunks, put_var, take_var, unpack_chunks};

const SCHEMA: &[&str] = &[
    "CREATE TABLE IF NOT EXISTS mws_shard (id INTEGER PRIMARY KEY, body BLOB NOT NULL, dir TEXT NOT NULL, tips BLOB)",
    "CREATE TABLE IF NOT EXISTS mws_shard_session (session INTEGER PRIMARY KEY, id TEXT NOT NULL)",
    "CREATE TABLE IF NOT EXISTS mws_shard_spill (row INTEGER NOT NULL, session INTEGER NOT NULL, piece INTEGER NOT NULL, body BLOB NOT NULL, PRIMARY KEY (row, session, piece)) WITHOUT ROWID",
    "CREATE TABLE IF NOT EXISTS mws_template (digest BLOB PRIMARY KEY, body BLOB NOT NULL) WITHOUT ROWID",
];

const MIGRATIONS: [Migration; 1] = [Migration {
    statements: [SCHEMA, &[]],
    adopt: None,
}];

macro_rules! walk {
    () => {
        "WITH RECURSIVE w(id) AS (SELECT CAST(?2 AS INTEGER) UNION ALL SELECT json_extract(s.dir, ?1 || '[0]') FROM w JOIN mws_shard s ON s.id = w.id WHERE json_extract(s.dir, ?1 || '[1]') > CAST(?3 AS INTEGER)) "
    };
}

const ENROL: &str = "INSERT INTO mws_shard_session (session, id) VALUES (CAST(?1 AS INTEGER), ?2) ON CONFLICT (session) DO NOTHING";

const SESSION: &str = "SELECT id FROM mws_shard_session WHERE session = CAST(?1 AS INTEGER)";

const LAST: &str = "SELECT CAST(coalesce(max(id), 0) AS TEXT) FROM mws_shard";

const FRAMES: &str = "SELECT CAST(s.id AS TEXT), j.key, CAST(json_extract(j.value, '$[1]') AS TEXT), CAST(json_extract(j.value, '$[2]') AS TEXT), CAST(json_extract(j.value, '$[3]') AS TEXT) FROM mws_shard s, json_each(s.dir) j WHERE s.id > (SELECT coalesce(max(id), 0) FROM mws_shard) - CAST(?1 AS INTEGER) ORDER BY s.id";

struct Statements {
    chunked: &'static str,
    flush: &'static str,
    indexed: &'static str,
    live: &'static str,
    put_template: &'static str,
    spill: &'static str,
    spilled: &'static str,
    template: &'static str,
    tips: &'static str,
    per_byte: u64,
}

const HEX: Statements = Statements {
    chunked: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), hex(substr(s.body, json_extract(s.dir, ?1 || '[6]'), json_extract(s.dir, ?1 || '[7]'))) FROM mws_shard s WHERE s.id IN (SELECT id FROM w) AND json_extract(s.dir, ?1 || '[6]') > 0 AND json_extract(s.dir, ?1 || '[1]') IN (SELECT value FROM json_each(?4)) ORDER BY s.id"
    ),
    flush: "INSERT INTO mws_shard (id, body, dir, tips) VALUES (CAST(?1 AS INTEGER), unhex(?2), ?3, nullif(unhex(?4), x''))",
    indexed: "SELECT hex(substr(s.body, json_extract(j.value, '$[1]'), json_extract(j.value, '$[2]'))) FROM json_each(?1) j JOIN mws_shard s ON s.id = json_extract(j.value, '$[0]') ORDER BY j.key",
    live: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), hex(substr(s.body, json_extract(s.dir, ?1 || '[4]'), json_extract(s.dir, ?1 || '[5]'))), CAST(s.id AS TEXT), CAST(json_extract(s.dir, ?1 || '[4]') AS TEXT), CAST(json_extract(s.dir, ?1 || '[5]') AS TEXT) FROM mws_shard s WHERE s.id IN (SELECT id FROM w) ORDER BY s.id"
    ),
    put_template: "INSERT INTO mws_template (digest, body) VALUES (unhex(?1), unhex(?2)) ON CONFLICT (digest) DO NOTHING",
    spill: "INSERT INTO mws_shard_spill (row, session, piece, body) VALUES (CAST(?1 AS INTEGER), CAST(?2 AS INTEGER), CAST(?3 AS INTEGER), unhex(?4))",
    spilled: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), hex(p.body) FROM mws_shard s JOIN mws_shard_spill p ON p.row = s.id AND p.session = CAST(?5 AS INTEGER) WHERE s.id IN (SELECT id FROM w) AND json_extract(s.dir, ?1 || '[6]') = 0 AND json_extract(s.dir, ?1 || '[1]') IN (SELECT value FROM json_each(?4)) ORDER BY s.id, p.piece"
    ),
    template: "SELECT hex(body) FROM mws_template WHERE digest = unhex(?1)",
    tips: "SELECT CAST(id AS TEXT), hex(tips) FROM mws_shard WHERE id > (SELECT coalesce(max(id), 0) FROM mws_shard) - CAST(?1 AS INTEGER) AND tips IS NOT NULL ORDER BY id DESC LIMIT 1",
    per_byte: HEX_DIGITS,
};

const RAW: Statements = Statements {
    chunked: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), substr(s.body, json_extract(s.dir, ?1 || '[6]'), json_extract(s.dir, ?1 || '[7]')) FROM mws_shard s WHERE s.id IN (SELECT id FROM w) AND json_extract(s.dir, ?1 || '[6]') > 0 AND json_extract(s.dir, ?1 || '[1]') IN (SELECT value FROM json_each(?4)) ORDER BY s.id"
    ),
    flush: "INSERT INTO mws_shard (id, body, dir, tips) VALUES (CAST(?1 AS INTEGER), ?2, ?3, nullif(?4, x''))",
    indexed: "SELECT substr(s.body, json_extract(j.value, '$[1]'), json_extract(j.value, '$[2]')) FROM json_each(?1) j JOIN mws_shard s ON s.id = json_extract(j.value, '$[0]') ORDER BY j.key",
    live: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), substr(s.body, json_extract(s.dir, ?1 || '[4]'), json_extract(s.dir, ?1 || '[5]')), CAST(s.id AS TEXT), CAST(json_extract(s.dir, ?1 || '[4]') AS TEXT), CAST(json_extract(s.dir, ?1 || '[5]') AS TEXT) FROM mws_shard s WHERE s.id IN (SELECT id FROM w) ORDER BY s.id"
    ),
    put_template: "INSERT INTO mws_template (digest, body) VALUES (?1, ?2) ON CONFLICT (digest) DO NOTHING",
    spill: "INSERT INTO mws_shard_spill (row, session, piece, body) VALUES (CAST(?1 AS INTEGER), CAST(?2 AS INTEGER), CAST(?3 AS INTEGER), ?4)",
    spilled: concat!(
        walk!(),
        "SELECT CAST(json_extract(s.dir, ?1 || '[1]') AS TEXT), p.body FROM mws_shard s JOIN mws_shard_spill p ON p.row = s.id AND p.session = CAST(?5 AS INTEGER) WHERE s.id IN (SELECT id FROM w) AND json_extract(s.dir, ?1 || '[6]') = 0 AND json_extract(s.dir, ?1 || '[1]') IN (SELECT value FROM json_each(?4)) ORDER BY s.id, p.piece"
    ),
    template: "SELECT body FROM mws_template WHERE digest = ?1",
    tips: "SELECT CAST(id AS TEXT), tips FROM mws_shard WHERE id > (SELECT coalesce(max(id), 0) FROM mws_shard) - CAST(?1 AS INTEGER) AND tips IS NOT NULL ORDER BY id DESC LIMIT 1",
    per_byte: 1,
};

const EPOCH: u64 = 1;

const HEX_DIGITS: u64 = 2;

const WORD_BYTES: usize = size_of::<u64>();

const I64_TEXT_MAX: usize = "-9223372036854775808".len();

const DIR_FIELDS: usize = 8;

const DIR_ENTRY_MAX: usize =
    I64_TEXT_MAX + "\"\":[]".len() + DIR_FIELDS * I64_TEXT_MAX + (DIR_FIELDS - 1) + ",".len();

const ROW_FIXED_MAX: usize = I64_TEXT_MAX + "{}".len();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ShardPolicy {
    pub tips_every: NonZeroU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Flushed {
    pub bytes: u64,
    pub frames: u64,
    pub rows: u64,
    pub spilled: u64,
    pub tips: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct AgentTip {
    check: u64,
    last: u64,
    root: u64,
    row: u64,
}

impl AgentTip {
    const fn head(self) -> Head {
        Head {
            epoch: EPOCH,
            last: self.last,
            root: self.root,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Spot {
    len: u64,
    off: u64,
    row: u64,
}

#[derive(Clone)]
struct Frame {
    check: u64,
    chunks: Arc<[u8]>,
    gate: Arc<[u8]>,
    root: u64,
    seq: u64,
    spilled: bool,
}

#[derive(Clone, Default)]
struct Warm {
    flushing: bool,
    flying: OrdSet<u64>,
    index: OrdMap<u64, Vector<Spot>>,
    last_row: u64,
    pending: OrdMap<u64, Frame>,
    tips: OrdMap<u64, AgentTip>,
    tips_row: u64,
}

#[derive(Clone)]
enum Loaded {
    Cold(u64),
    Warm(Warm),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Landed,
    Lost,
}

#[derive(Clone)]
struct State {
    batch: u64,
    generation: u64,
    loaded: Loaded,
    outcomes: OrdMap<u64, Outcome>,
    waiters: OrdMap<u64, u64>,
}

struct Row {
    body: Vec<u8>,
    dir: String,
    id: u64,
    spills: Vec<(u64, Arc<[u8]>)>,
    tips: Vec<u8>,
}

struct Built {
    flushed: Flushed,
    last_row: u64,
    rows: Vec<Row>,
    spots: Vec<(u64, Spot, bool)>,
    tips: OrdMap<u64, AgentTip>,
    tips_row: u64,
}

pub struct ShardGates<H: ?Sized> {
    flushed: Notify,
    host: Arc<H>,
    policy: ShardPolicy,
    rows: Rows,
    state: Atom<State>,
}

fn path(key: u64) -> String {
    format!("$.\"{}\"", signed(key))
}

fn digits(value: u64) -> u64 {
    value.to_string().len() as u64
}

fn encode_tips(tips: &OrdMap<u64, AgentTip>) -> Vec<u8> {
    let mut out = Vec::new();
    put_var(&mut out, tips.len() as u64);
    for (key, tip) in tips.iter() {
        out.extend_from_slice(&key.to_le_bytes());
        put_var(&mut out, tip.last);
        put_var(&mut out, tip.root);
        put_var(&mut out, tip.row);
        out.extend_from_slice(&tip.check.to_le_bytes());
    }
    out
}

fn word(bytes: &[u8], at: &mut usize) -> Option<u64> {
    let end = at.checked_add(WORD_BYTES)?;
    let word = <[u8; WORD_BYTES]>::try_from(bytes.get(*at..end)?).ok()?;
    *at = end;
    Some(u64::from_le_bytes(word))
}

fn decode_tips(bytes: &[u8]) -> Result<OrdMap<u64, AgentTip>, StoreError> {
    let truncated = || invalid("a shard tips cell is truncated");
    let mut at = 0;
    let count = take_var(bytes, &mut at).ok_or_else(truncated)?;
    let mut tips = OrdMap::default();
    for _ in 0..count {
        let key = word(bytes, &mut at).ok_or_else(truncated)?;
        let last = take_var(bytes, &mut at).ok_or_else(truncated)?;
        let root = take_var(bytes, &mut at).ok_or_else(truncated)?;
        let row = take_var(bytes, &mut at).ok_or_else(truncated)?;
        let check = word(bytes, &mut at).ok_or_else(truncated)?;
        tips.insert(
            key,
            AgentTip {
                check,
                last,
                root,
                row,
            },
        );
    }
    if at != bytes.len() {
        return Err(invalid(format!(
            "{} bytes follow a shard tips cell",
            bytes.len() - at
        )));
    }
    Ok(tips)
}

impl Row {
    fn open(id: u64, tips: &OrdMap<u64, AgentTip>, tips_row: &mut u64, every: u64) -> Self {
        let due = id - *tips_row >= every;
        if due {
            *tips_row = id;
        }
        Self {
            body: Vec::new(),
            dir: String::new(),
            id,
            spills: Vec::new(),
            tips: if due { encode_tips(tips) } else { Vec::new() },
        }
    }

    const fn is_empty(&self) -> bool {
        self.dir.is_empty() && self.tips.is_empty()
    }

    const fn bound(&self, per_byte: u64) -> u64 {
        per_byte * (self.body.len() + self.tips.len()) as u64
            + self.dir.len() as u64
            + ROW_FIXED_MAX as u64
    }

    fn entry(&self, key: u64, frame: &Frame, prev: u64) -> String {
        let off = self.body.len() + 1;
        let len = frame.gate.len();
        let (coff, clen) = match (frame.spilled, frame.chunks.len()) {
            (_, 0) => (0, 0),
            (true, clen) => (0, clen),
            (false, clen) => (off + len, clen),
        };
        let separator = if self.dir.is_empty() { "" } else { "," };
        format!(
            "{separator}\"{}\":[{prev},{},{},{},{off},{len},{coff},{clen}]",
            signed(key),
            frame.seq,
            frame.root,
            signed(frame.check)
        )
    }

    fn place(
        &mut self,
        key: u64,
        frame: &Frame,
        entry: &str,
        tips: &mut OrdMap<u64, AgentTip>,
    ) -> Spot {
        let spot = Spot {
            len: frame.gate.len() as u64,
            off: self.body.len() as u64 + 1,
            row: self.id,
        };
        self.body.extend_from_slice(&frame.gate);
        if frame.spilled {
            self.spills.push((key, Arc::clone(&frame.chunks)));
        } else {
            self.body.extend_from_slice(&frame.chunks);
        }
        self.dir.push_str(entry);
        tips.insert(
            key,
            AgentTip {
                check: frame.check,
                last: frame.seq,
                root: frame.root,
                row: self.id,
            },
        );
        spot
    }

    fn dir(&self) -> String {
        format!("{{{}}}", self.dir)
    }
}

impl<H: Sql + ?Sized> ShardGates<H> {
    pub async fn open(host: Arc<H>, policy: ShardPolicy) -> Result<Self, StoreError> {
        if host.dialect() != SqlDialect::Sqlite {
            return Err(invalid("a gate shard runs only on SQLite"));
        }
        migrate_format(host.as_ref(), SHARD_FAMILY, &MIGRATIONS).await?;
        let rows = if host.binary_rows() {
            Rows::Binary
        } else {
            Rows::Text
        };
        Ok(Self {
            flushed: Notify::new(),
            host,
            policy,
            rows,
            state: Atom::new(State {
                batch: 0,
                generation: 0,
                loaded: Loaded::Cold(0),
                outcomes: OrdMap::default(),
                waiters: OrdMap::default(),
            }),
        })
    }

    #[must_use]
    pub fn waiting(&self) -> u64 {
        self.state.read(|state| match &state.loaded {
            Loaded::Warm(warm) => warm.pending.len() as u64,
            Loaded::Cold(_) => 0,
        })
    }

    const fn statements(&self) -> &'static Statements {
        match self.rows {
            Rows::Text => &HEX,
            Rows::Binary => &RAW,
        }
    }

    async fn stream(
        &self,
        access: SqlAccess,
        operation: &'static str,
        statements: &[SqlQuery<'_>],
        sink: &mut dyn SqlSink,
    ) -> Result<(), StoreError> {
        self.host
            .stream(access, Settle::Durable, operation, statements, sink)
            .await
    }

    async fn load(&self) -> Result<Warm, StoreError> {
        let every = self.policy.tips_every.get();
        let window = signed(every);
        let statements = [
            SqlQuery {
                sql: LAST,
                params: Vec::new(),
            },
            SqlQuery {
                sql: self.statements().tips,
                params: vec![SqlParam::Int(window)],
            },
            SqlQuery {
                sql: FRAMES,
                params: vec![SqlParam::Int(window)],
            },
        ];
        let rows = self.rows;
        let mut last = None;
        let mut tipped = None;
        let mut frames = Vec::new();
        let mut sink = |statement: usize, columns: &[Option<&[u8]>]| {
            match statement {
                0 => last = Some(unsigned(int(columns, 0)?)),
                1 => {
                    tipped = Some((
                        unsigned(int(columns, 0)?),
                        decode_tips(&blob(rows, columns, 1)?)?,
                    ));
                }
                _ => {
                    let row = unsigned(int(columns, 0)?);
                    let key = unsigned(int(columns, 1)?);
                    frames.push((
                        key,
                        AgentTip {
                            check: unsigned(int(columns, 4)?),
                            last: unsigned(int(columns, 2)?),
                            root: unsigned(int(columns, 3)?),
                            row,
                        },
                    ));
                }
            }
            Ok(())
        };
        self.stream(SqlAccess::Read, "mws_shard_load", &statements, &mut sink)
            .await?;
        let last_row = last.ok_or_else(|| invalid("mws_shard_load answered no last row"))?;
        let (tips_row, mut tips) = match tipped {
            Some(tipped) => tipped,
            None if last_row < every => (0, OrdMap::default()),
            None => {
                return Err(invalid(format!(
                    "the shard holds no tips within its last {every} rows of {last_row}"
                )));
            }
        };
        for (key, tip) in frames {
            if tip.row >= tips_row {
                tips.insert(key, tip);
            }
        }
        Ok(Warm {
            last_row,
            tips,
            tips_row,
            ..Warm::default()
        })
    }

    async fn warm(&self) -> Result<(), StoreError> {
        loop {
            let cold = self.state.read(|state| match state.loaded {
                Loaded::Warm(_) => None,
                Loaded::Cold(generation) => Some(generation),
            });
            let Some(generation) = cold else {
                return Ok(());
            };
            let warm = self.load().await?;
            self.state.update(|state| {
                if matches!(state.loaded, Loaded::Cold(at) if at == generation) {
                    state.loaded = Loaded::Warm(warm.clone());
                }
            });
        }
    }

    async fn durable(&self, key: u64) -> Result<Option<AgentTip>, StoreError> {
        loop {
            self.warm().await?;
            let read = self.state.read(|state| match &state.loaded {
                Loaded::Warm(warm) => Some(warm.tips.get(&key).copied()),
                Loaded::Cold(_) => None,
            });
            if let Some(tip) = read {
                return Ok(tip);
            }
        }
    }

    async fn owner(&self, session: &Session) -> Result<Option<String>, StoreError> {
        let mut owner = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            owner = Some(
                std::str::from_utf8(present(columns, 0)?)
                    .map_err(|_| invalid("a session id is not UTF-8"))?
                    .to_owned(),
            );
            Ok(())
        };
        let statements = [SqlQuery {
            sql: SESSION,
            params: vec![SqlParam::Int(signed(session.key()))],
        }];
        self.stream(SqlAccess::Read, "mws_shard_session", &statements, &mut sink)
            .await?;
        Ok(owner)
    }

    fn collides(session: &Session) -> StoreError {
        StoreError::NotCommitted(format!(
            "session {} shares its key with another session",
            session.id()
        ))
    }

    async fn claim_now(&self, session: &Session) -> Result<Head, StoreError> {
        let key = signed(session.key());
        let statements = [
            SqlQuery {
                sql: ENROL,
                params: vec![SqlParam::Int(key), SqlParam::Text(session.id())],
            },
            SqlQuery {
                sql: SESSION,
                params: vec![SqlParam::Int(key)],
            },
        ];
        let mut owner = None;
        let mut sink = |statement: usize, columns: &[Option<&[u8]>]| {
            if statement == 1 {
                owner = Some(
                    std::str::from_utf8(present(columns, 0)?)
                        .map_err(|_| invalid("a session id is not UTF-8"))?
                        .to_owned(),
                );
            }
            Ok(())
        };
        self.stream(SqlAccess::Write, "mws_shard_claim", &statements, &mut sink)
            .await?;
        if owner.as_deref() != Some(session.id()) {
            return Err(Self::collides(session));
        }
        Ok(self
            .durable(session.key())
            .await?
            .unwrap_or_default()
            .head())
    }

    async fn tip_now(&self, session: &Session) -> Result<Option<Tip>, StoreError> {
        if let Some(tip) = self.durable(session.key()).await? {
            return Ok(Some(Tip {
                head: tip.head(),
                check: Some(tip.check),
            }));
        }
        match self.owner(session).await? {
            None => Ok(None),
            Some(owner) if owner == session.id() => Ok(Some(Tip {
                head: AgentTip::default().head(),
                check: None,
            })),
            Some(_) => Err(Self::collides(session)),
        }
    }

    async fn fenced(&self, session: &Session) -> GateError {
        match self.tip_now(session).await {
            Ok(Some(tip)) => GateError::Fenced { head: tip.head },
            Ok(None) => GateError::Backend(StoreError::NotCommitted(
                "the session was never claimed".to_owned(),
            )),
            Err(error) => GateError::Backend(error),
        }
    }

    fn spills(&self, gate: usize, chunks: usize) -> Result<bool, StoreError> {
        let Some(limit) = self.host.row_bytes_max() else {
            return Ok(false);
        };
        let per_byte = self.statements().per_byte;
        let fixed = (ROW_FIXED_MAX + DIR_ENTRY_MAX) as u64;
        if fixed + per_byte * gate as u64 > limit {
            return Err(invalid(format!(
                "a gate of {gate} bytes exceeds the host's {limit}-byte row limit"
            )));
        }
        Ok(fixed + per_byte * (gate + chunks) as u64 > limit)
    }

    async fn append_now(
        &self,
        session: &Session,
        head: Head,
        gate: &Encoded,
    ) -> Result<Head, GateError> {
        let key = session.key();
        let seq = gate.header.seq;
        if gate.header.epoch != head.epoch || head.epoch != EPOCH || seq != head.next() {
            return Err(self.fenced(session).await);
        }
        let chunks = pack_chunks(&gate.chunks);
        let spilled = self
            .spills(gate.bytes.len(), chunks.len())
            .map_err(GateError::Backend)?;
        let gate_bytes: Arc<[u8]> = Arc::from(gate.bytes.as_slice());
        let chunks: Arc<[u8]> = Arc::from(chunks);
        let check = check(&gate.bytes)
            .ok_or_else(|| GateError::Backend(invalid("a gate is shorter than its check")))?;
        let acked = sim::mutated(Mutation::ShardAcksBeforeFlush);
        let batch = loop {
            self.warm().await.map_err(GateError::Backend)?;
            let queued = self.state.modify(|state| {
                let batch = state.batch;
                let Loaded::Warm(warm) = &mut state.loaded else {
                    return Err(None);
                };
                let tip = warm.tips.get(&key).copied().unwrap_or_default();
                if warm.pending.contains_key(&key)
                    || warm.flying.contains(&key)
                    || tip.last != head.last
                {
                    return Err(Some(tip.head()));
                }
                let root = if gate.header.kind == Kind::Compaction {
                    seq
                } else {
                    tip.root
                };
                warm.pending.insert(
                    key,
                    Frame {
                        check,
                        chunks: Arc::clone(&chunks),
                        gate: Arc::clone(&gate_bytes),
                        root,
                        seq,
                        spilled,
                    },
                );
                if !acked {
                    let waiting = state.waiters.get(&batch).copied().unwrap_or_default();
                    state.waiters.insert(batch, waiting + 1);
                }
                Ok(batch)
            });
            match queued {
                Ok(batch) => break batch,
                Err(Some(head)) => return Err(GateError::Fenced { head }),
                Err(None) => {}
            }
        };
        let next = head.after(gate.header.kind, seq);
        if acked {
            return Ok(next);
        }
        loop {
            let notified = self.flushed.notified();
            let outcome = self.state.modify(|state| {
                let outcome = *state.outcomes.get(&batch).ok_or(())?;
                let left = state.waiters.get(&batch).copied().unwrap_or_default();
                if left <= 1 {
                    state.waiters.remove(&batch);
                    state.outcomes.remove(&batch);
                } else {
                    state.waiters.insert(batch, left - 1);
                }
                Ok(outcome)
            });
            match outcome {
                Ok(Outcome::Landed) => return Ok(next),
                Ok(Outcome::Lost) => return Err(GateError::Uncertain),
                Err(()) => notified.await,
            }
        }
    }

    fn build(&self, frames: &OrdMap<u64, Frame>, warm: &Warm) -> Result<Built, StoreError> {
        let limit = self.host.row_bytes_max();
        let per_byte = self.statements().per_byte;
        let every = self.policy.tips_every.get();
        let fits =
            |row: &Row, extra: u64| limit.is_none_or(|limit| row.bound(per_byte) + extra <= limit);
        let mut tips = warm.tips.clone();
        let mut tips_row = warm.tips_row;
        let mut rows = Vec::new();
        let mut spots = Vec::with_capacity(frames.len());
        let mut row = Row::open(warm.last_row + 1, &tips, &mut tips_row, every);
        for (key, frame) in frames.iter() {
            let entry = loop {
                if !fits(&row, 0) {
                    return Err(invalid(format!(
                        "the shard's tips of {} sessions exceed the host's row limit",
                        tips.len()
                    )));
                }
                let prev = tips.get(key).map_or(0, |tip| tip.row);
                let entry = row.entry(*key, frame, prev);
                let bytes = frame.gate.len() + if frame.spilled { 0 } else { frame.chunks.len() };
                let split = sim::mutated(Mutation::ShardRowPerFrame) && !row.dir.is_empty();
                if row.is_empty()
                    || (!split && fits(&row, per_byte * bytes as u64 + entry.len() as u64))
                {
                    break entry;
                }
                let id = row.id + 1;
                rows.push(row);
                row = Row::open(id, &tips, &mut tips_row, every);
            };
            let spot = row.place(*key, frame, &entry, &mut tips);
            spots.push((*key, spot, frame.root == frame.seq));
        }
        rows.push(row);
        let mut flushed = Flushed {
            frames: frames.len() as u64,
            rows: rows.len() as u64,
            ..Flushed::default()
        };
        for row in &rows {
            flushed.bytes += (row.body.len() + row.dir.len() + row.tips.len()) as u64;
            flushed.tips += u64::from(!row.tips.is_empty());
        }
        Ok(Built {
            flushed,
            last_row: rows.last().map_or(warm.last_row, |row| row.id),
            rows,
            spots,
            tips,
            tips_row,
        })
    }

    fn piece_room(&self, row: u64, key: u64) -> Result<usize, StoreError> {
        let limit = self
            .host
            .row_bytes_max()
            .ok_or_else(|| invalid("a chunk spills without a host row limit"))?;
        let fixed = digits(row) + I64_TEXT_MAX as u64 * 2 + digits(key);
        limit
            .checked_sub(fixed)
            .map(|room| room / self.statements().per_byte)
            .and_then(|room| usize::try_from(room).ok())
            .filter(|&room| room > 0)
            .ok_or_else(|| {
                invalid(format!(
                    "the host's {limit}-byte row limit leaves no room for a chunk piece"
                ))
            })
    }

    async fn write(&self, built: &mut Built) -> Result<(), StoreError> {
        let sql = self.statements();
        let dirs: Vec<String> = built.rows.iter().map(Row::dir).collect();
        let mut pieces = Vec::new();
        for row in &built.rows {
            for (key, chunks) in &row.spills {
                let room = self.piece_room(row.id, *key)?;
                for (piece, bytes) in chunks.chunks(room).enumerate() {
                    pieces.push((row.id, *key, piece as u64, bytes));
                }
            }
        }
        built.flushed.spilled = pieces.len() as u64;
        let mut statements = Vec::with_capacity(built.rows.len() + pieces.len());
        for (row, dir) in built.rows.iter().zip(&dirs) {
            statements.push(SqlQuery {
                sql: sql.flush,
                params: vec![
                    SqlParam::Int(signed(row.id)),
                    SqlParam::Bytes(&row.body),
                    SqlParam::Text(dir),
                    SqlParam::Bytes(&row.tips),
                ],
            });
        }
        for (row, key, piece, bytes) in &pieces {
            statements.push(SqlQuery {
                sql: sql.spill,
                params: vec![
                    SqlParam::Int(signed(*row)),
                    SqlParam::Int(signed(*key)),
                    SqlParam::Int(signed(*piece)),
                    SqlParam::Bytes(bytes),
                ],
            });
        }
        let mut sink = |_: usize, _: &[Option<&[u8]>]| Ok(());
        self.stream(SqlAccess::Write, "mws_shard_flush", &statements, &mut sink)
            .await
    }

    pub async fn flush(&self) -> Result<Flushed, StoreError> {
        let taken = self.state.modify(|state| {
            let batch = state.batch;
            let Loaded::Warm(warm) = &mut state.loaded else {
                return Err(());
            };
            if warm.flushing || warm.pending.is_empty() {
                return Err(());
            }
            let frames = std::mem::take(&mut warm.pending);
            warm.flying = frames.keys().copied().collect();
            warm.flushing = true;
            let snapshot = warm.clone();
            state.batch += 1;
            Ok((batch, frames, snapshot))
        });
        let Ok((batch, frames, warm)) = taken else {
            return Ok(Flushed::default());
        };
        let written = match self.build(&frames, &warm) {
            Ok(mut built) => self.write(&mut built).await.map(|()| built),
            Err(error) => Err(error),
        };
        self.state.update(|state| {
            let outcome = if written.is_ok() {
                Outcome::Landed
            } else {
                Outcome::Lost
            };
            if state.waiters.contains_key(&batch) {
                state.outcomes.insert(batch, outcome);
            }
            match (&written, &mut state.loaded) {
                (Ok(built), Loaded::Warm(warm)) => {
                    let stale = sim::mutated(Mutation::ShardIndexStale);
                    for (key, spot, root) in &built.spots {
                        if let Some(spots) = warm.index.get(key) {
                            let mut spots = if *root && !stale {
                                Vector::new()
                            } else {
                                spots.clone()
                            };
                            spots.push_back(*spot);
                            warm.index.insert(*key, spots);
                        }
                    }
                    warm.flushing = false;
                    warm.flying = OrdSet::default();
                    warm.last_row = built.last_row;
                    warm.tips = built.tips.clone();
                    warm.tips_row = built.tips_row;
                }
                (Ok(_), Loaded::Cold(_)) => {}
                (Err(_), _) => {
                    let open = state.batch;
                    if state.waiters.contains_key(&open) {
                        state.outcomes.insert(open, Outcome::Lost);
                    }
                    state.batch += 1;
                    state.generation += 1;
                    state.loaded = Loaded::Cold(state.generation);
                }
            }
        });
        self.flushed.notify_waiters();
        written.map(|built| built.flushed)
    }

    async fn live_now(
        &self,
        session: &Session,
        sink: &mut dyn LiveSink,
    ) -> Result<Head, StoreError> {
        let Some(tip) = self.durable(session.key()).await? else {
            return match self.owner(session).await? {
                Some(owner) if owner == session.id() => {
                    let head = AgentTip::default().head();
                    sink.head(head)?;
                    Ok(head)
                }
                Some(_) => Err(Self::collides(session)),
                None => Err(StoreError::NotCommitted(
                    "the session was never claimed".to_owned(),
                )),
            };
        };
        let head = tip.head();
        sink.head(head)?;
        let first = head.first();
        let live = head.last + 1 - first;
        let indexed = self.state.read(|state| match &state.loaded {
            Loaded::Warm(warm) => warm.index.get(&session.key()).cloned(),
            Loaded::Cold(_) => None,
        });
        let rows = self.rows;
        if let Some(spots) = indexed
            .filter(|spots| spots.len() as u64 == live || sim::mutated(Mutation::ShardIndexStale))
        {
            let mut list = String::from("[");
            for (at, spot) in spots.iter().enumerate() {
                if at > 0 {
                    list.push(',');
                }
                let _ = write!(list, "[{},{},{}]", spot.row, spot.off, spot.len);
            }
            list.push(']');
            let statements = [SqlQuery {
                sql: self.statements().indexed,
                params: vec![SqlParam::Text(&list)],
            }];
            let mut seq = head.last + 1 - spots.len() as u64;
            let mut gates = |_: usize, columns: &[Option<&[u8]>]| {
                sink.gate(seq, &blob(rows, columns, 0)?)?;
                seq += 1;
                Ok(())
            };
            self.stream(SqlAccess::Read, "mws_shard_live", &statements, &mut gates)
                .await?;
            if seq != head.last + 1 {
                return Err(invalid(format!(
                    "the indexed live gates end at {} below the head's {}",
                    seq - 1,
                    head.last
                )));
            }
            return Ok(head);
        }
        let key = path(session.key());
        let statements = [SqlQuery {
            sql: self.statements().live,
            params: vec![
                SqlParam::Text(&key),
                SqlParam::Int(signed(tip.row)),
                SqlParam::Int(signed(first)),
            ],
        }];
        let mut expected = first;
        let mut spots = Vector::new();
        let mut gates = |_: usize, columns: &[Option<&[u8]>]| {
            let seq = unsigned(int(columns, 0)?);
            if seq != expected {
                return Err(invalid(format!(
                    "the live gates skip from {expected} to {seq}"
                )));
            }
            sink.gate(seq, &blob(rows, columns, 1)?)?;
            spots.push_back(Spot {
                len: unsigned(int(columns, 4)?),
                off: unsigned(int(columns, 3)?),
                row: unsigned(int(columns, 2)?),
            });
            expected += 1;
            Ok(())
        };
        self.stream(SqlAccess::Read, "mws_shard_live", &statements, &mut gates)
            .await?;
        if expected != head.last + 1 {
            return Err(invalid(format!(
                "the live gates end at {} below the head's {}",
                expected - 1,
                head.last
            )));
        }
        let key = session.key();
        self.state.update(|state| {
            if let Loaded::Warm(warm) = &mut state.loaded
                && warm.tips.get(&key).is_some_and(|now| now.last == head.last)
            {
                warm.index.insert(key, spots.clone());
            }
        });
        Ok(head)
    }

    async fn chunks_now(
        &self,
        session: &Session,
        keys: &[ChunkKey],
        sink: &mut dyn ChunkSink,
    ) -> Result<(), StoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let tip = self
            .durable(session.key())
            .await?
            .ok_or_else(|| StoreError::NotCommitted("a chunk row is missing".to_owned()))?;
        let mut seqs: Vec<u64> = keys.iter().map(|chunk| chunk.seq).collect();
        seqs.sort_unstable();
        seqs.dedup();
        let mut list = String::from("[");
        for (at, seq) in seqs.iter().enumerate() {
            if at > 0 {
                list.push(',');
            }
            let _ = write!(list, "{seq}");
        }
        list.push(']');
        let key = path(session.key());
        let sql = self.statements();
        let params = || {
            vec![
                SqlParam::Text(&key),
                SqlParam::Int(signed(tip.row)),
                SqlParam::Int(signed(tip.head().first())),
                SqlParam::Text(&list),
            ]
        };
        let mut spilled = params();
        spilled.push(SqlParam::Int(signed(session.key())));
        let statements = [
            SqlQuery {
                sql: sql.chunked,
                params: params(),
            },
            SqlQuery {
                sql: sql.spilled,
                params: spilled,
            },
        ];
        let rows = self.rows;
        let mut packed: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        let mut collect = |_: usize, columns: &[Option<&[u8]>]| {
            let seq = unsigned(int(columns, 0)?);
            packed
                .entry(seq)
                .or_default()
                .extend_from_slice(&blob(rows, columns, 1)?);
            Ok(())
        };
        self.stream(
            SqlAccess::Read,
            "mws_shard_chunks",
            &statements,
            &mut collect,
        )
        .await?;
        let mut framed: BTreeMap<u64, Vec<(Hash, &[u8])>> = BTreeMap::new();
        for (seq, bytes) in &packed {
            framed.insert(
                *seq,
                unpack_chunks(bytes).map_err(|error| invalid(error.to_string()))?,
            );
        }
        for chunk in keys {
            let (hash, body) = framed
                .get(&chunk.seq)
                .and_then(|frames| frames.get(usize::try_from(chunk.ord).ok()?))
                .ok_or_else(|| StoreError::NotCommitted("a chunk row is missing".to_owned()))?;
            if *hash != chunk.hash {
                return Err(invalid("a chunk row holds another hash"));
            }
            sink.chunk(*chunk, body)?;
        }
        Ok(())
    }

    async fn template_now(&self, digest: &Hash) -> Result<Option<Vec<u8>>, StoreError> {
        let rows = self.rows;
        let mut body = None;
        let mut sink = |_: usize, columns: &[Option<&[u8]>]| {
            if body.is_some() {
                return Err(invalid("mws_template answered more than one row"));
            }
            body = Some(blob(rows, columns, 0)?.into_owned());
            Ok(())
        };
        let statements = [SqlQuery {
            sql: self.statements().template,
            params: vec![SqlParam::Bytes(digest)],
        }];
        self.stream(SqlAccess::Read, "mws_template", &statements, &mut sink)
            .await?;
        Ok(body)
    }

    async fn put_template_now(&self, digest: &Hash, body: &[u8]) -> Result<(), StoreError> {
        let mut sink = |_: usize, _: &[Option<&[u8]>]| Ok(());
        let statements = [SqlQuery {
            sql: self.statements().put_template,
            params: vec![SqlParam::Bytes(digest), SqlParam::Bytes(body)],
        }];
        self.stream(SqlAccess::Write, "mws_put_template", &statements, &mut sink)
            .await
    }
}

impl<H: Sql + ?Sized> GateStore for ShardGates<H> {
    fn claim<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.claim_now(session))
    }

    fn tip<'a>(&'a self, session: &'a Session) -> StoreFuture<'a, Result<Option<Tip>, StoreError>> {
        Box::pin(self.tip_now(session))
    }

    fn append<'a>(
        &'a self,
        session: &'a Session,
        head: Head,
        gate: &'a Encoded,
    ) -> StoreFuture<'a, Result<Head, GateError>> {
        Box::pin(self.append_now(session, head, gate))
    }

    fn live<'a>(
        &'a self,
        session: &'a Session,
        sink: &'a mut dyn LiveSink,
    ) -> StoreFuture<'a, Result<Head, StoreError>> {
        Box::pin(self.live_now(session, sink))
    }

    fn chunks<'a>(
        &'a self,
        session: &'a Session,
        keys: &'a [ChunkKey],
        sink: &'a mut dyn ChunkSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.chunks_now(session, keys, sink))
    }

    fn template<'a>(
        &'a self,
        digest: &'a Hash,
    ) -> StoreFuture<'a, Result<Option<Vec<u8>>, StoreError>> {
        Box::pin(self.template_now(digest))
    }

    fn put_template<'a>(
        &'a self,
        digest: &'a Hash,
        body: &'a [u8],
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(self.put_template_now(digest, body))
    }
}
