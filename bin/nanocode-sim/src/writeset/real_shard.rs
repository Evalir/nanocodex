use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU64;
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use nanocode_durability_core::{
    Settle, Sql, SqlAccess, SqlParam, SqlQuery, SqlRow, SqlSink, SqlStatement, StoreError,
    StoreFuture,
};
use nanocode_gatelog::{self as gatelog, GateStore};
use nanocode_sync::{OrdMap, Slot, block_on};

use super::{
    Invariant, Run,
    disk::{Disk, Key},
    real_core,
    record::HASH_BYTES,
    store::{Appended, Audit, Chunk, Crashed, Fault, Head, Ops, Request, Side, Store, StoreMeter},
    workload::Workload,
};
use crate::rng::Rng;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mutation {
    AcksBeforeFlush,
    RowPerFrame,
    IndexStale,
}

pub const ALL: [Mutation; 3] = [
    Mutation::AcksBeforeFlush,
    Mutation::RowPerFrame,
    Mutation::IndexStale,
];

pub const COVERAGE: &[&str] = &[
    "shard_batched",
    "shard_cold_load",
    "shard_tips_loaded",
    "shard_spilled",
    "shard_split",
    "shard_flush_lost",
    "shard_flush_landed_unacked",
    "shard_binary",
    "shard_text",
    "shard_peers_matched",
    "shard_index_read",
    "shard_outlived_agent",
];

impl Mutation {
    pub const fn name(self) -> &'static str {
        self.crate_mutation().name()
    }

    pub const fn target(self) -> Invariant {
        match self {
            Self::AcksBeforeFlush => Invariant::D1,
            Self::RowPerFrame => Invariant::D8,
            Self::IndexStale => Invariant::D1,
        }
    }

    const fn crate_mutation(self) -> gatelog::sim::Mutation {
        match self {
            Self::AcksBeforeFlush => gatelog::sim::Mutation::ShardAcksBeforeFlush,
            Self::RowPerFrame => gatelog::sim::Mutation::ShardRowPerFrame,
            Self::IndexStale => gatelog::sim::Mutation::ShardIndexStale,
        }
    }
}

const SESSION: &str = "write_set";
const LABEL: &str = "write_set_shard";
const PEERS: (u64, u64) = (1, 3);
const JOIN_ODDS: u64 = 2;
const SHARD_CRASH_ODDS: u64 = 2;
const FAULT_ODDS: u64 = 4;
const BINARY_ODDS: u64 = 2;
const TIPS_EVERY: (u64, u64) = (1, 6);
const DO_ROW_BYTES: u64 = 2 * 1024 * 1024;
const SMALL_ROW_BYTES: u64 = 96 * 1024;
const ROW_LIMITS: [u64; 2] = [DO_ROW_BYTES, SMALL_ROW_BYTES];
const PEER_GATE_BYTES: (u64, u64) = (16, 24 * 1024);
const PEER_ROOT_ODDS: u64 = 4;
const PEER_CHECK_ODDS: u64 = 2;
const ROW_FIXED_MAX: usize = "-9223372036854775808".len() + "{}".len();
const WAL: u8 = 1;
const DIR_FIELDS: usize = 8;

#[derive(Clone, Copy)]
enum Injected {
    Ops(Fault),
    Flush(Side),
}

const INJECTED: [Injected; 5] = [
    Injected::Ops(Fault::Uncertain(Side::Before)),
    Injected::Ops(Fault::Uncertain(Side::After)),
    Injected::Ops(Fault::Duplicate),
    Injected::Flush(Side::Before),
    Injected::Flush(Side::After),
];

#[derive(Clone)]
struct ShardRow {
    body: Arc<[u8]>,
    dir: Arc<[(i64, [i64; DIR_FIELDS])]>,
    tips: Option<Arc<[u8]>>,
}

#[derive(Clone, Default)]
struct Tables {
    formats: OrdMap<String, u64>,
    rows: OrdMap<u64, ShardRow>,
    sessions: OrdMap<i64, String>,
    spills: OrdMap<(u64, i64), Arc<[u8]>>,
    templates: OrdMap<Vec<u8>, Arc<[u8]>>,
}

enum Op {
    Format(String, u64),
    Session(i64, String),
    Row(u64, ShardRow),
    Spill(u64, i64, Vec<u8>),
    Template(Vec<u8>, Vec<u8>),
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(
        &u32::try_from(bytes.len())
            .expect("a sim value fits u32")
            .to_le_bytes(),
    );
    out.extend_from_slice(bytes);
}

fn take_bytes<'b>(bytes: &'b [u8], at: &mut usize) -> &'b [u8] {
    let len = u32::from_le_bytes(bytes[*at..*at + 4].try_into().expect("four bytes")) as usize;
    let value = &bytes[*at + 4..*at + 4 + len];
    *at += 4 + len;
    value
}

fn dir_text(dir: &[(i64, [i64; DIR_FIELDS])]) -> String {
    let entries: Vec<String> = dir
        .iter()
        .map(|(key, fields)| {
            let fields: Vec<String> = fields.iter().map(i64::to_string).collect();
            format!("\"{key}\":[{}]", fields.join(","))
        })
        .collect();
    format!("{{{}}}", entries.join(","))
}

fn parse_dir(text: &str) -> Vec<(i64, [i64; DIR_FIELDS])> {
    let inner = text
        .strip_prefix('{')
        .and_then(|text| text.strip_suffix('}'))
        .expect("a shard dir is a JSON object");
    if inner.is_empty() {
        return Vec::new();
    }
    inner
        .split("],")
        .map(|entry| {
            let entry = entry.strip_suffix(']').unwrap_or(entry);
            let (key, fields) = entry.split_once(":[").expect("a dir entry is key:[fields]");
            let key = key
                .strip_prefix('"')
                .and_then(|key| key.strip_suffix('"'))
                .expect("a dir key is quoted")
                .parse()
                .expect("a dir key is an integer");
            let fields: Vec<i64> = fields
                .split(',')
                .map(|field| field.parse().expect("a dir field is an integer"))
                .collect();
            (
                key,
                fields.try_into().expect("a dir entry has eight fields"),
            )
        })
        .collect()
}

impl Op {
    fn encode(&self, out: &mut Vec<u8>) {
        match self {
            Self::Format(component, version) => {
                out.push(0);
                put_bytes(out, component.as_bytes());
                out.extend_from_slice(&version.to_le_bytes());
            }
            Self::Session(key, id) => {
                out.push(1);
                out.extend_from_slice(&key.to_le_bytes());
                put_bytes(out, id.as_bytes());
            }
            Self::Row(id, row) => {
                out.push(2);
                out.extend_from_slice(&id.to_le_bytes());
                put_bytes(out, &row.body);
                put_bytes(out, dir_text(&row.dir).as_bytes());
                out.push(u8::from(row.tips.is_some()));
                put_bytes(out, row.tips.as_deref().unwrap_or_default());
            }
            Self::Spill(row, session, piece) => {
                out.push(3);
                out.extend_from_slice(&row.to_le_bytes());
                out.extend_from_slice(&session.to_le_bytes());
                put_bytes(out, piece);
            }
            Self::Template(digest, body) => {
                out.push(4);
                put_bytes(out, digest);
                put_bytes(out, body);
            }
        }
    }
}

impl Tables {
    fn apply(&mut self, op: Op) {
        match op {
            Op::Format(component, version) => {
                self.formats.insert(component, version);
            }
            Op::Session(key, id) => {
                if !self.sessions.contains_key(&key) {
                    self.sessions.insert(key, id);
                }
            }
            Op::Row(id, row) => {
                self.rows.insert(id, row);
            }
            Op::Spill(row, session, piece) => {
                let mut body = self
                    .spills
                    .get(&(row, session))
                    .map(|body| body.to_vec())
                    .unwrap_or_default();
                body.extend_from_slice(&piece);
                self.spills.insert((row, session), Arc::from(body));
            }
            Op::Template(digest, body) => {
                if !self.templates.contains_key(&digest) {
                    self.templates.insert(digest, Arc::from(body));
                }
            }
        }
    }

    fn replay(disk: &Disk) -> Self {
        let mut tables = Self::default();
        for (_, record) in disk.table(WAL, 0) {
            let mut at = 0;
            while at < record.len() {
                let tag = record[at];
                at += 1;
                let word = |at: &mut usize| {
                    let value =
                        u64::from_le_bytes(record[*at..*at + 8].try_into().expect("eight bytes"));
                    *at += 8;
                    value
                };
                let op = match tag {
                    0 => {
                        let component =
                            String::from_utf8(take_bytes(record, &mut at).to_vec()).expect("UTF-8");
                        Op::Format(component, word(&mut at))
                    }
                    1 => {
                        let key = word(&mut at).cast_signed();
                        Op::Session(
                            key,
                            String::from_utf8(take_bytes(record, &mut at).to_vec()).expect("UTF-8"),
                        )
                    }
                    2 => {
                        let id = word(&mut at);
                        let body = take_bytes(record, &mut at).to_vec();
                        let dir = parse_dir(
                            std::str::from_utf8(take_bytes(record, &mut at)).expect("UTF-8"),
                        );
                        let tipped = record[at] == 1;
                        at += 1;
                        let tips = take_bytes(record, &mut at).to_vec();
                        Op::Row(
                            id,
                            ShardRow {
                                body: Arc::from(body),
                                dir: Arc::from(dir),
                                tips: tipped.then(|| Arc::from(tips)),
                            },
                        )
                    }
                    3 => {
                        let row = word(&mut at);
                        let session = word(&mut at).cast_signed();
                        Op::Spill(row, session, take_bytes(record, &mut at).to_vec())
                    }
                    _ => {
                        let digest = take_bytes(record, &mut at).to_vec();
                        Op::Template(digest, take_bytes(record, &mut at).to_vec())
                    }
                };
                tables.apply(op);
            }
        }
        tables
    }

    fn walk(&self, key: i64, row: u64, first: i64) -> Vec<(u64, Option<[i64; DIR_FIELDS]>)> {
        let mut walked = Vec::new();
        let mut id = row;
        while let Some(found) = self.rows.get(&id) {
            let entry = found
                .dir
                .iter()
                .find(|(at, _)| *at == key)
                .map(|(_, fields)| *fields);
            walked.push((id, entry));
            match entry {
                Some(fields) if fields[1] > first => id = fields[0].cast_unsigned(),
                _ => break,
            }
        }
        walked.sort_by_key(|(id, _)| *id);
        walked.dedup_by_key(|(id, _)| *id);
        walked
    }
}

#[derive(Clone, Copy)]
enum Params<'p> {
    Text(&'p [&'p str]),
    Typed(&'p [SqlParam<'p>]),
}

fn unhex(text: &str) -> Vec<u8> {
    text.as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| {
            u8::from_str_radix(std::str::from_utf8(pair).expect("hex is ASCII"), 16).expect("hex")
        })
        .collect()
}

impl Params<'_> {
    fn int(self, at: usize) -> i64 {
        match self {
            Self::Text(params) => params[at].parse().expect("ShardGates sends integers"),
            Self::Typed(params) => match params[at] {
                SqlParam::Int(value) => value,
                other => panic!("ShardGates sent {other:?} for an integer"),
            },
        }
    }

    fn text(self, at: usize) -> String {
        match self {
            Self::Text(params) => params[at].to_owned(),
            Self::Typed(params) => match params[at] {
                SqlParam::Text(text) => text.to_owned(),
                other => panic!("ShardGates sent {other:?} for text"),
            },
        }
    }

    fn bytes(self, at: usize) -> Vec<u8> {
        match self {
            Self::Text(params) => unhex(params[at]),
            Self::Typed(params) => match params[at] {
                SqlParam::Bytes(bytes) => bytes.to_vec(),
                other => panic!("ShardGates sent {other:?} for bytes"),
            },
        }
    }
}

type Cells = Vec<Option<Vec<u8>>>;

#[derive(Default)]
struct Flush {
    rows: u64,
    pieces: u64,
    frames: u64,
    written: Vec<ShardRow>,
}

struct Home {
    disk: Disk,
    tables: Tables,
    fault: Option<Side>,
    binary: bool,
    flushes: Vec<Flush>,
    returned: u64,
    tips_loaded: u64,
    index_reads: u64,
}

impl Home {
    fn int(value: i64) -> Option<Vec<u8>> {
        Some(value.to_string().into_bytes())
    }

    fn blob(&self, bytes: &[u8]) -> Option<Vec<u8>> {
        Some(if self.binary {
            bytes.to_vec()
        } else {
            bytes
                .iter()
                .map(|byte| format!("{byte:02X}"))
                .collect::<String>()
                .into_bytes()
        })
    }

    fn statement(
        &self,
        next: &mut Tables,
        ops: &mut Vec<Op>,
        sql: &str,
        params: Params<'_>,
    ) -> Result<Vec<Cells>, StoreError> {
        let window = |next: &Tables, at: usize| {
            let last = next.rows.get_max().map_or(0, |(id, _)| *id).cast_signed();
            last - params.int(at)
        };
        if sql.contains("nanocode_formats") {
            if sql.starts_with("SELECT CAST(version AS TEXT)") {
                return Ok(next
                    .formats
                    .get(&params.text(0))
                    .map(|version| vec![Self::int(version.cast_signed())])
                    .into_iter()
                    .collect());
            }
            if sql.starts_with("INSERT INTO nanocode_formats") {
                let op = Op::Format(params.text(0), params.int(1).cast_unsigned());
                ops.push(Op::Format(params.text(0), params.int(1).cast_unsigned()));
                next.apply(op);
            }
            return Ok(Vec::new());
        }
        if sql.starts_with("CREATE TABLE") {
            return Ok(Vec::new());
        }
        if sql.starts_with("INSERT INTO mws_shard_session") {
            let key = params.int(0);
            if !next.sessions.contains_key(&key) {
                ops.push(Op::Session(key, params.text(1)));
                next.apply(Op::Session(key, params.text(1)));
            }
            return Ok(Vec::new());
        }
        if sql.starts_with("SELECT id FROM mws_shard_session") {
            return Ok(next
                .sessions
                .get(&params.int(0))
                .map(|id| vec![Some(id.clone().into_bytes())])
                .into_iter()
                .collect());
        }
        if sql.starts_with("SELECT CAST(coalesce(max(id), 0) AS TEXT) FROM mws_shard") {
            return Ok(vec![vec![Self::int(
                next.rows.get_max().map_or(0, |(id, _)| *id).cast_signed(),
            )]]);
        }
        if sql.contains("tips IS NOT NULL") {
            let from = window(next, 0);
            return Ok(next
                .rows
                .iter()
                .rev()
                .take_while(|(id, _)| id.cast_signed() > from)
                .find_map(|(id, row)| {
                    row.tips
                        .as_ref()
                        .map(|tips| vec![Self::int(id.cast_signed()), self.blob(tips)])
                })
                .into_iter()
                .collect());
        }
        if sql.contains("json_each(s.dir) j") {
            let from = window(next, 0);
            return Ok(next
                .rows
                .iter()
                .filter(|(id, _)| id.cast_signed() > from)
                .flat_map(|(id, row)| {
                    row.dir.iter().map(move |(key, fields)| {
                        vec![
                            Self::int(id.cast_signed()),
                            Self::int(*key),
                            Self::int(fields[1]),
                            Self::int(fields[2]),
                            Self::int(fields[3]),
                        ]
                    })
                })
                .collect());
        }
        if sql.starts_with("INSERT INTO mws_shard (") {
            let id = params.int(0).cast_unsigned();
            if next.rows.contains_key(&id) {
                return Err(StoreError::Backend(
                    "UNIQUE constraint failed: mws_shard.id".to_owned(),
                ));
            }
            let tips = params.bytes(3);
            let row = ShardRow {
                body: Arc::from(params.bytes(1)),
                dir: Arc::from(parse_dir(&params.text(2))),
                tips: (!tips.is_empty()).then(|| Arc::from(tips)),
            };
            ops.push(Op::Row(id, row.clone()));
            next.apply(Op::Row(id, row));
            return Ok(Vec::new());
        }
        if sql.starts_with("INSERT INTO mws_shard_spill") {
            let op = || {
                Op::Spill(
                    params.int(0).cast_unsigned(),
                    params.int(1),
                    params.bytes(3),
                )
            };
            ops.push(op());
            next.apply(op());
            return Ok(Vec::new());
        }
        if sql.contains("FROM json_each(?1) j JOIN mws_shard s") {
            let list = params.text(0);
            let inner = list
                .strip_prefix('[')
                .and_then(|list| list.strip_suffix(']'))
                .expect("a spot list");
            return Ok(inner
                .split("],[")
                .filter(|spot| !spot.is_empty())
                .filter_map(|spot| {
                    let fields: Vec<i64> = spot
                        .trim_matches(|c| c == '[' || c == ']')
                        .split(',')
                        .map(|field| field.parse().expect("a spot field"))
                        .collect();
                    next.rows.get(&fields[0].cast_unsigned()).map(|row| {
                        let start = usize::try_from(fields[1] - 1).expect("an offset");
                        vec![self.blob(
                            &row.body[start..start + usize::try_from(fields[2]).expect("a length")],
                        )]
                    })
                })
                .collect());
        }
        if sql.starts_with("WITH RECURSIVE") {
            let path = params.text(0);
            let key: i64 = path
                .strip_prefix("$.\"")
                .and_then(|path| path.strip_suffix('"'))
                .expect("a dir path names one key")
                .parse()
                .expect("a dir key is an integer");
            let walked = next.walk(key, params.int(1).cast_unsigned(), params.int(2));
            let listed = |fields: &[i64; DIR_FIELDS]| {
                let list = params.text(3);
                list.trim_matches(|c| c == '[' || c == ']')
                    .split(',')
                    .filter(|seq| !seq.is_empty())
                    .any(|seq| seq.parse::<i64>().expect("a listed seq") == fields[1])
            };
            let slice = |row: &ShardRow, off: i64, len: i64| -> Vec<u8> {
                let start = usize::try_from(off - 1).expect("an offset");
                row.body[start..start + usize::try_from(len).expect("a length")].to_vec()
            };
            if sql.contains("mws_shard_spill p") {
                let session = params.int(4);
                return Ok(walked
                    .iter()
                    .filter_map(|(id, fields)| {
                        fields
                            .filter(|fields| fields[6] == 0 && listed(fields))
                            .map(|fields| (id, fields))
                    })
                    .filter_map(|(id, fields)| {
                        next.spills
                            .get(&(*id, session))
                            .map(|body| vec![Self::int(fields[1]), self.blob(body)])
                    })
                    .collect());
            }
            if sql.contains("'[6]') > 0") {
                return Ok(walked
                    .iter()
                    .filter_map(|(id, fields)| {
                        fields
                            .filter(|fields| fields[6] > 0 && listed(fields))
                            .map(|fields| (id, fields))
                    })
                    .map(|(id, fields)| {
                        vec![
                            Self::int(fields[1]),
                            self.blob(&slice(&next.rows[id], fields[6], fields[7])),
                        ]
                    })
                    .collect());
            }
            return Ok(walked
                .iter()
                .map(|(id, fields)| match fields {
                    Some(fields) => vec![
                        Self::int(fields[1]),
                        self.blob(&slice(&next.rows[id], fields[4], fields[5])),
                        Self::int(id.cast_signed()),
                        Self::int(fields[4]),
                        Self::int(fields[5]),
                    ],
                    None => vec![None, None, Self::int(id.cast_signed()), None, None],
                })
                .collect());
        }
        if sql.starts_with("INSERT INTO mws_template") {
            let digest = params.bytes(0);
            if !next.templates.contains_key(&digest) {
                ops.push(Op::Template(digest.clone(), params.bytes(1)));
                next.apply(Op::Template(digest, params.bytes(1)));
            }
            return Ok(Vec::new());
        }
        if sql.contains("FROM mws_template") {
            return Ok(next
                .templates
                .get(&params.bytes(0))
                .map(|body| vec![self.blob(body)])
                .into_iter()
                .collect());
        }
        Err(StoreError::Backend(format!(
            "the sim SQLite has no statement {sql}"
        )))
    }

    fn run(
        &mut self,
        operation: &str,
        statements: &[(&str, Params<'_>)],
    ) -> Result<Vec<Vec<Cells>>, StoreError> {
        let flush = operation == "mws_shard_flush";
        let fault = if flush { self.fault.take() } else { None };
        if fault == Some(Side::Before) {
            return Err(StoreError::Backend(
                "the sim SQLite lost the flush before it ran".to_owned(),
            ));
        }
        let mut next = self.tables.clone();
        let mut ops = Vec::new();
        let mut answers = Vec::with_capacity(statements.len());
        for (sql, params) in statements {
            let answer = self.statement(&mut next, &mut ops, sql, *params)?;
            if sql.contains("tips IS NOT NULL") && !answer.is_empty() {
                self.tips_loaded += 1;
            }
            if sql.contains("FROM json_each(?1) j JOIN mws_shard s") && !answer.is_empty() {
                self.index_reads += 1;
            }
            answers.push(answer);
        }
        if !ops.is_empty() {
            if flush {
                self.flushes.push(Flush {
                    rows: ops.iter().filter(|op| matches!(op, Op::Row(..))).count() as u64,
                    pieces: ops.iter().filter(|op| matches!(op, Op::Spill(..))).count() as u64,
                    frames: ops
                        .iter()
                        .map(|op| match op {
                            Op::Row(_, row) => row.dir.len() as u64,
                            _ => 0,
                        })
                        .sum(),
                    written: ops
                        .iter()
                        .filter_map(|op| match op {
                            Op::Row(_, row) => Some(row.clone()),
                            _ => None,
                        })
                        .collect(),
                });
            }
            let mut record = Vec::new();
            for op in &ops {
                op.encode(&mut record);
            }
            let at = self
                .disk
                .table(WAL, 0)
                .next_back()
                .map_or(0, |(key, _)| key.a + 1);
            self.disk.put(
                Key {
                    table: WAL,
                    a: at,
                    b: 0,
                },
                record,
            );
            self.disk.sync();
        }
        self.tables = next;
        self.returned += answers.iter().map(|rows| rows.len() as u64).sum::<u64>();
        if fault == Some(Side::After) {
            return Err(StoreError::Backend(
                "the sim SQLite committed the flush and lost the answer".to_owned(),
            ));
        }
        Ok(answers)
    }
}

#[derive(Default)]
struct SimLite {
    home: Slot<Home>,
}

impl SimLite {
    fn answer(
        &self,
        operation: &str,
        statements: &[(&str, Params<'_>)],
    ) -> Result<Vec<Vec<Cells>>, StoreError> {
        let mut home = self
            .home
            .take()
            .ok_or_else(|| StoreError::Backend("no disk is lent to the sim SQLite".to_owned()))?;
        let answer = home.run(operation, statements);
        self.home.put(home);
        answer
    }

    fn text<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        Box::pin(async move {
            let bound: Vec<(&str, Params<'_>)> = statements
                .iter()
                .map(|statement| (statement.sql, Params::Text(&statement.params)))
                .collect();
            let answers = self.answer(operation, &bound)?;
            Ok(answers
                .into_iter()
                .map(|rows| {
                    rows.into_iter()
                        .map(|cells| {
                            cells
                                .into_iter()
                                .map(|cell| {
                                    cell.map(|bytes| String::from_utf8(bytes).expect("text cells"))
                                })
                                .collect()
                        })
                        .collect()
                })
                .collect())
        })
    }
}

struct TextLite {
    lite: Arc<SimLite>,
    limit: u64,
}

impl Sql for TextLite {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.lite.text(operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn row_bytes_max(&self) -> Option<u64> {
        Some(self.limit)
    }
}

struct BinaryLite {
    lite: Arc<SimLite>,
    limit: u64,
}

impl Sql for BinaryLite {
    fn transaction<'a>(
        &'a self,
        operation: &'static str,
        statements: &'a [SqlStatement<'a>],
    ) -> StoreFuture<'a, Result<Vec<Vec<SqlRow>>, StoreError>> {
        self.lite.text(operation, statements)
    }

    fn call_bound(&self) -> Option<Duration> {
        None
    }

    fn row_bytes_max(&self) -> Option<u64> {
        Some(self.limit)
    }

    fn binary_rows(&self) -> bool {
        true
    }

    fn stream<'a>(
        &'a self,
        _access: SqlAccess,
        _settle: Settle,
        operation: &'static str,
        statements: &'a [SqlQuery<'a>],
        sink: &'a mut dyn SqlSink,
    ) -> StoreFuture<'a, Result<(), StoreError>> {
        Box::pin(async move {
            let bound: Vec<(&str, Params<'_>)> = statements
                .iter()
                .map(|statement| (statement.sql, Params::Typed(&statement.params)))
                .collect();
            let answers = self.lite.answer(operation, &bound)?;
            for (at, rows) in answers.iter().enumerate() {
                for cells in rows {
                    let columns: Vec<Option<&[u8]>> = cells.iter().map(Option::as_deref).collect();
                    sink.row(at, &columns)?;
                }
            }
            Ok(())
        })
    }
}

fn poll_once<F: Future + ?Sized>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

struct Peer {
    session: gatelog::Session,
    head: gatelog::Head,
    landed: Vec<Vec<u8>>,
}

impl Peer {
    fn land(&mut self, gate: &gatelog::Encoded) {
        if gate.header.kind == gatelog::Kind::Compaction {
            self.landed.clear();
        }
        self.landed.push(gate.bytes.clone());
    }
}

struct RealShard {
    home: Option<Home>,
    lite: Arc<SimLite>,
    host: Arc<dyn Sql>,
    shard: gatelog::ShardGates<dyn Sql>,
    policy: gatelog::ShardPolicy,
    session: gatelog::Session,
    peers: Vec<Peer>,
    ops: Ops,
    rng: Rng,
    instance: u64,
    deferred: bool,
    touched: bool,
    chunks: BTreeMap<[u8; HASH_BYTES], (u64, u32)>,
    limit: u64,
    binary: bool,
    seed: u64,
    checked: Vec<Invariant>,
    wrong: Vec<(Invariant, String)>,
    covered: Vec<&'static str>,
}

fn open_shard(host: &Arc<dyn Sql>, policy: gatelog::ShardPolicy) -> gatelog::ShardGates<dyn Sql> {
    block_on(gatelog::ShardGates::open(Arc::clone(host), policy))
        .expect("the sim SQLite takes the shard schema")
}

impl RealShard {
    fn open(seed: u64, disk: Disk, tables: Tables) -> Self {
        let mut rng = Rng::derive(seed, LABEL);
        let binary = rng.below(BINARY_ODDS) == 0;
        let limit = ROW_LIMITS[rng.pick(ROW_LIMITS.len())];
        let policy = gatelog::ShardPolicy {
            tips_every: NonZeroU64::new(rng.range(TIPS_EVERY.0, TIPS_EVERY.1))
                .expect("a positive tips interval"),
        };
        let lite = Arc::new(SimLite::default());
        let host: Arc<dyn Sql> = if binary {
            Arc::new(BinaryLite {
                lite: Arc::clone(&lite),
                limit,
            })
        } else {
            Arc::new(TextLite {
                lite: Arc::clone(&lite),
                limit,
            })
        };
        lite.home.put(Home {
            tables,
            disk,
            fault: None,
            tips_loaded: 0,
            index_reads: 0,
            binary,
            flushes: Vec::new(),
            returned: 0,
        });
        let shard = open_shard(&host, policy);
        let peers = (0..rng.range(PEERS.0, PEERS.1))
            .map(|at| Peer {
                session: gatelog::Session::new(format!("{SESSION}-peer-{at}")),
                head: gatelog::Head::default(),
                landed: Vec::new(),
            })
            .collect();
        let home = lite.home.take();
        let mut store = Self {
            home,
            lite,
            host,
            shard,
            policy,
            session: gatelog::Session::new(SESSION),
            peers,
            ops: Ops::new(),
            rng,
            instance: 0,
            deferred: false,
            touched: false,
            chunks: BTreeMap::new(),
            limit,
            binary,
            seed,
            checked: Vec::new(),
            wrong: Vec::new(),
            covered: vec![if binary { "shard_binary" } else { "shard_text" }],
        };
        for at in 0..store.peers.len() {
            let head = store
                .lend(async |shard, peers: &[Peer], _| shard.claim(&peers[at].session).await)
                .expect("the shard claims its peers")
                .expect("a peer claims");
            store.peers[at].head = head;
        }
        store
    }

    fn home(&mut self) -> &mut Home {
        self.home
            .as_mut()
            .expect("the disk is home between statements")
    }

    fn lend<T>(
        &mut self,
        call: impl AsyncFnOnce(&gatelog::ShardGates<dyn Sql>, &[Peer], &gatelog::Session) -> T,
    ) -> Result<T, Crashed> {
        let home = self
            .home
            .take()
            .expect("the disk is home between statements");
        self.lite.home.put(home);
        let answer = block_on(call(&self.shard, &self.peers, &self.session));
        self.home = self.lite.home.take();
        Ok(answer)
    }

    fn settle(&mut self) {
        if std::mem::take(&mut self.deferred) {
            let _ = self.lend(async |shard, _, _| shard.flush().await);
        }
    }

    fn reopen(&mut self) {
        let home = self
            .home
            .take()
            .expect("the disk is home between statements");
        self.lite.home.put(Home {
            tables: Tables::replay(&home.disk),
            ..home
        });
        self.shard = open_shard(&self.host, self.policy);
        self.home = self.lite.home.take();
        self.deferred = false;
        self.covered.push("shard_cold_load");
        for at in 0..self.peers.len() {
            let tip = self
                .lend(async |shard, peers: &[Peer], _| shard.tip(&peers[at].session).await)
                .expect("the shard lends")
                .expect("a peer tip reads")
                .expect("a peer was claimed");
            self.peers[at].head = tip.head;
        }
    }

    fn peer_gate(&mut self) -> Vec<u8> {
        let len = self.rng.range(PEER_GATE_BYTES.0, PEER_GATE_BYTES.1);
        (0..len)
            .map(|_| u8::try_from(self.rng.below(256)).expect("a byte"))
            .collect()
    }

    fn land(&mut self, request: &Request, meter: &mut StoreMeter) -> Appended {
        let joined: Vec<usize> = (0..self.peers.len())
            .filter(|_| self.rng.below(JOIN_ODDS) == 0)
            .collect();
        let peer_gates: Vec<(usize, gatelog::Encoded)> = joined
            .iter()
            .map(|&at| {
                let head = self.peers[at].head;
                let bytes = self.peer_gate();
                let root = self.rng.below(PEER_ROOT_ODDS) == 0;
                (at, encoded(head.next(), root, bytes, &[]))
            })
            .collect();
        let mine = encoded(
            request.seq,
            request.root,
            request.gate.clone(),
            &request.chunks,
        );
        for (ord, chunk) in request.chunks.iter().enumerate() {
            self.chunks.insert(
                chunk.hash,
                (
                    request.seq,
                    u32::try_from(ord).expect("a chunk ordinal fits"),
                ),
            );
        }
        let head = gatelog::Head {
            epoch: 1,
            last: request.seq - 1,
            root: 0,
        };
        let flushes = self.home().flushes.len();
        let home = self
            .home
            .take()
            .expect("the disk is home between statements");
        self.lite.home.put(home);
        let (answer, peers) = {
            let shard = &self.shard;
            let peers = &self.peers;
            let session = &self.session;
            let mut peer_futures: Vec<_> = peer_gates
                .iter()
                .map(|(at, gate)| {
                    Box::pin(shard.append(&peers[*at].session, peers[*at].head, gate))
                })
                .collect();
            let peer_now: Vec<Poll<_>> = peer_futures
                .iter_mut()
                .map(|future| poll_once(future.as_mut()))
                .collect();
            let mut mine_future = pin!(shard.append(session, head, &mine));
            let mine_now = poll_once(mine_future.as_mut());
            if mine_now.is_pending() || peer_now.iter().any(Poll::is_pending) {
                let _ = block_on(shard.flush());
            }
            let answer = match mine_now {
                Poll::Ready(answer) => answer,
                Poll::Pending => block_on(mine_future),
            };
            let peers: Vec<_> = peer_now
                .into_iter()
                .zip(peer_futures)
                .map(|(poll, future)| match poll {
                    Poll::Ready(answer) => answer,
                    Poll::Pending => block_on(future),
                })
                .collect();
            (answer, peers)
        };
        self.home = self.lite.home.take();
        let flushed = self.home().flushes.len() > flushes;
        self.deferred = self.shard.waiting() > 0;
        for ((at, gate), answer) in peer_gates.iter().zip(peers) {
            match answer {
                Ok(head) => {
                    self.peers[*at].head = head;
                    self.peers[*at].land(gate);
                }
                _ => {
                    let tip = self
                        .lend(async |shard, peers: &[Peer], _| shard.tip(&peers[*at].session).await)
                        .expect("the shard lends");
                    if let Ok(Some(tip)) = tip {
                        if tip.head.last == gate.header.seq {
                            self.peers[*at].land(gate);
                        }
                        self.peers[*at].head = tip.head;
                    }
                }
            }
        }
        if flushed {
            self.judge_flush();
            if self.rng.below(PEER_CHECK_ODDS) == 0 {
                self.peers_match();
            }
        }
        let appended = match answer {
            Ok(_) => Appended::Durable,
            Err(gatelog::GateError::Fenced { .. }) => Appended::Fenced,
            Err(gatelog::GateError::Uncertain) => {
                self.covered.push("shard_flush_lost");
                let mine = self.session.key().cast_signed();
                if self.home().tables.rows.values().any(|row| {
                    row.dir
                        .iter()
                        .any(|(key, fields)| *key == mine && fields[1] == request.seq.cast_signed())
                }) {
                    self.covered.push("shard_flush_landed_unacked");
                    Appended::Durable
                } else {
                    Appended::Uncertain
                }
            }
            Err(gatelog::GateError::Backend(error)) => {
                panic!("the shard refused gate {}: {error:?}", request.seq)
            }
        };
        if appended == Appended::Durable {
            meter.rows += 1 + request.chunks.len() as u64;
            meter.written += (request.gate.len()
                + request
                    .chunks
                    .iter()
                    .map(|chunk| chunk.body.len())
                    .sum::<usize>()) as u64;
        }
        appended
    }

    fn judge_flush(&mut self) {
        let limit = self.limit;
        let binary = self.binary;
        let Some(flush) = self.home().flushes.last() else {
            return;
        };
        let (rows, pieces, frames) = (flush.rows, flush.pieces, flush.frames);
        let loose = Self::loose_split(&flush.written, limit, binary);
        self.ops.meter.shard_rows += rows;
        self.ops.meter.agent_gates += frames;
        if frames > 1 {
            self.covered.push("shard_batched");
        }
        if pieces > 0 {
            self.covered.push("shard_spilled");
        }
        if rows > 1 {
            self.covered.push("shard_split");
        }
        self.checked.push(Invariant::D8);
        if limit == DO_ROW_BYTES && rows > 1 {
            self.wrong.push((
                Invariant::D8,
                format!(
                    "a flush of {frames} frames under the {limit}-byte row limit wrote {rows} rows"
                ),
            ));
        }
        if let Some(at) = loose {
            self.wrong.push((
                Invariant::D8,
                format!(
                    "a flush of {frames} frames closed row {at} of {rows} before a frame that fit it under the {limit}-byte row limit"
                ),
            ));
        }
    }

    fn loose_split(written: &[ShardRow], limit: u64, binary: bool) -> Option<usize> {
        let per_byte: u64 = if binary { 1 } else { 2 };
        written.windows(2).position(|pair| {
            let (row, next) = (&pair[0], &pair[1]);
            let Some((key, fields)) = next.dir.first() else {
                return false;
            };
            let off = row.body.len() as i64 + 1;
            let (len, clen) = (fields[5], fields[7]);
            let spilled = clen > 0 && fields[6] == 0;
            let coff = if clen == 0 || spilled { 0 } else { off + len };
            let bytes = len + if spilled { 0 } else { clen };
            let separator = if row.dir.is_empty() { "" } else { "," };
            let entry = format!(
                "{separator}\"{key}\":[{},{},{},{},{off},{len},{coff},{clen}]",
                fields[0], fields[1], fields[2], fields[3]
            );
            let dir = dir_text(&row.dir).len() - "{}".len();
            let tips = row.tips.as_deref().map_or(0, <[u8]>::len);
            let bound = per_byte * (row.body.len() + tips) as u64 + dir as u64 + ROW_FIXED_MAX as u64;
            bound + per_byte * bytes.cast_unsigned() + entry.len() as u64 <= limit
        })
    }

    fn peers_match(&mut self) {
        for at in 0..self.peers.len() {
            let mut collect = Collect(Vec::new());
            let answer = self
                .lend(async |shard, peers: &[Peer], _| {
                    shard.live(&peers[at].session, &mut collect).await
                })
                .expect("the shard lends");
            self.checked.push(Invariant::D1);
            let got: Vec<Vec<u8>> = collect.0.into_iter().map(|(_, bytes)| bytes).collect();
            match answer {
                Ok(_) if got == self.peers[at].landed => self.covered.push("shard_peers_matched"),
                other => self.wrong.push((
                    Invariant::D1,
                    format!(
                        "peer {at} resumed {} gates ({other:?}) after landing {}",
                        got.len(),
                        self.peers[at].landed.len()
                    ),
                )),
            }
        }
    }
}

fn encoded(seq: u64, root: bool, bytes: Vec<u8>, chunks: &[Chunk]) -> gatelog::Encoded {
    gatelog::Encoded {
        header: gatelog::Header {
            kind: if root {
                gatelog::Kind::Compaction
            } else {
                gatelog::Kind::Reply
            },
            epoch: 1,
            seq,
            turn: 0,
        },
        plain: bytes.len(),
        bytes,
        chunks: chunks
            .iter()
            .map(|chunk| gatelog::ChunkRow {
                hash: chunk.hash,
                body: chunk.body.clone(),
            })
            .collect(),
    }
}

impl Store for RealShard {
    fn claim(&mut self) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.settle();
        let head = self
            .lend(async |shard, _, session| shard.claim(session).await)?
            .expect("the sim SQLite claims");
        self.instance += 1;
        let head = Head {
            epoch: self.instance,
            last: head.last,
            root: head.root,
        };
        self.ops.claimed(head);
        Ok(head)
    }

    fn append(
        &mut self,
        epoch: u64,
        seq: u64,
        root: bool,
        gate: &[u8],
        chunks: &[Chunk],
    ) -> Result<Appended, Crashed> {
        let request = Request {
            epoch,
            seq,
            root,
            gate: gate.to_vec(),
            chunks: chunks.to_vec(),
        };
        if self.rng.below(FAULT_ODDS) == 0 {
            let at = self.ops.meter.ops + 1;
            match INJECTED[self.rng.pick(INJECTED.len())] {
                Injected::Ops(fault) => self.ops.fault(at, fault),
                Injected::Flush(Side::Before) => self.home().fault = Some(Side::Before),
                Injected::Flush(Side::After) => {
                    self.home().fault = Some(Side::After);
                    self.ops.fault(at, Fault::Uncertain(Side::After));
                }
            }
        }
        let mut ops = std::mem::replace(&mut self.ops, Ops::new());
        let instance = self.instance;
        let appended = ops.append(request, &mut |request, meter| {
            self.settle();
            if request.epoch != instance {
                return Appended::Fenced;
            }
            self.land(request, meter)
        });
        let landed = std::mem::replace(&mut self.ops, ops);
        self.ops.meter.shard_rows += landed.meter.shard_rows;
        self.ops.meter.agent_gates += landed.meter.agent_gates;
        appended
    }

    fn head(&mut self) -> Result<Option<Head>, Crashed> {
        self.ops.step()?;
        self.settle();
        self.ops.resolve();
        let tip = self
            .lend(async |shard, _, session| shard.tip(session).await)?
            .expect("the sim SQLite reads its tip");
        Ok(tip.map(|tip| Head {
            epoch: self.instance,
            last: tip.head.last,
            root: tip.head.root,
        }))
    }

    fn live(&mut self, sink: &mut dyn FnMut(u64, &[u8])) -> Result<Head, Crashed> {
        self.ops.step()?;
        self.settle();
        let mut collect = Collect(Vec::new());
        let head = self
            .lend(async |shard, _, session| shard.live(session, &mut collect).await)?
            .expect("the sim SQLite reads the live gates");
        let mut read = 0;
        for (seq, bytes) in &collect.0 {
            read += bytes.len() as u64;
            sink(*seq, bytes);
        }
        self.ops.meter.read += read;
        Ok(Head {
            epoch: self.instance,
            last: head.last,
            root: head.root,
        })
    }

    fn chunk(&mut self, hash: &[u8; HASH_BYTES]) -> Result<Option<Vec<u8>>, Crashed> {
        self.ops.step()?;
        self.settle();
        let Some(&(seq, ord)) = self.chunks.get(hash) else {
            return Ok(None);
        };
        let keys = [gatelog::ChunkKey {
            seq,
            ord,
            hash: *hash,
        }];
        let mut found = Found(None);
        let answer =
            self.lend(async |shard, _, session| shard.chunks(session, &keys, &mut found).await)?;
        Ok(answer.ok().and(found.0))
    }

    fn crash(&mut self) {
        let shard = std::mem::take(&mut self.touched) || self.rng.below(SHARD_CRASH_ODDS) == 0;
        if shard {
            self.deferred = false;
            let _ = self.home().disk.lose();
            self.reopen();
        } else {
            self.covered.push("shard_outlived_agent");
        }
        self.ops.arm(None);
    }

    fn arm(&mut self, at: Option<u64>) {
        self.ops.arm(at);
    }

    fn fault(&mut self, at: u64, fault: Fault) {
        self.ops.fault(at, fault);
    }

    fn audit(&mut self) -> Audit {
        let mut audit = self.ops.take();
        audit.covered.append(&mut self.covered);
        audit.checked.append(&mut self.checked);
        audit.wrong.append(&mut self.wrong);
        audit
    }

    fn meter(&self) -> StoreMeter {
        let home = self
            .home
            .as_ref()
            .expect("the disk is home between statements");
        StoreMeter {
            disk: home.disk.bytes(),
            wal: home.disk.written,
            ..self.ops.meter
        }
    }

    fn fork(&self) -> Box<dyn Store> {
        let home = self
            .home
            .as_ref()
            .expect("the disk is home between statements");
        let mut fork = Self::open(self.seed, home.disk.clone(), home.tables.clone());
        fork.ops = self.ops.fork();
        fork.instance = self.instance;
        fork.chunks = self.chunks.clone();
        fork.covered.clear();
        for (mine, theirs) in fork.peers.iter_mut().zip(&self.peers) {
            mine.landed = theirs.landed.clone();
        }
        Box::new(fork)
    }

    fn disk(&mut self) -> &mut Disk {
        self.touched = true;
        &mut self.home().disk
    }
}

struct Collect(Vec<(u64, Vec<u8>)>);

impl gatelog::LiveSink for Collect {
    fn head(&mut self, _head: gatelog::Head) -> Result<(), StoreError> {
        Ok(())
    }

    fn gate(&mut self, seq: u64, record: &[u8]) -> Result<(), StoreError> {
        self.0.push((seq, record.to_vec()));
        Ok(())
    }
}

struct Found(Option<Vec<u8>>);

impl gatelog::ChunkSink for Found {
    fn chunk(&mut self, _key: gatelog::ChunkKey, body: &[u8]) -> Result<(), StoreError> {
        self.0 = Some(body.to_vec());
        Ok(())
    }
}

pub fn drive(run: &mut Run, workload: &Workload) {
    let mutation = ALL
        .into_iter()
        .find(|mutation| run.is(super::WriteSetMutation::Shard(*mutation)))
        .map_or(gatelog::sim::Mutation::None, Mutation::crate_mutation);
    let mut store = RealShard::open(
        run.seed,
        Disk::new(run.seed, run.args.mutation),
        Tables::default(),
    );
    real_core::drive_on(run, workload, &mut store, mutation);
    store.settle();
    store.peers_match();
    let audit = store.audit();
    for invariant in audit.checked {
        run.checked(invariant);
    }
    for (invariant, message) in audit.wrong {
        run.fail(invariant, message);
    }
    for point in audit.covered {
        run.cover(point);
    }
    if store.home().tips_loaded > 0 {
        run.cover("shard_tips_loaded");
    }
    if store.home().index_reads > 0 {
        run.cover("shard_index_read");
    }
    let home = store.home();
    let flushes = home.flushes.len() as u64;
    let rows: u64 = home.flushes.iter().map(|flush| flush.rows).sum();
    let frames: u64 = home.flushes.iter().map(|flush| flush.frames).sum();
    let returned = home.returned;
    run.count("shard_flushes", flushes);
    run.count("shard_flush_rows", rows);
    run.count("shard_flush_frames", frames);
    run.count("shard_rows_returned", returned);
    run.count("shard_binary", u64::from(store.binary));
}
