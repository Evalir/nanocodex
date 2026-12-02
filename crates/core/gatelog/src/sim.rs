use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    ChecksumSkipped,
    TornAccepted,
    EntryRewritten,
    SqlFenceUnchecked,
    SqlGateSplit,
    ClosedThinkingWritten,
    ShardAcksBeforeFlush,
    ShardRowPerFrame,
    ShardIndexStale,
}

impl Mutation {
    pub const ALL: [Self; 9] = [
        Self::ChecksumSkipped,
        Self::TornAccepted,
        Self::EntryRewritten,
        Self::SqlFenceUnchecked,
        Self::SqlGateSplit,
        Self::ClosedThinkingWritten,
        Self::ShardAcksBeforeFlush,
        Self::ShardRowPerFrame,
        Self::ShardIndexStale,
    ];

    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::ChecksumSkipped => "checksum_skipped",
            Self::TornAccepted => "torn_accepted",
            Self::EntryRewritten => "entry_rewritten",
            Self::SqlFenceUnchecked => "sql_fence_unchecked",
            Self::SqlGateSplit => "sql_gate_split",
            Self::ClosedThinkingWritten => "closed_thinking_written",
            Self::ShardAcksBeforeFlush => "shard_acks_before_flush",
            Self::ShardRowPerFrame => "shard_row_per_frame",
            Self::ShardIndexStale => "shard_index_stale",
        }
    }

    #[must_use]
    pub fn parse(name: &str) -> Option<Self> {
        Self::ALL
            .into_iter()
            .find(|mutation| mutation.name() == name)
    }
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
