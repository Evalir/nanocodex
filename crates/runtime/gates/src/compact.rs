use nanocode_gatelog::{ClientId, Committed, Content, Entry, Hash, InputClass, Turn};
use serde_json::value::RawValue;

use crate::extract::Extract;
use crate::writer::{GateSession, GatesError};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Window {
    Turns(u64),
}

impl Window {
    const fn holds(self, turn: u64, now: u64) -> bool {
        match self {
            Self::Turns(turns) => now.saturating_sub(turn) < turns,
        }
    }
}

pub(crate) const fn client(entry: &Entry) -> bool {
    match entry {
        Entry::Input { class, .. } => !matches!(class, InputClass::Harness),
        _ => false,
    }
}

impl GateSession {
    pub fn seen_window(&self) -> Result<Vec<(u64, ClientId)>, GatesError> {
        let writer = self.writer()?;
        let now = writer.ordinal();
        let window = self.policy().seen;
        let mut ids: Vec<(u64, ClientId)> = writer
            .live()
            .entries()
            .iter()
            .flat_map(|live| match &live.entry {
                Entry::Input { id, .. } => vec![(live.turn, *id)],
                Entry::Seen(ids) if crate::sim::mutated(crate::sim::Mutation::SeenUnaged) => {
                    ids.iter().map(|(_, id)| (live.turn, *id)).collect()
                }
                Entry::Seen(ids) => ids.clone(),
                _ => Vec::new(),
            })
            .filter(|(turn, _)| window.holds(*turn, now))
            .collect();
        ids.sort_unstable_by(|left, right| left.1.cmp(&right.1).then(right.0.cmp(&left.0)));
        ids.dedup_by(|later, kept| later.1 == kept.1);
        Ok(ids)
    }

    pub async fn compact(
        &mut self,
        template: Hash,
        summary: &[u8],
        retained: Vec<Entry>,
    ) -> Result<Committed, GatesError> {
        let seen = self.seen_window()?;
        let missing = self.writer()?.carried_chunks();
        let bodies = if missing.is_empty() {
            Vec::new()
        } else {
            self.plain_chunks(&missing).await?
        };
        self.writing()?
            .compact(template, summary, retained, seen, &bodies)?;
        self.flush().await
    }

    async fn retained(&self) -> Result<Vec<Entry>, GatesError> {
        let writer = self.writer()?;
        let turn = writer.ordinal();
        let open: Vec<Entry> = writer
            .live()
            .entries()
            .iter()
            .filter(|live| live.turn == turn && client(&live.entry))
            .map(|live| live.entry.clone())
            .collect();
        let mut retained = Vec::with_capacity(open.len());
        for mut entry in open {
            if let Entry::Input { content, .. } = &mut entry {
                *content = Content::Inline(self.bytes(content).await?);
            }
            retained.push(entry);
        }
        Ok(retained)
    }

    pub(crate) async fn compacted(
        &mut self,
        decision: &RawValue,
        response: &RawValue,
        extract: &dyn Extract,
    ) -> Result<Committed, GatesError> {
        let summary = extract
            .compaction(decision, response)
            .map_err(GatesError::Facts)?;
        let template = self
            .facts
            .template
            .or_else(|| {
                self.writer()
                    .ok()
                    .and_then(|writer| writer.live().template())
            })
            .ok_or_else(|| GatesError::Facts("a compaction names no template".to_owned()))?;
        let writer = self.writer()?;
        let unplaced = writer
            .pending()
            .iter()
            .any(|entry| entry.content().is_some());
        if unplaced
            && *writer.turn() == Turn::Pending
            && crate::sim::mutated(crate::sim::Mutation::CompactionFlushed)
        {
            self.writing()?.at_risk()?;
            self.flush().await?;
        }
        let retained = self.retained().await?;
        self.compact(template, &summary, retained).await
    }
}
