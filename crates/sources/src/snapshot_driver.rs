//! The engine-neutral generation driver (`docs/design/snapshot-durable-queue.md`,
//! sections 4, 5.4 and 6): the start decision on the control record, the
//! generation start barrier's completion, and policy-frontier completion over
//! the frozen cohort.
//!
//! Engines supply only what is engine-specific: their [`EngineOrder`] (how
//! their stored positions order), how a control record's anchor reads as
//! their anchor, and the snapshot itself. Everything here reads the sinks'
//! stored checkpoints (`{source}::sink::{sink}`) and the control record.

use checkpoints::CheckpointStore;
use deltaforge_config::SnapshotMode;

use crate::snapshot_generation::PersistedLineage;
use crate::snapshot_position::{Classified, EngineOrder, classify_stored};
use crate::snapshot_queue::{
    AllocationMark, Completion, EngineAnchor, GenerationControl, PolicyMode,
    PolicySnapshot, QueueError, QueueStore, State, Stored,
};

/// A sink's stored checkpoint key.
pub fn sink_key(source: &str, sink: &str) -> String {
    format!("{source}::sink::{sink}")
}

/// Where one sink stands relative to a generation (design section 6.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkState {
    /// Not at the generation's terminal: an incomplete or start position of
    /// it or an older generation, a legacy position, a stream position not
    /// after its anchor, or nothing.
    Behind,
    /// At or past the terminal: the completing position of this generation
    /// at exactly its anchor, or a stream position strictly after the anchor.
    AtOrPast,
    /// Not a state of this chain and lineage (another chain, a later
    /// generation, an unknown format, an incomparable position).
    Foreign,
}

/// Classify one sink's stored checkpoint against generation `generation` of
/// `chain`, anchored at `anchor` (`None` before the anchor is taken).
/// `chunked`: the generation is an online one, whose completing position is
/// where its stream stood after its last chunk, at or after its anchor.
pub fn sink_state<E: EngineOrder>(
    engine: &E,
    raw: Option<&[u8]>,
    chain: &str,
    generation: u64,
    anchor: Option<&E::Anchor>,
    chunked: bool,
) -> SinkState {
    use SinkState::*;
    let Some(raw) = raw else {
        return Behind;
    };
    match classify_stored(engine, raw) {
        None => Foreign,
        Some(Classified::Adopted(d)) => {
            if d.snapshot_chain == chain && d.generation <= generation {
                Behind
            } else {
                Foreign
            }
        }
        Some(Classified::Incomplete(i)) => {
            match (&i.snapshot_chain, i.generation) {
                (None, _) => Behind,
                (Some(c), Some(g)) if c == chain && g < generation => Behind,
                (Some(c), Some(g)) if c == chain && g == generation => {
                    match anchor {
                        Some(a) if *a != i.anchor => Foreign,
                        _ => Behind,
                    }
                }
                _ => Foreign,
            }
        }
        Some(Classified::Progress(p)) => {
            if p.snapshot_chain != chain {
                return Foreign;
            }
            match p.generation.cmp(&generation) {
                std::cmp::Ordering::Less => Behind,
                std::cmp::Ordering::Equal => match anchor {
                    Some(a) if *a != p.anchor => Foreign,
                    _ => Behind,
                },
                std::cmp::Ordering::Greater => Foreign,
            }
        }
        Some(Classified::Stream) => match engine.completion_mark(raw) {
            Some((Some(c), g)) if c == chain => {
                let at = |a: &E::Anchor| match engine.anchor_vs_stream(a, raw) {
                    deltaforge_core::CheckpointOrder::Equal => true,
                    deltaforge_core::CheckpointOrder::Before => chunked,
                    _ => false,
                };
                match (g.cmp(&generation), anchor) {
                    (std::cmp::Ordering::Less, _) => Behind,
                    (std::cmp::Ordering::Equal, Some(a)) if at(a) => AtOrPast,
                    _ => Foreign,
                }
            }
            Some((Some(_), _)) => Foreign,
            // A completion written before chains (MySQL, #131): it completes
            // only the generation it names, at exactly its anchor - a legacy
            // generation upgraded in place keeps its number; every later one
            // is above the legacy ones. Anything else is a legacy position.
            Some((None, g)) => match anchor {
                Some(a)
                    if g == generation
                        && engine.anchor_vs_stream(a, raw)
                            == deltaforge_core::CheckpointOrder::Equal =>
                {
                    AtOrPast
                }
                _ => Behind,
            },
            None => match anchor.map(|a| engine.anchor_vs_stream(a, raw)) {
                Some(deltaforge_core::CheckpointOrder::Before) => AtOrPast,
                Some(deltaforge_core::CheckpointOrder::Equal)
                    if engine.unmarked_completion_at_anchor() =>
                {
                    AtOrPast
                }
                Some(deltaforge_core::CheckpointOrder::Incomparable) => Foreign,
                _ => Behind,
            },
        },
    }
}

/// Why the driver could not proceed.
#[derive(Debug, thiserror::Error)]
pub enum DriverError {
    #[error(transparent)]
    Queue(#[from] QueueError),
    #[error("checkpoint store: {0}")]
    Checkpoint(String),
    #[error(
        "snapshot generation {generation} is blocked ({reason}); it needs an \
         explicit, proof-bound resnapshot"
    )]
    Blocked { generation: u64, reason: String },
    #[error(
        "snapshot generation {generation} is not complete, and snapshot mode \
         'never' cannot complete it; set mode 'initial' to snapshot again"
    )]
    NeverIncomplete { generation: u64 },
    #[error(
        "sink {sink}'s checkpoint is not a state of snapshot chain {chain} \
         (another chain, a later generation, or unreadable)"
    )]
    Foreign { sink: String, chain: String },
    #[error(
        "sinks {first} and {second} acknowledged positions that cannot be \
         ordered against each other; the snapshot cannot complete on them"
    )]
    IncomparableAcks { first: String, second: String },
    #[error(
        "sink {sink} holds a snapshot position, but the source has no \
         snapshot control record: the snapshot state was lost"
    )]
    StateMissing { sink: String },
    #[error("legacy snapshot state cannot be classified: {0}")]
    Legacy(String),
    #[error(
        "the legacy snapshot generation {generation} is not proven complete \
         ({why}), and snapshot mode 'never' cannot complete it; set mode \
         'initial' to copy it again once (a full recopy)"
    )]
    LegacyUnproven { generation: u64, why: String },
    #[error(
        "sink {sink} holds the start of snapshot generation {generation}, \
         whose anchor is no longer recorded: where its stream must start is \
         unknown; an explicit resnapshot copies everything again"
    )]
    FloorUnknown { sink: String, generation: u64 },
    #[error("cancelled")]
    Cancelled,
}

/// Why a start allocates a generation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Allocation {
    /// The source's first generation.
    First,
    /// An incomplete generation whose read view is gone.
    ViewLost,
    /// The configured policy or cohort differs from the generation's frozen
    /// one before it completed.
    PolicyChanged,
    /// Mode `always` re-snapshots a completed generation.
    Always,
    /// A legacy snapshot without proof of its completion: one full recopy
    /// in a new chain.
    Legacy,
    /// The recovery operation `resnapshot` allocated it; this start runs it.
    Recovery,
}

/// What an engine knows about a legacy (pre-queue) snapshot, from its own
/// progress record (design section 10).
#[derive(Debug, Clone)]
pub struct LegacyProof<A> {
    /// The legacy snapshot's anchor, when its progress records one this
    /// release trusts: `None` - nothing can prove it complete (one recopy).
    pub anchor: Option<(A, EngineAnchor)>,
    /// The generation a legacy completion mark names (MySQL #131).
    pub mark_generation: Option<u64>,
    /// Why it is unproven, for an actionable refusal in mode `never`.
    pub unproven: Option<String>,
    /// The legacy state cannot be classified (an unknown anchor version, a
    /// corrupt progress record): refused, everything left untouched.
    pub refused: Option<String>,
}

impl<A> Default for LegacyProof<A> {
    fn default() -> Self {
        Self {
            anchor: None,
            mark_generation: None,
            unproven: None,
            refused: None,
        }
    }
}

/// What a start does.
#[derive(Debug, Clone)]
pub enum StartOutcome {
    /// Stream from the resume checkpoint; no snapshot. `lagging` are the
    /// configured sinks behind the completed generation (each gets a
    /// non-blocking `sink_snapshot_incomplete` incident); `completed_now` is
    /// set when this start completed it.
    Stream {
        lagging: Vec<String>,
        completed_now: Option<GenerationControl>,
    },
    /// Run generation `control` (allocated, its start barrier pending).
    Snapshot {
        version: u64,
        control: GenerationControl,
        why: Allocation,
    },
    /// Resume online generation `control` (`running`, another run's) at
    /// its sinks' progress.
    Resume {
        version: u64,
        control: GenerationControl,
    },
}

/// Where a resumed online generation continues, from its cohort's stored
/// positions (each in the generation: its start, or a progress position).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChunkedResume {
    /// The lowest sink position: the stream resumes there (`None`: a sink
    /// is still at the generation's start, so the stream resumes at the
    /// anchor), and the copy at its cursor.
    pub from: Option<Vec<u8>>,
    pub cursor: crate::snapshot_position::ChunkCursor,
    /// The highest sink position: no chunk is emitted before the stream
    /// reaches it, so a sink ahead never takes a chunk read again for one
    /// it already holds.
    pub hold: Option<Vec<u8>>,
    /// The highest `seq` any sink holds: chunks continue above it.
    pub seq: u64,
}

/// What a start knows besides the stored state.
pub struct StartInput<'a, E: EngineOrder> {
    pub store: &'a QueueStore,
    pub engine: &'a E,
    pub checkpoints: &'a dyn CheckpointStore,
    pub source_id: &'a str,
    pub lineage: PersistedLineage,
    pub config_fingerprint: &'a str,
    /// The configured policy and cohort, frozen into a new generation.
    pub policy: PolicySnapshot,
    pub mode: SnapshotMode,
    /// A control record's anchor as the engine's anchor.
    pub anchor_of: &'a (dyn Fn(&EngineAnchor) -> Option<E::Anchor> + Sync),
    /// What the engine knows about a legacy snapshot (read only when the
    /// control record is a legacy one).
    pub legacy: Option<&'a LegacyProof<E::Anchor>>,
}

impl<E: EngineOrder> StartInput<'_, E> {
    /// A configured sink holding a snapshot or generation start position.
    async fn snapshot_position_without_control(
        &self,
    ) -> Result<Option<String>, DriverError> {
        for sink in &self.policy.sinks {
            let raw = self.stored(&sink.id).await?;
            if matches!(
                raw.as_deref().map(|r| classify_stored(self.engine, r)),
                Some(Some(
                    Classified::Incomplete(_)
                        | Classified::Adopted(_)
                        | Classified::Progress(_)
                ))
            ) {
                return Ok(Some(sink.id.clone()));
            }
        }
        Ok(None)
    }

    /// Whether the source's resume checkpoint is a stream position.
    async fn streams_without_snapshot(&self) -> Result<bool, DriverError> {
        let raw = self
            .checkpoints
            .get_raw(self.source_id)
            .await
            .map_err(|e| DriverError::Checkpoint(e.to_string()))?;
        Ok(matches!(
            raw.as_deref().map(|r| classify_stored(self.engine, r)),
            Some(Some(Classified::Stream))
        ))
    }

    async fn stored(&self, sink: &str) -> Result<Option<Vec<u8>>, DriverError> {
        self.checkpoints
            .get_raw(&sink_key(self.source_id, sink))
            .await
            .map_err(|e| DriverError::Checkpoint(e.to_string()))
    }

    /// Whether online generation `control` (`running`, or `rows_produced`
    /// and not covered) resumes rather than being replaced: it holds no read
    /// view, so it resumes where its sinks are once its whole cohort entered
    /// it, unless what it froze is no longer the source's, or a sink took
    /// its terminal (it cannot take later progress positions).
    async fn resumes(
        &self,
        control: &GenerationControl,
    ) -> Result<bool, DriverError> {
        if control.strategy != crate::snapshot_queue::GenerationStrategy::Online
            || control.adoption != crate::snapshot_queue::Adoption::Done
            || control.policy.digest != self.policy.digest
            || control.config_fingerprint != self.config_fingerprint
            || !control.lineage.stable_matches(&self.lineage)
            || control.anchor.is_none()
            || control.blocked.is_some()
        {
            return Ok(false);
        }
        let states = self
            .states(control, control.policy.sinks.iter().map(|s| s.id.as_str()))
            .await?;
        Ok(states.iter().all(|(_, s, _)| *s == SinkState::Behind))
    }

    /// Every listed sink's state against `control`.
    async fn states(
        &self,
        control: &GenerationControl,
        sinks: impl Iterator<Item = &str>,
    ) -> Result<Vec<(String, SinkState, Option<Vec<u8>>)>, DriverError> {
        let anchor = control.anchor.as_ref().and_then(|a| (self.anchor_of)(a));
        let mut out = Vec::new();
        for sink in sinks {
            let raw = self.stored(sink).await?;
            let state = sink_state(
                self.engine,
                raw.as_deref(),
                &control.snapshot_chain,
                control.generation,
                anchor.as_ref(),
                !control.strategy.is_point_in_time(),
            );
            if state == SinkState::Foreign {
                return Err(DriverError::Foreign {
                    sink: sink.to_string(),
                    chain: control.snapshot_chain.clone(),
                });
            }
            out.push((sink.to_string(), state, raw));
        }
        Ok(out)
    }

    /// The lowest stream position the configured sinks hold, as where a
    /// stream starts ([`GenerationControl::floor`]); `replaced` is the
    /// generation being replaced. Per sink: a stream position as is; a
    /// position inside a generation (its start or progress) that
    /// generation's anchor; the start of `replaced` its anchor, of an
    /// older generation the floor `replaced` carried (its anchor was
    /// taken no later). Fails closed: two positions not ordered, or a
    /// generation start whose anchor is no longer recorded.
    async fn floor(
        &self,
        replaced: Option<&GenerationControl>,
    ) -> Result<Option<EngineAnchor>, DriverError> {
        use deltaforge_core::CheckpointOrder;
        let as_stream = |a: &EngineAnchor| {
            (self.anchor_of)(a).map(|a| self.engine.anchor_stream(&a))
        };
        let mut low: Option<(String, Vec<u8>)> = None;
        for sink in &self.policy.sinks {
            let Some(raw) = self.stored(&sink.id).await? else {
                continue;
            };
            let unknown = |generation| DriverError::FloorUnknown {
                sink: sink.id.clone(),
                generation,
            };
            let held = match classify_stored(self.engine, &raw) {
                None => {
                    return Err(DriverError::Foreign {
                        sink: sink.id.clone(),
                        chain: replaced
                            .map(|c| c.snapshot_chain.clone())
                            .unwrap_or_default(),
                    });
                }
                Some(Classified::Stream) => raw,
                Some(Classified::Incomplete(i)) => {
                    self.engine.anchor_stream(&i.anchor)
                }
                Some(Classified::Progress(p)) => {
                    self.engine.anchor_stream(&p.anchor)
                }
                Some(Classified::Adopted(d)) => {
                    let recorded = replaced
                        .filter(|c| c.snapshot_chain == d.snapshot_chain)
                        .and_then(|c| match d.generation.cmp(&c.generation) {
                            std::cmp::Ordering::Equal => c.anchor.as_ref(),
                            std::cmp::Ordering::Less => c.floor.as_ref(),
                            std::cmp::Ordering::Greater => None,
                        });
                    recorded
                        .and_then(as_stream)
                        .ok_or_else(|| unknown(d.generation))?
                }
            };
            low = match low {
                None => Some((sink.id.clone(), held)),
                Some((id, l)) => match self.engine.stream_order(&held, &l) {
                    CheckpointOrder::Before => Some((sink.id.clone(), held)),
                    CheckpointOrder::After | CheckpointOrder::Equal => {
                        Some((id, l))
                    }
                    CheckpointOrder::Incomparable => {
                        return Err(DriverError::IncomparableAcks {
                            first: id,
                            second: sink.id.clone(),
                        });
                    }
                },
            };
        }
        match low {
            None => Ok(None),
            Some((sink, raw)) => {
                self.engine.stream_engine_anchor(&raw).map(Some).ok_or_else(
                    || DriverError::Foreign {
                        sink,
                        chain: replaced
                            .map(|c| c.snapshot_chain.clone())
                            .unwrap_or_default(),
                    },
                )
            }
        }
    }

    /// What the replacement of point-in-time generation `g`, whose read
    /// view was lost, carries of it ([`GenerationControl::carry`]): every
    /// sink of its frozen cohort must hold a copy position of `g` (the
    /// lowest one by publish order shows what all of them received whole),
    /// or, when `g` carried tables itself, `g`'s start or a position of the
    /// generation `g` carried from (they hold what `g` carried). Anything
    /// else - a sink without a position, before `g`, of another chain or
    /// anchor, or without a copy cursor - carries nothing. An unsealed `g`
    /// (no sink can have entered it) passes its own carry on.
    async fn carry(
        &self,
        g: &GenerationControl,
    ) -> Result<Option<crate::snapshot_queue::Carry>, DriverError> {
        use crate::snapshot_position::CopyProgress;
        if !g.strategy.is_point_in_time()
            || g.config_fingerprint != self.config_fingerprint
            || g.policy.digest != self.policy.digest
            || !g.lineage.stable_matches(&self.lineage)
        {
            return Ok(None);
        }
        if !g.plan.sealed {
            return Ok(g.carry.clone());
        }
        let Some(anchor) = g.anchor.as_ref().and_then(|a| (self.anchor_of)(a))
        else {
            return Ok(None);
        };
        let from = g.carry.as_ref().map(|c| c.from);
        let mut low: Option<CopyProgress> = None;
        let mut started = false;
        for sink in &g.policy.sinks {
            let Some(raw) = self.stored(&sink.id).await? else {
                return Ok(None);
            };
            match classify_stored(self.engine, &raw) {
                Some(Classified::Incomplete(i))
                    if i.snapshot_chain.as_deref()
                        == Some(g.snapshot_chain.as_str())
                        && i.generation == Some(g.generation)
                        && i.anchor == anchor
                        && i.copy.is_some() =>
                {
                    let copy = i.copy.expect("checked");
                    match &low {
                        Some(l) if l.seq < copy.seq => {}
                        Some(l) if l.seq == copy.seq => {
                            if l.cursor != copy.cursor {
                                return Ok(None);
                            }
                        }
                        _ => low = Some(copy),
                    }
                }
                Some(Classified::Adopted(d))
                    if d.snapshot_chain == g.snapshot_chain
                        && d.generation == g.generation =>
                {
                    started = true;
                }
                Some(Classified::Incomplete(i))
                    if from.is_some()
                        && i.snapshot_chain.as_deref()
                            == Some(g.snapshot_chain.as_str())
                        && i.generation == from =>
                {
                    started = true;
                }
                Some(Classified::Adopted(d))
                    if from.is_some()
                        && d.snapshot_chain == g.snapshot_chain
                        && Some(d.generation) == from =>
                {
                    started = true;
                }
                _ => return Ok(None),
            }
        }
        let cursor = if started { None } else { low.map(|l| l.cursor) };
        if cursor.is_none() && g.carry.is_none() {
            return Ok(None);
        }
        Ok(Some(crate::snapshot_queue::Carry {
            from: g.generation,
            cursor,
        }))
    }

    async fn replace(
        &self,
        stored: &Stored,
        old: u64,
        by_recovery: bool,
        why: Allocation,
    ) -> Result<StartOutcome, DriverError> {
        // A full refresh `resnapshot` authorized stays one until its start
        // barrier moved every sink into it: the sinks' older positions are
        // what the source no longer has.
        let (floor, allocation) = match stored {
            Stored::Current { control, .. }
                if control.allocation == Some(AllocationMark::Recovery)
                    && control.floor.is_none()
                    && control.adoption
                        != crate::snapshot_queue::Adoption::Done =>
            {
                (None, Some(AllocationMark::Recovery))
            }
            Stored::Current { control, .. } => {
                (self.floor(Some(control)).await?, None)
            }
            Stored::Legacy { .. } => (None, None),
        };
        // Only a lost read view carries, and only over a held floor: the
        // replacement's stream then starts no later than the replaced
        // generation's anchor, before every carried table's copy.
        let carry = match stored {
            Stored::Current { control, .. }
                if why == Allocation::ViewLost && floor.is_some() =>
            {
                self.carry(control).await?
            }
            _ => None,
        };
        let earlier = match stored {
            Stored::Current { control, .. } => {
                control.carry.as_ref().map(|c| c.from)
            }
            Stored::Legacy { .. } => None,
        };
        let kept = carry.as_ref().map(|c| c.from);
        let (version, control) = self
            .store
            .replace_held(
                stored,
                &self.lineage,
                self.config_fingerprint,
                self.policy.clone(),
                by_recovery,
                floor,
                allocation,
                carry,
            )
            .await?;
        // Every plan but the one the replacement carries from.
        for g in std::iter::once(old).chain(earlier) {
            if Some(g) != kept {
                reclaim_plan(self.store, self.source_id, g).await;
            }
        }
        Ok(StartOutcome::Snapshot {
            version,
            control,
            why,
        })
    }
}

/// The policy frontier over the frozen cohort (design section 6.2): `Some`
/// with what justified completion when it covers the terminal.
///
/// Fails closed: the policy must validate, and the acknowledgements that
/// decide (every acknowledgement, under quorum, since all of them rank) must
/// be mutually ordered. Two incomparable acknowledgements are never treated
/// as equal, whatever each of them is relative to the anchor.
pub fn frontier<E: EngineOrder>(
    engine: &E,
    policy: &PolicySnapshot,
    states: &[(String, SinkState, Option<Vec<u8>>)],
) -> Result<Option<Completion>, DriverError> {
    use deltaforge_core::CheckpointOrder;
    policy.validate().map_err(QueueError::InvalidPolicy)?;
    let at = |id: &str| {
        states
            .iter()
            .find(|(s, _, _)| s == id)
            .filter(|(_, st, _)| *st == SinkState::AtOrPast)
            .and_then(|(_, _, raw)| raw.clone())
    };
    let acks: Vec<(String, Vec<u8>)> = policy
        .sinks
        .iter()
        .filter_map(|s| at(&s.id).map(|raw| (s.id.clone(), raw)))
        .collect();
    let deciding: Vec<&(String, Vec<u8>)> = match policy.mode {
        PolicyMode::All => {
            if acks.len() != policy.sinks.len() {
                return Ok(None);
            }
            acks.iter().collect()
        }
        PolicyMode::Required => {
            let required: Vec<&str> = policy
                .sinks
                .iter()
                .filter(|s| s.required)
                .map(|s| s.id.as_str())
                .collect();
            let got: Vec<&(String, Vec<u8>)> = acks
                .iter()
                .filter(|(id, _)| required.contains(&id.as_str()))
                .collect();
            if got.len() != required.len() {
                return Ok(None);
            }
            got
        }
        PolicyMode::Quorum => {
            // `validate` proved 1 <= quorum <= cohort size.
            let q = policy.quorum.unwrap_or(u32::MAX) as usize;
            if acks.len() < q {
                return Ok(None);
            }
            acks.iter().collect()
        }
    };
    // Every pair must be ordered before anything is ranked.
    let ordering = |x: &[u8], y: &[u8]| match crate::snapshot_position::order(
        engine, x, y,
    ) {
        CheckpointOrder::Before => Some(std::cmp::Ordering::Less),
        CheckpointOrder::After => Some(std::cmp::Ordering::Greater),
        CheckpointOrder::Equal => Some(std::cmp::Ordering::Equal),
        CheckpointOrder::Incomparable => None,
    };
    for (i, x) in deciding.iter().enumerate() {
        for y in &deciding[i + 1..] {
            if ordering(&x.1, &y.1).is_none() {
                return Err(DriverError::IncomparableAcks {
                    first: x.0.clone(),
                    second: y.0.clone(),
                });
            }
        }
    }
    let mut ranked = deciding;
    // Highest first.
    ranked.sort_by(|a, b| {
        ordering(&b.1, &a.1).expect("every pair was proven ordered")
    });
    let frontier = match policy.mode {
        // The quorum's position is the q-th highest acknowledged one.
        PolicyMode::Quorum => {
            ranked.get(policy.quorum.unwrap_or(u32::MAX) as usize - 1)
        }
        // Otherwise the lowest deciding one (none: no sink is required).
        _ => ranked.last(),
    };
    Ok(Some(Completion {
        acks: acks.iter().map(|(id, _)| id.clone()).collect(),
        frontier: frontier
            .map(|(_, raw)| String::from_utf8_lossy(raw).into_owned())
            .unwrap_or_default(),
    }))
}

/// Where resumed online generation `control` continues (see
/// [`ChunkedResume`]), from every sink of its frozen cohort. Fails closed:
/// a sink outside the generation, or two positions not ordered.
pub async fn chunked_resume<E: EngineOrder>(
    input: &StartInput<'_, E>,
    control: &GenerationControl,
) -> Result<ChunkedResume, DriverError> {
    use deltaforge_core::CheckpointOrder;
    let mut at_start = false;
    let mut held: Vec<(
        String,
        Vec<u8>,
        crate::snapshot_position::ChunkCursor,
    )> = Vec::new();
    let mut seq = 0u64;
    for sink in &control.policy.sinks {
        let raw = input.stored(&sink.id).await?;
        let foreign = || DriverError::Foreign {
            sink: sink.id.clone(),
            chain: control.snapshot_chain.clone(),
        };
        match raw.as_deref().map(|r| classify_stored(input.engine, r)) {
            Some(Some(Classified::Adopted(d)))
                if d.snapshot_chain == control.snapshot_chain
                    && d.generation == control.generation =>
            {
                at_start = true;
            }
            Some(Some(Classified::Progress(p)))
                if p.snapshot_chain == control.snapshot_chain
                    && p.generation == control.generation =>
            {
                seq = seq.max(p.seq);
                held.push((
                    sink.id.clone(),
                    raw.expect("classified bytes"),
                    p.cursor,
                ));
            }
            _ => return Err(foreign()),
        }
    }
    let order = |a: &[u8], b: &[u8]| {
        crate::snapshot_position::order(input.engine, a, b)
    };
    let mut low: Option<usize> = None;
    let mut high: Option<usize> = None;
    for (i, (sink, raw, _)) in held.iter().enumerate() {
        for (other, other_raw, _) in &held[i + 1..] {
            if order(raw, other_raw) == CheckpointOrder::Incomparable {
                return Err(DriverError::IncomparableAcks {
                    first: sink.clone(),
                    second: other.clone(),
                });
            }
        }
        if low.is_none_or(|l| order(raw, &held[l].1) == CheckpointOrder::Before)
        {
            low = Some(i);
        }
        if high.is_none_or(|h| order(raw, &held[h].1) == CheckpointOrder::After)
        {
            high = Some(i);
        }
    }
    let (from, cursor) = match (at_start, low) {
        (false, Some(l)) => (Some(held[l].1.clone()), held[l].2.clone()),
        _ => (None, crate::snapshot_position::ChunkCursor::default()),
    };
    Ok(ChunkedResume {
        from,
        cursor,
        hold: high.map(|h| held[h].1.clone()),
        seq,
    })
}

/// Decide what a start does (design section 4).
pub async fn decide_start<E: EngineOrder>(
    input: &StartInput<'_, E>,
) -> Result<StartOutcome, DriverError> {
    input.policy.validate().map_err(QueueError::InvalidPolicy)?;
    let never = input.mode == SnapshotMode::Never;
    let stored = match input.store.read().await? {
        None => {
            // No generation was ever allocated: mode `never`, or (mode
            // `initial` snapshots only a source with no checkpoint) a source
            // that has been streaming without a snapshot, keeps streaming;
            // mode `always` snapshots.
            // Snapshot positions without their control record: the
            // snapshot state was lost; nothing proves where they stand.
            if let Some(sink) =
                input.snapshot_position_without_control().await?
            {
                return Err(DriverError::StateMissing { sink });
            }
            if never
                || (input.mode == SnapshotMode::Initial
                    && input.streams_without_snapshot().await?)
            {
                return Ok(StartOutcome::Stream {
                    lagging: Vec::new(),
                    completed_now: None,
                });
            }
            let floor = input.floor(None).await?;
            let (version, control) = input
                .store
                .allocate_first_held(
                    input.lineage.clone(),
                    input.config_fingerprint,
                    input.policy.clone(),
                    floor,
                )
                .await?;
            return Ok(StartOutcome::Snapshot {
                version,
                control,
                why: Allocation::First,
            });
        }
        Some(s @ Stored::Legacy { .. }) => {
            return decide_legacy(input, &s).await;
        }
        Some(s) => s,
    };
    let Stored::Current { version, control } = &stored else {
        unreachable!("legacy handled above");
    };
    if let Some(b) = &control.blocked {
        return Err(DriverError::Blocked {
            generation: control.generation,
            reason: b.reason.clone(),
        });
    }
    let drift = control.policy.digest != input.policy.digest;
    match control.state {
        State::Completed => {
            if input.mode == SnapshotMode::Always {
                return input
                    .replace(
                        &stored,
                        control.generation,
                        true,
                        Allocation::Always,
                    )
                    .await;
            }
            let lagging = lagging(input, control).await?;
            Ok(StartOutcome::Stream {
                lagging,
                completed_now: None,
            })
        }
        State::RowsProduced => {
            if drift {
                if never {
                    return Err(DriverError::NeverIncomplete {
                        generation: control.generation,
                    });
                }
                return input
                    .replace(
                        &stored,
                        control.generation,
                        false,
                        Allocation::PolicyChanged,
                    )
                    .await;
            }
            match try_complete(input, *version, control).await? {
                // Mode `always` snapshots at every start: the generation
                // just completed is replaced like any completed one.
                Some(completed) if input.mode == SnapshotMode::Always => {
                    let Some(now) = input.store.read().await? else {
                        return Err(DriverError::Queue(
                            QueueError::InvalidTransition(
                                "the control record vanished".into(),
                            ),
                        ));
                    };
                    input
                        .replace(
                            &now,
                            completed.generation,
                            true,
                            Allocation::Always,
                        )
                        .await
                }
                Some(completed) => {
                    let lagging = lagging(input, &completed).await?;
                    Ok(StartOutcome::Stream {
                        lagging,
                        completed_now: Some(completed),
                    })
                }
                None if never => Err(DriverError::NeverIncomplete {
                    generation: control.generation,
                }),
                // An online generation whose terminal no sink took yet
                // produces its rows again from the sinks' progress.
                None if input.resumes(control).await? => {
                    Ok(StartOutcome::Resume {
                        version: *version,
                        control: (**control).clone(),
                    })
                }
                None => {
                    input
                        .replace(
                            &stored,
                            control.generation,
                            false,
                            Allocation::ViewLost,
                        )
                        .await
                }
            }
        }
        State::Allocated | State::Running => {
            if never {
                return Err(DriverError::NeverIncomplete {
                    generation: control.generation,
                });
            }
            if control.state == State::Running && input.resumes(control).await?
            {
                return Ok(StartOutcome::Resume {
                    version: *version,
                    control: (**control).clone(),
                });
            }
            // A recovery allocation nothing has run yet is this start's to
            // run, in place: no run, no plan item, and the lineage,
            // configuration and policy it froze are still the source's.
            // Anything else is replaced like any interrupted generation.
            if control.state == State::Allocated
                && control.allocation == Some(AllocationMark::Recovery)
                && control.run.is_none()
                && !drift
                && control.config_fingerprint == input.config_fingerprint
                && control.lineage.stable_matches(&input.lineage)
                && !input.store.has_items(control.generation).await?
            {
                return Ok(StartOutcome::Snapshot {
                    version: *version,
                    control: (**control).clone(),
                    why: Allocation::Recovery,
                });
            }
            let why = if drift {
                Allocation::PolicyChanged
            } else {
                Allocation::ViewLost
            };
            input.replace(&stored, control.generation, false, why).await
        }
    }
}

/// Where one sink stands against a legacy snapshot (design section 10, the
/// #131 rules): its completion proven by the engine's completion mark of
/// the legacy generation at exactly the anchor, an unmarked position at
/// exactly the anchor where the engine counts that, or a position strictly
/// after it. Anything else - a snapshot position, another mark, a position
/// at, before or incomparable with the anchor - proves nothing. A position
/// of an unknown format is refused.
pub fn legacy_state<E: EngineOrder>(
    engine: &E,
    raw: Option<&[u8]>,
    anchor: &E::Anchor,
    mark_generation: Option<u64>,
) -> SinkState {
    use deltaforge_core::CheckpointOrder::{Before, Equal};
    let Some(raw) = raw else {
        return SinkState::Behind;
    };
    match classify_stored(engine, raw) {
        None => SinkState::Foreign,
        Some(
            Classified::Incomplete(_)
            | Classified::Adopted(_)
            | Classified::Progress(_),
        ) => SinkState::Behind,
        Some(Classified::Stream) => {
            let order = engine.anchor_vs_stream(anchor, raw);
            let proven = match engine.completion_mark(raw) {
                Some((None, g)) => Some(g) == mark_generation && order == Equal,
                Some(_) => false,
                None => {
                    order == Before
                        || (order == Equal
                            && engine.unmarked_completion_at_anchor())
                }
            };
            if proven {
                SinkState::AtOrPast
            } else {
                SinkState::Behind
            }
        }
    }
}

/// A start over a legacy (pre-queue) control record (design section 10):
/// lineage verified first; a completion proven by the sink checkpoints over
/// the configured policy upgrades it in place to `completed` in a new chain;
/// anything else (no trusted anchor, no proof, or mode `always`) is replaced
/// by the next generation in a new chain - one full recopy; mode `never`
/// refuses an unproven one. An unclassifiable one is refused, untouched.
async fn decide_legacy<E: EngineOrder>(
    input: &StartInput<'_, E>,
    stored: &Stored,
) -> Result<StartOutcome, DriverError> {
    let Stored::Legacy { record, .. } = stored else {
        unreachable!("a legacy record");
    };
    let default = LegacyProof::default();
    let proof = input.legacy.unwrap_or(&default);
    if let Some(why) = &proof.refused {
        return Err(DriverError::Legacy(why.clone()));
    }
    if !record.lineage.stable_matches(&input.lineage) {
        return Err(QueueError::ForeignLineage {
            generation: record.generation,
        }
        .into());
    }
    if input.mode != SnapshotMode::Always
        && let Some((anchor, engine_anchor)) = &proof.anchor
    {
        let mut states = Vec::new();
        for sink in &input.policy.sinks {
            let raw = input.stored(&sink.id).await?;
            let state = legacy_state(
                input.engine,
                raw.as_deref(),
                anchor,
                proof.mark_generation,
            );
            if state == SinkState::Foreign {
                return Err(DriverError::Foreign {
                    sink: sink.id.clone(),
                    chain: "(legacy)".into(),
                });
            }
            states.push((sink.id.clone(), state, raw));
        }
        if let Some(completion) =
            frontier(input.engine, &input.policy, &states)?
            && !completion.acks.is_empty()
        {
            let (_, completed) = input
                .store
                .upgrade_completed_legacy(
                    stored,
                    &input.lineage,
                    input.config_fingerprint,
                    input.policy.clone(),
                    completion,
                    engine_anchor.clone(),
                )
                .await?;
            tracing::info!(
                source_id = %input.source_id,
                generation = completed.generation,
                snapshot_chain = %completed.snapshot_chain,
                "a legacy snapshot proven complete by the sink checkpoints: \
                 upgraded in place, not copied again"
            );
            let lagging = lagging(input, &completed).await?;
            return Ok(StartOutcome::Stream {
                lagging,
                completed_now: Some(completed),
            });
        }
    }
    if input.mode == SnapshotMode::Never {
        return Err(DriverError::LegacyUnproven {
            generation: record.generation,
            why: proof.unproven.clone().unwrap_or_else(|| {
                "the sink checkpoints do not prove its completion".into()
            }),
        });
    }
    tracing::warn!(
        source_id = %input.source_id,
        generation = record.generation,
        "a legacy snapshot without proof of its completion: one full recopy \
         as the next generation"
    );
    input
        .replace(stored, record.generation, false, Allocation::Legacy)
        .await
}

/// The configured sinks behind a completed generation.
pub async fn lagging<E: EngineOrder>(
    input: &StartInput<'_, E>,
    control: &GenerationControl,
) -> Result<Vec<String>, DriverError> {
    Ok(input
        .states(control, input.policy.sinks.iter().map(|s| s.id.as_str()))
        .await?
        .into_iter()
        .filter(|(_, st, _)| *st == SinkState::Behind)
        .map(|(id, _, _)| id)
        .collect())
}

/// Complete `control` (`rows_produced`) when the frozen policy's frontier
/// covers its terminal: the `completed` CAS records what justified it, and
/// the generation's plan is reclaimed. `None` while not covered.
pub async fn try_complete<E: EngineOrder>(
    input: &StartInput<'_, E>,
    version: u64,
    control: &GenerationControl,
) -> Result<Option<GenerationControl>, DriverError> {
    let states = input
        .states(control, control.policy.sinks.iter().map(|s| s.id.as_str()))
        .await?;
    let Some(completion) = frontier(input.engine, &control.policy, &states)?
    else {
        return Ok(None);
    };
    let terminal = control
        .terminal
        .as_ref()
        .map(|t| t.digest.clone())
        .unwrap_or_default();
    let (_, completed) = input
        .store
        .complete(
            version,
            control,
            &terminal,
            &control.policy.digest,
            completion,
        )
        .await?;
    reclaim_plan(input.store, input.source_id, completed.generation).await;
    reclaim_carried(input.store, input.source_id, &completed).await;
    Ok(Some(completed))
}

/// Delete generation `g`'s plan; a failure is logged (it is retried at the
/// next replacement or completion).
async fn reclaim_plan(store: &QueueStore, source_id: &str, g: u64) {
    if let Err(e) = store.reclaim(g).await {
        tracing::warn!(
            source_id = %source_id,
            generation = g,
            error = %e,
            "could not yet reclaim a snapshot generation's plan"
        );
    }
}

/// Once carrying generation `control` is sealed (its items marked), the
/// plan it carried from is no longer read: reclaim it.
pub async fn reclaim_carried(
    store: &QueueStore,
    source_id: &str,
    control: &GenerationControl,
) {
    if let Some(c) = &control.carry
        && control.plan.sealed
    {
        reclaim_plan(store, source_id, c.from).await;
    }
}

/// Wait until every sink of the generation's frozen cohort has passed its
/// start barrier (its stored checkpoint is the generation's start), then
/// record `adoption = done`. No row of the generation is published before
/// this returns. Cancellable.
pub async fn await_adoption<E: EngineOrder>(
    input: &StartInput<'_, E>,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<(u64, GenerationControl), DriverError> {
    let mut changes = checkpoints::CheckpointChanges::new(input.checkpoints);
    loop {
        changes.mark_seen();
        let Some(Stored::Current { version, control }) =
            input.store.read().await?
        else {
            return Err(DriverError::Queue(QueueError::InvalidTransition(
                "the control record changed during the start barrier".into(),
            )));
        };
        let mut all = true;
        for sink in &control.policy.sinks {
            let raw = input.stored(&sink.id).await?;
            let started = matches!(
                raw.as_deref().map(|r| classify_stored(input.engine, r)),
                Some(Some(Classified::Adopted(d)))
                    if d.snapshot_chain == control.snapshot_chain
                        && d.generation == control.generation
            );
            if !started {
                all = false;
                break;
            }
        }
        if all {
            let (v, c) = input.store.adoption_done(version, &control).await?;
            return Ok((v, c));
        }
        tokio::select! {
            _ = changes.changed() => {}
            _ = cancel.cancelled() => return Err(DriverError::Cancelled),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot_position::{
        encode, encode_adopted, encode_chained, encode_copied,
    };

    #[tokio::test]
    async fn a_start_reports_lagging_sinks_and_policy_replacements() {
        use deltaforge_core::incident::ReasonCode;
        use std::sync::Arc;
        let backend: storage::ArcStorageBackend =
            Arc::new(storage::MemoryStorageBackend::new());
        let store =
            storage::adapters::incidents::IncidentStore::new(backend, "p");
        let q = QueueStore::new(
            Arc::new(storage::MemoryStorageBackend::new()),
            "src",
        );
        let (_, completed) = q
            .allocate_first(
                crate::snapshot_queue::contract::lineage(),
                "fp",
                crate::snapshot_queue::contract::policy(),
            )
            .await
            .unwrap();
        report_start(
            &store,
            "src",
            &StartOutcome::Stream {
                lagging: vec!["kafka".into()],
                completed_now: None,
            },
            Some(&completed),
        )
        .await;
        let stored = q.read().await.unwrap().unwrap();
        let (v, replacement) = q
            .replace(
                &stored,
                &crate::snapshot_queue::contract::lineage(),
                "fp",
                crate::snapshot_queue::contract::policy(),
                false,
            )
            .await
            .unwrap();
        report_start(
            &store,
            "src",
            &StartOutcome::Snapshot {
                version: v,
                control: replacement,
                why: Allocation::PolicyChanged,
            },
            None,
        )
        .await;
        let reasons: Vec<ReasonCode> = store
            .list()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.reason_code)
            .collect();
        assert!(reasons.contains(&ReasonCode::SinkSnapshotIncomplete));
        assert!(reasons.contains(&ReasonCode::SnapshotReplaced));
        assert_eq!(reasons.len(), 2);
    }
    use deltaforge_core::CheckpointOrder;

    /// Anchors are numbers; streams are `{"p": n, "mark": [chain, g]?,
    /// "branch": name?}`. Streams on two different branches (two timelines
    /// forked after the anchor) are incomparable.
    struct T;
    fn p(raw: &[u8]) -> Option<u64> {
        serde_json::from_slice::<serde_json::Value>(raw).ok()?["p"].as_u64()
    }
    fn branch(raw: &[u8]) -> Option<String> {
        serde_json::from_slice::<serde_json::Value>(raw).ok()?["branch"]
            .as_str()
            .map(str::to_string)
    }
    impl EngineOrder for T {
        type Anchor = u64;
        fn stream_order(&self, a: &[u8], b: &[u8]) -> CheckpointOrder {
            if let (Some(x), Some(y)) = (branch(a), branch(b))
                && x != y
            {
                return CheckpointOrder::Incomparable;
            }
            match (p(a), p(b)) {
                (Some(a), Some(b)) => match a.cmp(&b) {
                    std::cmp::Ordering::Less => CheckpointOrder::Before,
                    std::cmp::Ordering::Equal => CheckpointOrder::Equal,
                    std::cmp::Ordering::Greater => CheckpointOrder::After,
                },
                _ => CheckpointOrder::Incomparable,
            }
        }
        fn anchor_stream(&self, a: &u64) -> Vec<u8> {
            stream(*a)
        }
        fn stream_engine_anchor(
            &self,
            s: &[u8],
        ) -> Option<crate::snapshot_queue::EngineAnchor> {
            p(s).map(|n| crate::snapshot_queue::EngineAnchor::Postgres {
                lsn: n.to_string(),
                timeline: None,
                chain: None,
                transition: None,
            })
        }
        fn anchor_vs_stream(&self, a: &u64, s: &[u8]) -> CheckpointOrder {
            self.stream_order(&stream(*a), s)
        }
        fn completion_mark(&self, s: &[u8]) -> Option<(Option<String>, u64)> {
            let v: serde_json::Value = serde_json::from_slice(s).ok()?;
            let m = v.get("mark")?;
            Some((m[0].as_str().map(str::to_string), m[1].as_u64()?))
        }
    }
    fn stream(p: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "p": p })).unwrap()
    }
    fn marked(p: u64, chain: &str, g: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "p": p, "mark": [chain, g] }))
            .unwrap()
    }
    fn st(raw: Option<&[u8]>) -> SinkState {
        sink_state(&T, raw, "c", 4, Some(&100), false)
    }

    fn forked(p: u64, b: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "p": p, "branch": b })).unwrap()
    }

    /// Two acknowledgements each past the anchor but on forked timelines:
    /// no policy that ranks both may complete on them.
    #[test]
    fn incomparable_acknowledgements_never_complete() {
        use crate::snapshot_queue::{PolicyMode, PolicySink};
        let (x, y) = (forked(101, "x"), forked(102, "y"));
        assert_eq!(st(Some(&x)), SinkState::AtOrPast);
        assert_eq!(st(Some(&y)), SinkState::AtOrPast);
        let states = vec![
            ("a".to_string(), st(Some(&x)), Some(x.clone())),
            ("b".to_string(), st(Some(&y)), Some(y.clone())),
        ];
        let sinks = |a_required| {
            vec![
                PolicySink {
                    id: "a".into(),
                    required: a_required,
                },
                PolicySink {
                    id: "b".into(),
                    required: true,
                },
            ]
        };
        for (mode, quorum) in [
            (PolicyMode::All, None),
            (PolicyMode::Required, None),
            (PolicyMode::Quorum, Some(1)),
            (PolicyMode::Quorum, Some(2)),
        ] {
            let policy = PolicySnapshot::new(mode, quorum, sinks(true));
            assert!(
                matches!(
                    frontier(&T, &policy, &states),
                    Err(DriverError::IncomparableAcks { .. })
                ),
                "{mode:?} {quorum:?}"
            );
        }
        // Only `b` decides under Required when `a` is optional.
        let policy =
            PolicySnapshot::new(PolicyMode::Required, None, sinks(false));
        let done = frontier(&T, &policy, &states).unwrap().unwrap();
        assert_eq!(done.frontier, String::from_utf8(y).unwrap());
        // Ordered acknowledgements rank: quorum 1 takes the highest.
        let (lo, hi) = (stream(101), stream(150));
        let ordered = vec![
            ("a".to_string(), st(Some(&lo)), Some(lo.clone())),
            ("b".to_string(), st(Some(&hi)), Some(hi.clone())),
        ];
        let q1 = PolicySnapshot::new(PolicyMode::Quorum, Some(1), sinks(true));
        let all = PolicySnapshot::new(PolicyMode::All, None, sinks(true));
        assert_eq!(
            frontier(&T, &q1, &ordered)
                .unwrap()
                .unwrap()
                .frontier
                .as_bytes(),
            hi.as_slice()
        );
        assert_eq!(
            frontier(&T, &all, &ordered)
                .unwrap()
                .unwrap()
                .frontier
                .as_bytes(),
            lo.as_slice()
        );
        // An invalid frozen policy decides nothing.
        let q3 = PolicySnapshot::new(PolicyMode::Quorum, Some(3), sinks(true));
        assert!(matches!(
            frontier(&T, &q3, &ordered),
            Err(DriverError::Queue(QueueError::InvalidPolicy(_)))
        ));
    }

    use crate::snapshot_queue::contract;
    use checkpoints::{CheckpointStore, MemCheckpointStore};
    use std::sync::Arc;

    fn mem() -> storage::ArcStorageBackend {
        Arc::new(storage::MemoryStorageBackend::new())
    }

    fn input<'a>(
        q: &'a QueueStore,
        ck: &'a MemCheckpointStore,
    ) -> StartInput<'a, T> {
        StartInput {
            store: q,
            engine: &T,
            checkpoints: ck,
            source_id: "src",
            lineage: contract::lineage(),
            config_fingerprint: "fp",
            policy: contract::policy(),
            mode: SnapshotMode::Initial,
            anchor_of: &|_| Some(100),
            legacy: None,
        }
    }

    /// Generation 1 sealed and running, owned by `run`.
    async fn running(q: &QueueStore, run: &str) -> (u64, GenerationControl) {
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let mut plan = crate::snapshot_queue::PlanDigest::default();
        plan.add("k", b"i");
        q.seal_and_run(
            v,
            &c,
            plan.seal(),
            EngineAnchor::Postgres {
                lsn: "100".into(),
                timeline: None,
                chain: None,
                transition: None,
            },
            run,
            0,
        )
        .await
        .unwrap()
    }

    /// A stream position at `p` with online progress of generation 1.
    fn progress_at(p: u64, seq: u64, table: &str, after: &str) -> Vec<u8> {
        let mark = crate::snapshot_position::Progress {
            format: crate::snapshot_position::PROGRESS_FORMAT,
            snapshot_chain: String::new(),
            generation: 1,
            anchor: 100u64,
            seq,
            cursor: crate::snapshot_position::ChunkCursor {
                issued: Some(table.into()),
                lanes: vec![crate::snapshot_position::LaneCursor {
                    item: table.into(),
                    after: Some(vec![Some(after.into())]),
                }],
            },
        };
        format!("{{\"p\":{p}{}}}", mark.members()).into_bytes()
    }

    /// An online generation, sealed and running under `run`, its cohort
    /// entered.
    async fn chunked(q: &QueueStore, run: &str) -> (u64, GenerationControl) {
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let mut plan = crate::snapshot_queue::PlanDigest::default();
        plan.add("k", b"i");
        let (v, c) = q
            .seal_and_run_as(
                v,
                &c,
                plan.seal(),
                EngineAnchor::Postgres {
                    lsn: "100".into(),
                    timeline: None,
                    chain: None,
                    transition: None,
                },
                run,
                0,
                crate::snapshot_queue::GenerationStrategy::Online,
            )
            .await
            .unwrap();
        q.adoption_done(v, &c).await.unwrap()
    }

    /// An interrupted online generation resumes at its sinks' lowest
    /// progress, holding chunks until the highest; the chain is the
    /// control record's.
    #[tokio::test]
    async fn an_interrupted_chunked_generation_resumes_at_its_sinks() {
        let ck = MemCheckpointStore::new().unwrap();
        let q = QueueStore::new(mem(), "src");
        let (_, c) = chunked(&q, "r1").await;
        let chain = c.snapshot_chain.clone();
        let at = |p: u64, seq: u64, after: &str| {
            String::from_utf8(progress_at(p, seq, "t", after))
                .unwrap()
                .replace(
                    r#""snapshot_chain":"""#,
                    &format!(r#""snapshot_chain":"{chain}""#),
                )
                .into_bytes()
        };
        let (low, high) = (at(150, 3, "30"), at(180, 5, "50"));
        ck.put_raw(&sink_key("src", "s3"), &low).await.unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &high).await.unwrap();
        let control = match decide_start(&input(&q, &ck)).await.unwrap() {
            StartOutcome::Resume { control, .. } => control,
            other => panic!("{other:?}"),
        };
        assert_eq!(control.generation, 1);
        let r = chunked_resume(&input(&q, &ck), &control).await.unwrap();
        assert_eq!(r.from.as_deref(), Some(low.as_slice()));
        assert_eq!(r.cursor.lanes[0].after, Some(vec![Some("30".to_string())]));
        assert_eq!(r.hold.as_deref(), Some(high.as_slice()));
        assert_eq!(r.seq, 5);
        // A sink still at the generation's start: the stream resumes at
        // the anchor, the copy at its beginning.
        let start = crate::snapshot_position::encode_adopted(&chain, 1, "d");
        ck.put_raw(&sink_key("src", "s3"), &start).await.unwrap();
        let r = chunked_resume(&input(&q, &ck), &control).await.unwrap();
        assert_eq!((r.from, r.cursor), (None, Default::default()));
        // A sink outside the generation fails closed.
        ck.put_raw(&sink_key("src", "s3"), br#"{"p":170}"#)
            .await
            .unwrap();
        assert!(matches!(
            chunked_resume(&input(&q, &ck), &control).await,
            Err(DriverError::Foreign { .. })
        ));
        // A changed configuration replaces it.
        let mut i = input(&q, &ck);
        i.config_fingerprint = "other";
        assert!(matches!(
            decide_start(&i).await.unwrap(),
            StartOutcome::Snapshot { .. }
        ));
    }

    /// Interrupted after its rows were produced and before completion: it
    /// resumes while no sink took its terminal, else it is replaced.
    #[tokio::test]
    async fn a_chunked_generation_past_its_rows_resumes_until_a_sink_took_its_terminal()
     {
        let ck = MemCheckpointStore::new().unwrap();
        let q = QueueStore::new(mem(), "src");
        let (v, c) = chunked(&q, "r1").await;
        let (_, c) = q.rows_produced(v, &c, "r1").await.unwrap();
        let chain = c.snapshot_chain.clone();
        let behind = String::from_utf8(progress_at(150, 3, "t", "30"))
            .unwrap()
            .replace(
                r#""snapshot_chain":"""#,
                &format!(r#""snapshot_chain":"{chain}""#),
            )
            .into_bytes();
        ck.put_raw(&sink_key("src", "s3"), &behind).await.unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &behind)
            .await
            .unwrap();
        assert!(matches!(
            decide_start(&input(&q, &ck)).await.unwrap(),
            StartOutcome::Resume { .. }
        ));
        // The optional sink took the terminal; the required one did not.
        let terminal = serde_json::to_vec(&serde_json::json!({
            "p": 200, "mark": [chain, 1]
        }))
        .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &terminal)
            .await
            .unwrap();
        assert!(matches!(
            decide_start(&input(&q, &ck)).await.unwrap(),
            StartOutcome::Snapshot {
                why: Allocation::ViewLost,
                ..
            }
        ));
    }

    /// Before its cohort entered it, or as a point-in-time generation, an
    /// interrupted generation is replaced.
    #[tokio::test]
    async fn only_an_entered_chunked_generation_resumes() {
        let ck = MemCheckpointStore::new().unwrap();
        let q = QueueStore::new(mem(), "src");
        running(&q, "r1").await;
        assert!(matches!(
            decide_start(&input(&q, &ck)).await.unwrap(),
            StartOutcome::Snapshot {
                why: Allocation::ViewLost,
                ..
            }
        ));
        let q = QueueStore::new(mem(), "src");
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let mut plan = crate::snapshot_queue::PlanDigest::default();
        plan.add("k", b"i");
        q.seal_and_run_as(
            v,
            &c,
            plan.seal(),
            EngineAnchor::Postgres {
                lsn: "100".into(),
                timeline: None,
                chain: None,
                transition: None,
            },
            "r1",
            0,
            crate::snapshot_queue::GenerationStrategy::Online,
        )
        .await
        .unwrap();
        assert!(matches!(
            decide_start(&input(&q, &ck)).await.unwrap(),
            StartOutcome::Snapshot {
                why: Allocation::ViewLost,
                ..
            }
        ));
    }

    /// An online generation's completing position stands where its stream
    /// was after the last chunk, at or after the anchor; its progress is
    /// behind it.
    #[test]
    fn a_chunked_completion_is_at_or_after_its_anchor() {
        let chunked =
            |raw: &[u8]| sink_state(&T, Some(raw), "c", 4, Some(&100), true);
        assert_eq!(chunked(&marked(100, "c", 4)), SinkState::AtOrPast);
        assert_eq!(chunked(&marked(250, "c", 4)), SinkState::AtOrPast);
        assert_eq!(chunked(&marked(90, "c", 4)), SinkState::Foreign);
        assert_eq!(st(Some(&marked(250, "c", 4))), SinkState::Foreign);
        let progress = |g: u64, anchor: u64| {
            let mark = crate::snapshot_position::Progress {
                format: crate::snapshot_position::PROGRESS_FORMAT,
                snapshot_chain: "c".to_string(),
                generation: g,
                anchor,
                seq: 1,
                cursor: Default::default(),
            };
            format!("{{\"p\":150{}}}", mark.members()).into_bytes()
        };
        assert_eq!(chunked(&progress(4, 100)), SinkState::Behind);
        assert_eq!(chunked(&progress(3, 50)), SinkState::Behind);
        assert_eq!(chunked(&progress(4, 101)), SinkState::Foreign);
        assert_eq!(chunked(&progress(5, 100)), SinkState::Foreign);
    }

    /// A blocked generation replaced by recovery (`resnapshot`): the next
    /// start runs that allocation in place; drift, a planned item or an
    /// ordinary allocation is replaced as before.
    #[tokio::test]
    async fn a_recovery_allocation_is_run_in_place_only_while_untouched() {
        use crate::snapshot_queue::{Blocked, recovery_successor};
        let ck = MemCheckpointStore::new().unwrap();
        // Blocked generation 1, replaced by recovery with generation 2.
        let recovered = |backend: storage::ArcStorageBackend| async move {
            let q = QueueStore::new(backend, "src");
            let (v, c) = running(&q, "a").await;
            let (v, c) = q
                .block(
                    v,
                    &c,
                    Blocked {
                        reason: "snapshot_anchor_unavailable".into(),
                        incident: "i".into(),
                        since_ms: 0,
                    },
                )
                .await
                .unwrap();
            let next = recovery_successor(&c, "fp", contract::policy());
            q.write_recovery(Some(v), &next).await.unwrap();
            (q, next)
        };
        let (q, next) = recovered(mem()).await;
        assert!(next.blocked.is_none());
        assert_eq!(next.adoption, crate::snapshot_queue::Adoption::Pending);
        match decide_start(&input(&q, &ck)).await.unwrap() {
            StartOutcome::Snapshot { control, why, .. } => {
                assert_eq!(why, Allocation::Recovery);
                assert_eq!(control, next, "run in place, unchanged");
            }
            other => panic!("{other:?}"),
        }
        // Drift of the policy or configuration: replaced (generation 3).
        for (fp, policy) in [
            ("other", contract::policy()),
            (
                "fp",
                PolicySnapshot::new(
                    PolicyMode::All,
                    None,
                    vec![crate::snapshot_queue::PolicySink {
                        id: "x".into(),
                        required: true,
                    }],
                ),
            ),
        ] {
            let (q, _) = recovered(mem()).await;
            let mut i = input(&q, &ck);
            i.config_fingerprint = fp;
            i.policy = policy;
            match decide_start(&i).await.unwrap() {
                StartOutcome::Snapshot { control, why, .. } => {
                    assert_ne!(why, Allocation::Recovery);
                    assert_eq!(control.generation, 3);
                }
                other => panic!("{other:?}"),
            }
        }
        // A plan item already written: replaced.
        let (q, next) = recovered(mem()).await;
        q.put_item(&next, &contract::item("t")).await.unwrap();
        match decide_start(&input(&q, &ck)).await.unwrap() {
            StartOutcome::Snapshot { why, .. } => {
                assert_eq!(why, Allocation::ViewLost)
            }
            other => panic!("{other:?}"),
        }
        // Recovery writes only a recovery allocation.
        let q = QueueStore::new(mem(), "src");
        let (v, c) = running(&q, "a").await;
        let mut plain = recovery_successor(&c, "fp", contract::policy());
        plain.allocation = None;
        assert!(q.write_recovery(Some(v), &plain).await.is_err());
    }

    /// Generation g of run A is replaced and owned by run B: A's owner
    /// check stops A, and B's control record stays byte-identical and
    /// unblocked, also when A then tries to block its own generation.
    #[tokio::test]
    async fn a_stale_publisher_never_touches_the_new_owner() {
        let backend = mem();
        let q = QueueStore::new(backend.clone(), "src");
        let incidents =
            storage::adapters::incidents::IncidentStore::new(mem(), "p");
        let (a_version, a) = running(&q, "run-a").await;
        let stored = q.read().await.unwrap().unwrap();
        let (v, next) = q
            .replace(
                &stored,
                &contract::lineage(),
                "fp",
                contract::policy(),
                false,
            )
            .await
            .unwrap();
        let mut plan = crate::snapshot_queue::PlanDigest::default();
        plan.add("k", b"i");
        let (_, b) = q
            .seal_and_run(
                v,
                &next,
                plan.seal(),
                EngineAnchor::Postgres {
                    lsn: "200".into(),
                    timeline: None,
                    chain: None,
                    transition: None,
                },
                "run-b",
                0,
            )
            .await
            .unwrap();
        let raw = |backend: storage::ArcStorageBackend| async move {
            backend
                .slot_get(
                    crate::snapshot_queue::CONTROL_NS,
                    &crate::snapshot_queue::control_key("src"),
                )
                .await
                .unwrap()
        };
        let before = raw(backend.clone()).await;

        let lost =
            owner_lost(&q, &incidents, "src", a.generation, "run-a").await;
        assert!(lost.is_some(), "A stops");
        block_generation(
            &q,
            &incidents,
            a.generation,
            Some("run-a"),
            a_version,
            &incidents::blocked(
                deltaforge_core::incident::ReasonCode::SnapshotAnchorUnavailable,
                "src",
                a.generation,
                "anchor_age",
            ),
        )
        .await
        .unwrap();
        assert_eq!(raw(backend.clone()).await, before, "byte-identical");
        let Some(Stored::Current { control, .. }) = q.read().await.unwrap()
        else {
            panic!("current")
        };
        assert!(control.blocked.is_none(), "B is not blocked");
        assert_eq!(control.run.as_deref(), Some("run-b"));
        // The incident is A's, not blocking.
        let open = incidents.list().await.unwrap();
        assert!(open.iter().any(|r| {
            r.reason_code
                == deltaforge_core::incident::ReasonCode::SnapshotStateInvalid
                && r.safety_state
                    == deltaforge_core::incident::SafetyState::RunningDegraded
        }));
        // B is still the owner.
        assert!(
            owner_lost(&q, &incidents, "src", b.generation, "run-b")
                .await
                .is_none()
        );

        // B itself blocks only at exactly the version it holds.
        let draft = incidents::blocked(
            deltaforge_core::incident::ReasonCode::SnapshotAnchorUnavailable,
            "src",
            b.generation,
            "anchor_age",
        );
        let Some(Stored::Current { version: held, .. }) =
            q.read().await.unwrap()
        else {
            panic!("current")
        };
        block_generation(
            &q,
            &incidents,
            b.generation,
            Some("run-b"),
            held - 1,
            &draft,
        )
        .await
        .unwrap();
        assert_eq!(raw(backend.clone()).await, before, "a stale version");
        block_generation(
            &q,
            &incidents,
            b.generation,
            Some("run-a"),
            held,
            &draft,
        )
        .await
        .unwrap();
        assert_eq!(raw(backend.clone()).await, before, "another run");
        block_generation(
            &q,
            &incidents,
            b.generation,
            Some("run-b"),
            held,
            &draft,
        )
        .await
        .unwrap();
        let Some(Stored::Current { control, .. }) = q.read().await.unwrap()
        else {
            panic!("current")
        };
        assert!(control.blocked.is_some(), "its exact version");
    }

    /// Mode `always`: a start that finds the rows produced and the policy
    /// covered completes the generation and still snapshots again.
    #[tokio::test]
    async fn mode_always_replaces_a_generation_it_just_completed() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = running(&q, "r").await;
        let (_, produced) = q.rows_produced(v, &c, "r").await.unwrap();
        ck.put_raw(
            &sink_key("src", "s3"),
            &marked(100, &produced.snapshot_chain, 1),
        )
        .await
        .unwrap();
        let mut always = input(&q, &ck);
        always.mode = SnapshotMode::Always;
        match decide_start(&always).await.unwrap() {
            StartOutcome::Snapshot { control, why, .. } => {
                assert_eq!(why, Allocation::Always);
                assert_eq!(control.generation, 2);
                assert_eq!(control.replaced, Some(1));
            }
            other => panic!("{other:?}"),
        }
    }

    /// Without a control record, a source streaming without a snapshot
    /// keeps streaming in mode `initial`; mode `always` snapshots.
    #[tokio::test]
    async fn only_mode_initial_keeps_a_snapshot_free_stream() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        ck.put_raw("src", &stream(500)).await.unwrap();
        assert!(matches!(
            decide_start(&input(&q, &ck)).await.unwrap(),
            StartOutcome::Stream { .. }
        ));
        assert!(q.read().await.unwrap().is_none());
        let mut always = input(&q, &ck);
        always.mode = SnapshotMode::Always;
        assert!(matches!(
            decide_start(&always).await.unwrap(),
            StartOutcome::Snapshot {
                why: Allocation::First,
                ..
            }
        ));
    }

    /// A legacy control record of generation 3 (status running) with
    /// `lineage`.
    async fn legacy_store(lineage: PersistedLineage) -> (QueueStore, Vec<u8>) {
        let backend = mem();
        let bytes = serde_json::to_vec(&serde_json::json!({
            "generation": 3,
            "lineage": lineage,
            "status": "running",
            "config_fingerprint": "old",
            "fingerprint_format": 2,
        }))
        .unwrap();
        backend
            .slot_create(
                crate::snapshot_queue::CONTROL_NS,
                &crate::snapshot_queue::control_key("src"),
                &bytes,
            )
            .await
            .unwrap();
        (QueueStore::new(backend, "src"), bytes)
    }

    async fn raw(q: &QueueStore) -> Option<Vec<u8>> {
        match q.read().await.unwrap() {
            Some(Stored::Legacy { record, .. }) => {
                Some(serde_json::to_vec(&record).unwrap())
            }
            _ => None,
        }
    }

    fn proof_at(anchor: u64, mark: Option<u64>) -> LegacyProof<u64> {
        LegacyProof {
            anchor: Some((
                anchor,
                EngineAnchor::Postgres {
                    lsn: anchor.to_string(),
                    timeline: None,
                    chain: None,
                    transition: None,
                },
            )),
            mark_generation: mark,
            ..Default::default()
        }
    }

    fn legacy_mark(p: u64, g: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({ "p": p, "mark": [null, g] }))
            .unwrap()
    }

    /// A legacy snapshot the sink checkpoints prove complete over the
    /// configured policy (the required sink strictly past its anchor) is
    /// upgraded in place to `completed` in a new chain, not copied again.
    #[tokio::test]
    async fn a_proven_legacy_snapshot_is_upgraded_in_place() {
        let (q, _) = legacy_store(contract::lineage()).await;
        let ck = MemCheckpointStore::new().unwrap();
        ck.put_raw(&sink_key("src", "s3"), &stream(150))
            .await
            .unwrap();
        let proof = proof_at(100, None);
        let mut i = input(&q, &ck);
        i.legacy = Some(&proof);
        match decide_start(&i).await.unwrap() {
            StartOutcome::Stream {
                completed_now: Some(c),
                lagging,
            } => {
                assert_eq!(c.state, State::Completed);
                assert_eq!((c.generation, c.legacy_through), (3, Some(3)));
                assert!(c.anchor.is_some());
                assert_eq!(c.completion.unwrap().acks, ["s3"]);
                assert_eq!(lagging, ["kafka"], "the optional sink is behind");
            }
            other => panic!("{other:?}"),
        }
    }

    /// The #131 completion mark proves the generation it names, at exactly
    /// the anchor; an unmarked position at the anchor proves nothing here.
    #[tokio::test]
    async fn a_legacy_mark_proves_only_its_generation_at_the_anchor() {
        for (raw, mark, proven) in [
            (legacy_mark(100, 3), Some(3), true),
            (legacy_mark(100, 2), Some(3), false),
            (legacy_mark(120, 3), Some(3), false),
            (legacy_mark(100, 3), None, false),
            (stream(100), Some(3), false),
        ] {
            let (q, _) = legacy_store(contract::lineage()).await;
            let ck = MemCheckpointStore::new().unwrap();
            ck.put_raw(&sink_key("src", "s3"), &raw).await.unwrap();
            let proof = proof_at(100, mark);
            let mut i = input(&q, &ck);
            i.legacy = Some(&proof);
            let upgraded = matches!(
                decide_start(&i).await.unwrap(),
                StartOutcome::Stream { .. }
            );
            assert_eq!(upgraded, proven, "{}", String::from_utf8_lossy(&raw));
        }
    }

    /// Without proof - no trusted anchor, or the sinks behind it - the
    /// legacy snapshot is copied once more as the next generation of a new
    /// chain; mode `always` does so even when proven; mode `never` refuses
    /// with the reason.
    #[tokio::test]
    async fn an_unproven_legacy_snapshot_is_copied_once_more() {
        let unproven = LegacyProof {
            unproven: Some("taken under the pre-hardening anchor".into()),
            ..Default::default()
        };
        let behind = proof_at(100, None);
        for (proof, sink) in [(&unproven, stream(150)), (&behind, stream(50))] {
            let (q, _) = legacy_store(contract::lineage()).await;
            let ck = MemCheckpointStore::new().unwrap();
            ck.put_raw(&sink_key("src", "s3"), &sink).await.unwrap();
            let mut i = input(&q, &ck);
            i.legacy = Some(proof);
            match decide_start(&i).await.unwrap() {
                StartOutcome::Snapshot { control, why, .. } => {
                    assert_eq!(why, Allocation::Legacy);
                    assert_eq!(control.generation, 4);
                    assert_eq!(control.legacy_through, Some(3));
                    assert_eq!(
                        control.adoption,
                        crate::snapshot_queue::Adoption::Pending
                    );
                }
                other => panic!("{other:?}"),
            }
        }
        let (q, _) = legacy_store(contract::lineage()).await;
        let ck = MemCheckpointStore::new().unwrap();
        ck.put_raw(&sink_key("src", "s3"), &stream(150))
            .await
            .unwrap();
        let proof = proof_at(100, None);
        let mut i = input(&q, &ck);
        i.legacy = Some(&proof);
        i.mode = SnapshotMode::Always;
        assert!(matches!(
            decide_start(&i).await.unwrap(),
            StartOutcome::Snapshot {
                why: Allocation::Legacy,
                ..
            }
        ));
        let (q, before) = legacy_store(contract::lineage()).await;
        let mut i = input(&q, &ck);
        i.legacy = Some(&unproven);
        i.mode = SnapshotMode::Never;
        let err = decide_start(&i).await.unwrap_err();
        assert!(err.to_string().contains("pre-hardening anchor"), "{err}");
        assert_eq!(raw(&q).await.unwrap(), {
            let v: serde_json::Value = serde_json::from_slice(&before).unwrap();
            let r: crate::snapshot_generation::SnapshotGenerationRecord =
                serde_json::from_value(v).unwrap();
            serde_json::to_vec(&r).unwrap()
        });
    }

    /// Unclassifiable legacy state, or another lineage's, is refused and
    /// left untouched.
    #[tokio::test]
    async fn unclassifiable_or_foreign_legacy_state_is_refused_untouched() {
        let refused = LegacyProof {
            refused: Some("anchor version 9".into()),
            ..Default::default()
        };
        let (q, _) = legacy_store(contract::lineage()).await;
        let before = raw(&q).await;
        let ck = MemCheckpointStore::new().unwrap();
        let mut i = input(&q, &ck);
        i.legacy = Some(&refused);
        assert!(matches!(
            decide_start(&i).await,
            Err(DriverError::Legacy(why)) if why.contains("anchor version 9")
        ));
        assert_eq!(raw(&q).await, before);

        let (q, _) = legacy_store(PersistedLineage::Postgres {
            system_identifier: 999,
        })
        .await;
        let before = raw(&q).await;
        let proof = proof_at(100, None);
        let mut i = input(&q, &ck);
        i.legacy = Some(&proof);
        assert!(matches!(
            decide_start(&i).await,
            Err(DriverError::Queue(QueueError::ForeignLineage { .. }))
        ));
        assert_eq!(raw(&q).await, before);
    }

    /// Snapshot positions without a control record fail the start closed.
    #[tokio::test]
    async fn snapshot_positions_without_their_control_record_fail_closed() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        ck.put_raw(&sink_key("src", "s3"), &stream(500))
            .await
            .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &encode_chained("c", 2, 100u64))
            .await
            .unwrap();
        assert!(matches!(
            decide_start(&input(&q, &ck)).await,
            Err(DriverError::StateMissing { sink }) if sink == "kafka"
        ));
        assert!(q.read().await.unwrap().is_none(), "nothing allocated");
    }

    /// The resume fold leaves a sink out only once the generation is
    /// durably completed and the sink is behind it.
    #[tokio::test]
    async fn only_a_completed_generation_excludes_its_lagging_sinks() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = running(&q, "r").await;
        let chain = c.snapshot_chain.clone();
        // kafka (optional) holds an incomplete position, s3 (required) is
        // still behind as well.
        ck.put_raw(
            &sink_key("src", "kafka"),
            &encode_chained(&chain, 1, 100u64),
        )
        .await
        .unwrap();
        ck.put_raw(&sink_key("src", "s3"), &encode_chained(&chain, 1, 100u64))
            .await
            .unwrap();
        assert!(resume_exclusions(&input(&q, &ck)).await.unwrap().is_empty());
        let (v, produced) = q.rows_produced(v, &c, "r").await.unwrap();
        assert!(
            resume_exclusions(&input(&q, &ck)).await.unwrap().is_empty(),
            "rows produced, the policy not covered"
        );
        assert!(
            try_complete(&input(&q, &ck), v, &produced)
                .await
                .unwrap()
                .is_none()
        );
        // The required sink reaches the terminal: completed, kafka behind.
        ck.put_raw(&sink_key("src", "s3"), &marked(100, &chain, 1))
            .await
            .unwrap();
        assert!(
            try_complete(&input(&q, &ck), v, &produced)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(
            resume_exclusions(&input(&q, &ck)).await.unwrap(),
            ["kafka"]
        );
    }

    #[test]
    fn a_sink_is_classified_against_the_generation() {
        use SinkState::*;
        assert_eq!(st(None), Behind);
        assert_eq!(st(Some(&encode_adopted("c", 4, "d"))), Behind);
        assert_eq!(st(Some(&encode_chained("c", 4, 100u64))), Behind);
        assert_eq!(st(Some(&encode_chained("c", 3, 50u64))), Behind);
        assert_eq!(st(Some(&encode(2, 50u64))), Behind, "legacy");
        assert_eq!(st(Some(&marked(100, "c", 4))), AtOrPast);
        assert_eq!(st(Some(&stream(101))), AtOrPast);
        assert_eq!(st(Some(&stream(100))), Behind, "at the anchor, unmarked");
        assert_eq!(st(Some(&stream(99))), Behind);
        assert_eq!(st(Some(&marked(50, "c", 3))), Behind);
    }

    #[test]
    fn a_foreign_sink_is_never_counted() {
        use SinkState::*;
        // Another chain, a later generation, this generation at another
        // anchor or marked elsewhere, an unknown format.
        assert_eq!(st(Some(&encode_chained("d", 4, 100u64))), Foreign);
        assert_eq!(st(Some(&encode_chained("c", 5, 100u64))), Foreign);
        assert_eq!(st(Some(&encode_chained("c", 4, 101u64))), Foreign);
        assert_eq!(st(Some(&encode_adopted("c", 5, "d"))), Foreign);
        assert_eq!(st(Some(&marked(101, "c", 4))), Foreign);
        assert_eq!(st(Some(&marked(100, "d", 4))), Foreign);
        assert_eq!(st(Some(&marked(100, "c", 5))), Foreign);
        assert_eq!(
            st(Some(
                br#"{"snapshot":{"format":9,"generation":1,"anchor":1}}"#
            )),
            Foreign
        );
    }

    /// [`input`] reading a control record's anchor as its LSN.
    fn by_lsn<'a>(
        q: &'a QueueStore,
        ck: &'a MemCheckpointStore,
    ) -> StartInput<'a, T> {
        StartInput {
            anchor_of: &|a| match a {
                EngineAnchor::Postgres { lsn, .. } => lsn.parse().ok(),
                EngineAnchor::Mysql { .. }
                | EngineAnchor::Mariadb { .. }
                | EngineAnchor::Mongodb { .. } => None,
            },
            ..input(q, ck)
        }
    }

    fn lsn(n: u64) -> EngineAnchor {
        EngineAnchor::Postgres {
            lsn: n.to_string(),
            timeline: None,
            chain: None,
            transition: None,
        }
    }

    async fn allocated(i: &StartInput<'_, T>) -> GenerationControl {
        match decide_start(i).await.unwrap() {
            StartOutcome::Snapshot { control, .. } => control,
            other => panic!("{other:?}"),
        }
    }

    /// An interrupted generation's replacement starts its stream where the
    /// sinks are: a sink inside it at its anchor, a sink still at a stream
    /// position before it at that position.
    #[tokio::test]
    async fn a_replacement_holds_the_lowest_sink_position() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (_, c) = running(&q, "r").await;
        ck.put_raw(
            &sink_key("src", "s3"),
            &encode_chained(&c.snapshot_chain, 1, 100u64),
        )
        .await
        .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &stream(80))
            .await
            .unwrap();
        let next = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(next.generation, 2);
        assert_eq!(next.floor, Some(lsn(80)));
        // A sink without a position does not count.
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (_, c) = running(&q, "r").await;
        ck.put_raw(
            &sink_key("src", "s3"),
            &encode_chained(&c.snapshot_chain, 1, 100u64),
        )
        .await
        .unwrap();
        assert_eq!(allocated(&by_lsn(&q, &ck)).await.floor, Some(lsn(100)));
    }

    /// A sink that entered the replaced generation (its start position)
    /// holds that generation's anchor; one that entered an older one holds
    /// the floor the replaced generation carried.
    #[tokio::test]
    async fn an_adopted_sink_holds_its_generations_anchor() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (_, c) = running(&q, "r").await;
        let chain = c.snapshot_chain.clone();
        ck.put_raw(&sink_key("src", "s3"), &encode_adopted(&chain, 1, "d"))
            .await
            .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &stream(300))
            .await
            .unwrap();
        let g2 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g2.floor, Some(lsn(100)));
        // Generation 2 is replaced before its anchor: s3 still holds
        // generation 1's start, whose anchor only g2's floor remembers.
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g3.generation, 3);
        assert_eq!(g3.floor, Some(lsn(100)));
    }

    /// Mode `always` re-snapshots from where the sinks are, and so does a
    /// first generation over a stream that ran without a snapshot; a first
    /// generation no sink has a position for has no floor.
    #[tokio::test]
    async fn mode_always_holds_the_sinks_stream_positions() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let mut always = by_lsn(&q, &ck);
        always.mode = SnapshotMode::Always;
        assert_eq!(allocated(&always).await.floor, None);

        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        ck.put_raw(&sink_key("src", "s3"), &stream(500))
            .await
            .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &stream(450))
            .await
            .unwrap();
        let mut always = by_lsn(&q, &ck);
        always.mode = SnapshotMode::Always;
        let first = allocated(&always).await;
        assert_eq!(first.floor, Some(lsn(450)));

        // Completed, then streamed on: the next `always` start.
        let (v, c) = running(&QueueStore::new(mem(), "x"), "r").await;
        let _ = (v, c);
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = running(&q, "r").await;
        let (_, produced) = q.rows_produced(v, &c, "r").await.unwrap();
        ck.put_raw(
            &sink_key("src", "s3"),
            &marked(100, &produced.snapshot_chain, 1),
        )
        .await
        .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &stream(700))
            .await
            .unwrap();
        let mut always = by_lsn(&q, &ck);
        always.mode = SnapshotMode::Always;
        let next = allocated(&always).await;
        assert_eq!(next.generation, 2);
        assert_eq!(next.floor, Some(lsn(100)));
    }

    /// A generation `resnapshot` allocated is a full refresh the operator
    /// authorized: replaced before its start barrier completed, its
    /// successor holds no floor either (the sinks' older positions are what
    /// the source no longer has).
    #[tokio::test]
    async fn a_resnapshot_stays_a_full_refresh_when_replaced() {
        use crate::snapshot_queue::{AllocationMark, recovery_successor};
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = running(&q, "a").await;
        let next = recovery_successor(&c, "fp", contract::policy());
        q.write_recovery(Some(v), &next).await.unwrap();
        q.put_item(&next, &contract::item("t")).await.unwrap();
        ck.put_raw(&sink_key("src", "s3"), &stream(80))
            .await
            .unwrap();
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g3.generation, 3);
        assert_eq!(g3.floor, None);
        assert_eq!(g3.allocation, Some(AllocationMark::Recovery));

        // Once every sink entered it, its replacement holds their floor.
        let q = QueueStore::new(mem(), "src");
        let (v, c) = running(&q, "a").await;
        let next = recovery_successor(&c, "fp", contract::policy());
        let v = q.write_recovery(Some(v), &next).await.unwrap();
        let (_, adopted) = q.adoption_done(v, &next).await.unwrap();
        q.put_item(&adopted, &contract::item("t")).await.unwrap();
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g3.floor, Some(lsn(80)));
        assert_eq!(g3.allocation, None);
    }

    /// Seal `c` over `tables` (`carried` ones marked), anchored at LSN 100,
    /// running under `run`.
    async fn sealed(
        q: &QueueStore,
        v: u64,
        c: &GenerationControl,
        tables: &[(&str, bool)],
    ) -> (u64, GenerationControl) {
        let mut plan = crate::snapshot_queue::PlanDigest::default();
        for (t, carried) in tables {
            let item = contract::item(t);
            let item = if *carried { item.carried() } else { item };
            let (key, bytes) = q.put_item(c, &item).await.unwrap();
            plan.add(&key, &bytes);
        }
        q.seal_and_run(v, c, plan.seal(), lsn(100), "r", 0)
            .await
            .unwrap()
    }

    fn copy_cursor(
        q: &QueueStore,
        g: u64,
        issued: &str,
        lanes: &[&str],
    ) -> crate::snapshot_position::ChunkCursor {
        crate::snapshot_position::ChunkCursor {
            issued: Some(q.item_key(g, "public", issued)),
            lanes: lanes
                .iter()
                .map(|t| crate::snapshot_position::LaneCursor {
                    item: q.item_key(g, "public", t),
                    after: None,
                })
                .collect(),
        }
    }

    async fn put(ck: &MemCheckpointStore, sink: &str, raw: &[u8]) {
        ck.put_raw(&sink_key("src", sink), raw).await.unwrap();
    }

    /// A point-in-time generation that lost its read view is replaced by
    /// one that carries the tables every sink received whole: the lowest
    /// sink's (by publish order) delivered set. Its plan is kept for the
    /// replacement's discovery.
    #[tokio::test]
    async fn a_replacement_carries_what_every_sink_received_whole() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let (_, c) =
            sealed(&q, v, &c, &[("a", false), ("b", false), ("c", false)])
                .await;
        let chain = c.snapshot_chain.clone();
        let low = copy_cursor(&q, 1, "b", &["b"]);
        let high = copy_cursor(&q, 1, "c", &[]);
        put(&ck, "s3", &encode_copied(&chain, 1, 100u64, 5, &low)).await;
        put(&ck, "kafka", &encode_copied(&chain, 1, 100u64, 7, &high)).await;
        let g2 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(
            g2.carry,
            Some(crate::snapshot_queue::Carry {
                from: 1,
                cursor: Some(low),
            })
        );
        assert!(q.has_items(1).await.unwrap(), "the carried plan is kept");
        let carry = g2.carry.clone().unwrap();
        assert!(q.carries(&carry, &contract::item("a")).await.unwrap());
        assert!(!q.carries(&carry, &contract::item("b")).await.unwrap());
        assert!(!q.carries(&carry, &contract::item("c")).await.unwrap());

        // Replaced again before it was sealed (no sink can have entered
        // it): its carry passes through, its own items are reclaimed.
        q.put_item(&g2, &contract::item("a").carried())
            .await
            .unwrap();
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g3.carry, Some(carry));
        assert!(!q.has_items(2).await.unwrap());
        assert!(q.has_items(1).await.unwrap());
    }

    /// Once sealed, a carrying generation no longer needs the plan it
    /// carried from. A sink that entered it but holds no copy position of
    /// it keeps only what it carried.
    #[tokio::test]
    async fn a_sink_at_the_start_keeps_only_what_the_generation_carried() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let (_, c) = sealed(&q, v, &c, &[("a", false), ("b", false)]).await;
        let chain = c.snapshot_chain.clone();
        let one = copy_cursor(&q, 1, "a", &[]);
        put(&ck, "s3", &encode_copied(&chain, 1, 100u64, 3, &one)).await;
        put(&ck, "kafka", &encode_copied(&chain, 1, 100u64, 3, &one)).await;
        let g2 = allocated(&by_lsn(&q, &ck)).await;
        let Some(Stored::Current { version, .. }) = q.read().await.unwrap()
        else {
            panic!("current")
        };
        let (_, g2) =
            sealed(&q, version, &g2, &[("a", true), ("b", false)]).await;
        reclaim_carried(&q, "src", &g2).await;
        assert!(!q.has_items(1).await.unwrap());

        put(&ck, "s3", &encode_adopted(&chain, 2, "d")).await;
        let b = copy_cursor(&q, 2, "b", &[]);
        put(&ck, "kafka", &encode_copied(&chain, 2, 100u64, 9, &b)).await;
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        let carry = g3.carry.clone().unwrap();
        assert_eq!((carry.from, carry.cursor.as_ref()), (2, None));
        assert!(q.carries(&carry, &contract::item("a")).await.unwrap());
        assert!(!q.carries(&carry, &contract::item("b")).await.unwrap());
    }

    /// A generation that carried tables itself passes them on only while
    /// every sink is inside it: a sink found at an older stream position (a
    /// reset checkpoint) holds none of them.
    #[tokio::test]
    async fn a_sink_outside_a_carrying_generation_carries_nothing() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let (v, c) = q
            .allocate_first(contract::lineage(), "fp", contract::policy())
            .await
            .unwrap();
        let (_, c) = sealed(&q, v, &c, &[("a", false)]).await;
        let chain = c.snapshot_chain.clone();
        let one = copy_cursor(&q, 1, "a", &[]);
        put(&ck, "s3", &encode_copied(&chain, 1, 100u64, 3, &one)).await;
        put(&ck, "kafka", &encode_copied(&chain, 1, 100u64, 3, &one)).await;
        let g2 = allocated(&by_lsn(&q, &ck)).await;
        let Some(Stored::Current { version, .. }) = q.read().await.unwrap()
        else {
            panic!("current")
        };
        let (_, g2) = sealed(&q, version, &g2, &[("a", true)]).await;
        assert!(g2.carry.is_some());
        put(&ck, "s3", &encode_adopted(&chain, 2, "d")).await;
        put(&ck, "kafka", &stream(80)).await;
        let g3 = allocated(&by_lsn(&q, &ck)).await;
        assert_eq!(g3.carry, None);
        assert!(!q.has_items(2).await.unwrap());
    }

    /// Nothing is carried unless every sink of the cohort holds a copy
    /// position of the replaced generation (or its start, when it carried
    /// something itself), the generation is point in time, and what it
    /// froze is still configured: then its plan is reclaimed as before.
    #[tokio::test]
    async fn nothing_is_carried_unless_every_sink_is_in_the_generation() {
        async fn case(
            kafka: Option<fn(&str) -> Vec<u8>>,
            fingerprint: &str,
        ) -> GenerationControl {
            let q = QueueStore::new(mem(), "src");
            let ck = MemCheckpointStore::new().unwrap();
            let (v, c) = q
                .allocate_first(contract::lineage(), "fp", contract::policy())
                .await
                .unwrap();
            let (_, c) = sealed(&q, v, &c, &[("a", false)]).await;
            let chain = c.snapshot_chain.clone();
            let all = copy_cursor(&q, 1, "a", &[]);
            put(&ck, "s3", &encode_copied(&chain, 1, 100u64, 3, &all)).await;
            if let Some(kafka) = kafka {
                put(&ck, "kafka", &kafka(&chain)).await;
            }
            let i = StartInput {
                config_fingerprint: fingerprint,
                ..by_lsn(&q, &ck)
            };
            let next = allocated(&i).await;
            assert_eq!(
                q.has_items(1).await.unwrap(),
                next.carry.is_some(),
                "the plan is kept only when carried from"
            );
            next
        }
        let copied: fn(&str) -> Vec<u8> = |chain| {
            let q = QueueStore::new(mem(), "src");
            encode_copied(chain, 1, 100u64, 4, &copy_cursor(&q, 1, "a", &[]))
        };
        assert!(case(Some(copied), "fp").await.carry.is_some());
        // Another configuration.
        assert_eq!(case(Some(copied), "fp2").await.carry, None);
        // A sink without a position, at a stream position before the
        // generation, at its start (it carried nothing), or at a position
        // without a copy cursor.
        assert_eq!(case(None, "fp").await.carry, None);
        assert_eq!(case(Some(|_| stream(80)), "fp").await.carry, None);
        assert_eq!(
            case(Some(|c| encode_adopted(c, 1, "d")), "fp").await.carry,
            None
        );
        assert_eq!(
            case(Some(|c| encode_chained(c, 1, 100u64)), "fp")
                .await
                .carry,
            None
        );
    }

    /// Sink positions that cannot be ordered hold no floor: refused.
    #[tokio::test]
    async fn unordered_sink_positions_refuse_the_replacement() {
        let q = QueueStore::new(mem(), "src");
        let ck = MemCheckpointStore::new().unwrap();
        let _ = running(&q, "r").await;
        ck.put_raw(&sink_key("src", "s3"), &forked(90, "x"))
            .await
            .unwrap();
        ck.put_raw(&sink_key("src", "kafka"), &forked(95, "y"))
            .await
            .unwrap();
        assert!(matches!(
            decide_start(&by_lsn(&q, &ck)).await,
            Err(DriverError::IncomparableAcks { .. })
        ));
        assert_eq!(
            q.read().await.unwrap().map(|s| match s {
                Stored::Current { control, .. } => control.generation,
                Stored::Legacy { .. } => 0,
            }),
            Some(1),
            "nothing written"
        );
    }
}

/// Raise what a start decided: a `sink_snapshot_incomplete` incident per
/// lagging sink, and `snapshot_replaced` when a changed policy replaced an
/// incomplete generation (an ordinary lost read view is only logged). A
/// failure to record an incident is logged, never fatal.
pub async fn report_start(
    store: &storage::adapters::incidents::IncidentStore,
    source_id: &str,
    outcome: &StartOutcome,
    completed: Option<&GenerationControl>,
) {
    let mut drafts = Vec::new();
    match outcome {
        StartOutcome::Stream { lagging, .. } => {
            if let Some(c) = completed {
                for sink in lagging {
                    drafts.push(incidents::sink_snapshot_incomplete(
                        source_id,
                        sink,
                        &c.snapshot_chain,
                        c.generation,
                    ));
                }
            }
        }
        StartOutcome::Snapshot { control, why, .. } => {
            match (why, control.replaced) {
                (Allocation::PolicyChanged, Some(old)) => {
                    drafts.push(incidents::snapshot_replaced(
                        source_id,
                        old,
                        "policy_changed",
                    ));
                }
                (Allocation::Legacy, Some(old)) => {
                    drafts.push(incidents::snapshot_replaced(
                        source_id,
                        old,
                        "legacy_recopy",
                    ));
                }
                (Allocation::Recovery, _) => tracing::info!(
                    source_id,
                    generation = control.generation,
                    "running the snapshot generation allocated by the \
                     recovery operation resnapshot: every table is copied again"
                ),
                (Allocation::ViewLost, Some(old)) => tracing::info!(
                    source_id,
                    replaced = old,
                    generation = control.generation,
                    "an incomplete snapshot generation lost its read view: the \
                 snapshot runs again as the next generation"
                ),
                _ => {}
            }
        }
        StartOutcome::Resume { control, .. } => tracing::info!(
            source_id,
            generation = control.generation,
            "resuming the online snapshot generation at its sinks' progress"
        ),
    }
    for draft in drafts {
        if let Err(e) = store.raise(&draft, 1).await {
            tracing::warn!(
                source_id,
                error = %format!("{e:#}"),
                "could not record a snapshot incident"
            );
        }
    }
}

/// Block generation `generation`, owned by `run`, at control `version`,
/// until an explicit resnapshot (design section 9.2): raise `draft`, then
/// record `blocked` (reason and incident) by one control CAS at exactly
/// that version. Anything else - a generation replaced, owned by another
/// run, at another version, completed or blocked - is left as it is, and
/// nothing is raised. A failure to record either is returned: the next start
/// runs the detection again before any decision.
pub async fn block_generation(
    store: &QueueStore,
    incidents: &storage::adapters::incidents::IncidentStore,
    generation: u64,
    run: Option<&str>,
    version: u64,
    draft: &deltaforge_core::incident::IncidentDraft,
) -> Result<(), DriverError> {
    let Some(Stored::Current {
        version: current,
        control,
    }) = store.read().await?
    else {
        return Ok(());
    };
    // Only the caller's own generation, owned by its own run (`None` before
    // it is sealed), at exactly the version it holds: never another owner's.
    if current != version
        || control.generation != generation
        || control.run.as_deref() != run
        || control.state == State::Completed
        || control.blocked.is_some()
    {
        return Ok(());
    }
    let raised = incidents.raise(draft, 1).await.map_err(|e| {
        DriverError::Checkpoint(format!("record the incident: {e:#}"))
    })?;
    // One CAS at that version; a lost race is not retried.
    store
        .block(
            version,
            &control,
            crate::snapshot_queue::Blocked {
                reason: draft.reason_code.as_str().to_string(),
                incident: raised.record().incident_id.to_string(),
                since_ms: chrono::Utc::now().timestamp_millis(),
            },
        )
        .await?;
    Ok(())
}

/// After a failure of a running generation (design section 8): whether
/// the control record still shows `generation` owned by `run`. When it
/// does not, another process took over: this (stale) process must stop. A
/// non-blocking `concurrent_owner` incident is raised and the control
/// record is never written - the current owner's work goes on. `None`:
/// still the owner.
pub async fn owner_lost(
    store: &QueueStore,
    incidents: &storage::adapters::incidents::IncidentStore,
    source_id: &str,
    generation: u64,
    run: &str,
) -> Option<String> {
    let current = match store.read().await {
        Ok(Some(Stored::Current { control, .. })) => Some(control),
        _ => None,
    };
    if let Some(c) = &current
        && c.generation == generation
        && c.run.as_deref() == Some(run)
    {
        return None;
    }
    let now = current.map_or_else(
        || "no readable control record".to_string(),
        |c| {
            format!("generation {} of run {:?} is current", c.generation, c.run)
        },
    );
    if let Err(e) = incidents
        .raise(&incidents::concurrent_owner(source_id, generation), 1)
        .await
    {
        tracing::warn!(source_id, error = %format!("{e:#}"), "could not record a snapshot incident");
    }
    Some(format!(
        "snapshot generation {generation} is no longer this run's ({now}): \
         another process owns the source's snapshot; this one stops"
    ))
}

/// The sinks the resume fold leaves out (design section 6.3): only after
/// the control record durably shows the current generation `completed`,
/// the sinks of the configuration classified behind it. Nothing otherwise.
pub async fn resume_exclusions<E: EngineOrder>(
    input: &StartInput<'_, E>,
) -> Result<Vec<String>, DriverError> {
    match input.store.read().await? {
        Some(Stored::Current { control, .. })
            if control.state == State::Completed =>
        {
            lagging(input, &control).await
        }
        _ => Ok(Vec::new()),
    }
}

/// Everything a generation start or completion check reads, owned (the
/// completion watcher outlives the start).
#[derive(Clone)]
pub struct GenerationInputs<E: EngineOrder> {
    pub queue: QueueStore,
    pub checkpoints: std::sync::Arc<dyn CheckpointStore>,
    pub source_id: String,
    pub lineage: PersistedLineage,
    pub fingerprint: String,
    pub policy: PolicySnapshot,
    pub mode: SnapshotMode,
    pub engine: E,
    /// A control record's anchor as the engine's anchor.
    pub anchor_of: fn(&EngineAnchor) -> Option<E::Anchor>,
    /// What the engine knows about a legacy snapshot.
    pub legacy: Option<LegacyProof<E::Anchor>>,
}

impl<E: EngineOrder> GenerationInputs<E> {
    pub fn input(&self) -> StartInput<'_, E> {
        StartInput {
            store: &self.queue,
            engine: &self.engine,
            checkpoints: self.checkpoints.as_ref(),
            source_id: &self.source_id,
            lineage: self.lineage.clone(),
            config_fingerprint: &self.fingerprint,
            policy: self.policy.clone(),
            mode: self.mode.clone(),
            anchor_of: &self.anchor_of,
            legacy: self.legacy.as_ref(),
        }
    }
}

/// Record `completed` once the frozen policy's frontier covers the
/// generation's terminal (design section 6.2), then report the sinks behind
/// it and leave them out of the resume fold. Ends with the source, or on
/// anything but `rows_produced`.
///
/// Durable completion is when the generation's anchor becomes the run's
/// capture boundary (`docs/design/startup-capture-boundary.md`): before it, a
/// failed run replaces the generation, so `capture` is published only then.
pub fn spawn_completion_watch<E>(
    inputs: GenerationInputs<E>,
    incidents: storage::adapters::incidents::IncidentStore,
    shared: crate::SnapshotCohortSlot,
    cancel: tokio_util::sync::CancellationToken,
    capture: (
        deltaforge_core::CaptureBoundary,
        deltaforge_core::CaptureStart,
    ),
) where
    E: EngineOrder + Clone + Send + Sync + 'static,
    E::Anchor: Send + Sync,
{
    tokio::spawn(async move {
        let mut changes =
            checkpoints::CheckpointChanges::new(inputs.checkpoints.as_ref());
        loop {
            changes.mark_seen();
            let input = inputs.input();
            match inputs.queue.read().await {
                Ok(Some(Stored::Current { version, control }))
                    if control.state == State::RowsProduced =>
                {
                    match try_complete(&input, version, &control).await {
                        Ok(Some(done)) => {
                            tracing::info!(
                                source_id = %inputs.source_id,
                                generation = done.generation,
                                "snapshot generation completed"
                            );
                            capture.0.publish(capture.1.clone());
                            let behind = lagging(&input, &done)
                                .await
                                .unwrap_or_default();
                            // Durably completed: the sinks behind it leave
                            // the resume fold.
                            shared
                                .lock()
                                .expect("not poisoned")
                                .set_resume_exclusions(behind.clone());
                            report_start(
                                &incidents,
                                &inputs.source_id,
                                &StartOutcome::Stream {
                                    lagging: behind,
                                    completed_now: Some(done.clone()),
                                },
                                Some(&done),
                            )
                            .await;
                            return;
                        }
                        Ok(None) => {}
                        Err(e) => {
                            tracing::warn!(
                                source_id = %inputs.source_id,
                                error = %e,
                                "snapshot completion check failed; the next \
                                 start decides"
                            );
                            return;
                        }
                    }
                }
                _ => return,
            }
            tokio::select! {
                _ = changes.changed() => {}
                _ = cancel.cancelled() => return,
            }
        }
    });
}

/// What a start decided, as an engine acts on it.
#[derive(Debug, Clone)]
pub enum Decided {
    /// Stream. `completed` is the completed generation, if any: the stream
    /// starts at its anchor when no sink holds a stream position yet.
    Stream {
        completed: Option<GenerationControl>,
    },
    /// Run this generation (allocated, its start barrier pending).
    Generation {
        version: u64,
        control: GenerationControl,
    },
    /// Resume this online generation (`running`, its run not yet this
    /// one's).
    Resume {
        version: u64,
        control: GenerationControl,
    },
}

/// Decide a start (design section 4) and act on the decision: raise its
/// incidents and set the resume exclusions in `shared` (only from a
/// durably completed generation; none for a new one).
pub async fn decide<E: EngineOrder>(
    inputs: &GenerationInputs<E>,
    incidents: &storage::adapters::incidents::IncidentStore,
    shared: &crate::SnapshotCohortSlot,
) -> Result<Decided, DriverError> {
    let input = inputs.input();
    let outcome = decide_start(&input).await?;
    let completed = match &outcome {
        StartOutcome::Stream { completed_now, .. } => match completed_now {
            Some(c) => Some(c.clone()),
            None => match inputs.queue.read().await? {
                Some(Stored::Current { control, .. }) => Some(*control),
                _ => None,
            },
        },
        StartOutcome::Snapshot { .. } | StartOutcome::Resume { .. } => None,
    };
    report_start(incidents, &inputs.source_id, &outcome, completed.as_ref())
        .await;
    let exclusions = match &outcome {
        StartOutcome::Stream { .. } => resume_exclusions(&input).await?,
        StartOutcome::Snapshot { .. } | StartOutcome::Resume { .. } => {
            Vec::new()
        }
    };
    shared
        .lock()
        .expect("not poisoned")
        .set_resume_exclusions(exclusions);
    Ok(match outcome {
        StartOutcome::Stream { .. } => Decided::Stream { completed },
        StartOutcome::Snapshot {
            version, control, ..
        } => {
            tracing::info!(
                source_id = %inputs.source_id,
                snapshot_chain = %control.snapshot_chain,
                generation = control.generation,
                "snapshot generation allocated"
            );
            Decided::Generation { version, control }
        }
        StartOutcome::Resume { version, control } => {
            Decided::Resume { version, control }
        }
    })
}

/// A driver refusal as the source's error: refusals about the stored
/// state are checkpoint errors (the source does not start).
pub fn source_error(
    source_id: &str,
    e: DriverError,
) -> deltaforge_core::SourceError {
    let msg = format!("source {source_id}: {e}");
    match e {
        DriverError::Blocked { .. }
        | DriverError::NeverIncomplete { .. }
        | DriverError::Foreign { .. }
        | DriverError::IncomparableAcks { .. }
        | DriverError::StateMissing { .. }
        | DriverError::Legacy(_)
        | DriverError::LegacyUnproven { .. }
        | DriverError::FloorUnknown { .. } => {
            deltaforge_core::SourceError::Checkpoint {
                details: msg.into(),
            }
        }
        DriverError::Cancelled => deltaforge_core::SourceError::Cancelled,
        _ => deltaforge_core::SourceError::Other(anyhow::anyhow!(msg)),
    }
}

/// Block allocated generation `generation` (at `version`, not yet run)
/// because its stream cannot start at the position its sinks hold
/// ([`GenerationControl::floor`]): the source no longer has the changes
/// after it (`class` `sinks_position_purged`), or it cannot be ordered
/// with the source's current position (`sinks_position_incomparable`).
/// Starting later would leave rows the sinks hold that the source deleted;
/// only an explicit `resnapshot` (a full refresh) continues.
pub async fn block_floor(
    store: &QueueStore,
    incidents: &storage::adapters::incidents::IncidentStore,
    source_id: &str,
    generation: u64,
    version: u64,
    class: &'static str,
) -> deltaforge_core::SourceError {
    let draft = incidents::blocked(
        deltaforge_core::incident::ReasonCode::SnapshotAnchorUnavailable,
        source_id,
        generation,
        class,
    );
    if let Err(e) =
        block_generation(store, incidents, generation, None, version, &draft)
            .await
    {
        tracing::warn!(
            source_id,
            generation,
            error = %e,
            "could not record the block; the next start detects it again"
        );
    }
    deltaforge_core::SourceError::Incompatible {
        details: format!(
            "source {source_id}: snapshot generation {generation} cannot \
             start its stream at the position its sinks hold ({class}); \
             starting later would keep rows the source deleted at the \
             sinks. It is blocked until an explicit resnapshot, a full \
             refresh of every sink"
        )
        .into(),
    }
}

/// What one guard check found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GuardFinding {
    Ok,
    Warn(&'static str),
    Block(&'static str),
}

/// The anchor-age bound: a warning at 80%, the limit blocks.
pub fn anchor_age_finding(
    age: std::time::Duration,
    max: std::time::Duration,
) -> GuardFinding {
    if age >= max {
        GuardFinding::Block("anchor_age")
    } else if age.as_millis() * 5 >= max.as_millis() * 4 {
        GuardFinding::Warn("anchor_age")
    } else {
        GuardFinding::Ok
    }
}

/// The binlog (or other source log) retention against the anchor's age: a
/// warning once the anchor is older than 80% of the retention.
pub fn retention_finding(
    age: std::time::Duration,
    retention: Option<std::time::Duration>,
) -> GuardFinding {
    match retention {
        Some(r) if !r.is_zero() && age.as_millis() * 5 >= r.as_millis() * 4 => {
            GuardFinding::Warn("log_retention")
        }
        _ => GuardFinding::Ok,
    }
}

/// The incidents the generation driver's decisions raise.
pub mod incidents {
    use deltaforge_core::incident::{
        ActionCode, CauseCode, Component, EvidenceKey as K, IncidentDraft,
        ReasonCode, Retryability, SafetyState,
    };

    /// A sink behind a completed generation: non-blocking, the sink needs a
    /// fresh baseline (design section 6.3).
    pub fn sink_snapshot_incomplete(
        source_id: &str,
        sink: &str,
        chain: &str,
        generation: u64,
    ) -> IncidentDraft {
        IncidentDraft::new(
            ReasonCode::SinkSnapshotIncomplete,
            Component::Sink {
                id: sink.to_string(),
            },
            Retryability::OperatorAction,
            SafetyState::RunningDegraded,
            CauseCode::SinkOther,
        )
        .discriminate("snapshot_chain", chain)
        .discriminate("generation", generation.to_string())
        .with_evidence(|e| {
            e.text(K::SourceId, source_id)
                .text(K::SinkId, sink)
                .text(K::SnapshotChain, chain)
                .text(K::ExpectedGeneration, &generation.to_string());
        })
        .with_actions(&[ActionCode::RebootstrapSink])
    }

    /// An incomplete generation replaced by the next one: non-blocking.
    pub fn snapshot_replaced(
        source_id: &str,
        generation: u64,
        class: &str,
    ) -> IncidentDraft {
        IncidentDraft::new(
            ReasonCode::SnapshotReplaced,
            Component::Source {
                id: source_id.to_string(),
            },
            Retryability::AutoRetry,
            SafetyState::RunningDegraded,
            CauseCode::SourceOther,
        )
        .discriminate("generation", generation.to_string())
        .with_evidence(|e| {
            e.text(K::SourceId, source_id)
                .text(K::ExpectedGeneration, &generation.to_string())
                .text(K::ReasonClass, class);
        })
        .with_actions(&[ActionCode::InspectLogs])
    }

    /// A stale process found another owner of its source's snapshot
    /// (design section 8): it stops; the current owner continues. Not
    /// blocking, but the deployment breaks the single-writer contract.
    pub fn concurrent_owner(source_id: &str, generation: u64) -> IncidentDraft {
        IncidentDraft::new(
            ReasonCode::SnapshotStateInvalid,
            Component::Source {
                id: source_id.to_string(),
            },
            Retryability::OperatorAction,
            SafetyState::RunningDegraded,
            CauseCode::SourceOther,
        )
        .discriminate("generation", generation.to_string())
        .discriminate("class", "concurrent_owner")
        .with_evidence(|e| {
            e.text(K::SourceId, source_id)
                .text(K::ExpectedGeneration, &generation.to_string())
                .text(K::ReasonClass, "concurrent_owner");
        })
        .with_actions(&[ActionCode::InspectLogs])
    }

    /// A failure that blocks a generation until an explicit resnapshot
    /// (design section 9.2).
    pub fn blocked(
        reason: ReasonCode,
        source_id: &str,
        generation: u64,
        class: &str,
    ) -> IncidentDraft {
        IncidentDraft::new(
            reason,
            Component::Source {
                id: source_id.to_string(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SourceIncompatible,
        )
        .discriminate("generation", generation.to_string())
        .discriminate("class", class)
        .with_evidence(|e| {
            e.text(K::SourceId, source_id)
                .text(K::ExpectedGeneration, &generation.to_string())
                .text(K::ReasonClass, class);
        })
        .with_actions(&[ActionCode::Resnapshot])
    }

    /// A bound approaching its limit: non-blocking.
    pub fn bound_warning(
        source_id: &str,
        generation: u64,
        class: &str,
    ) -> IncidentDraft {
        IncidentDraft::new(
            ReasonCode::SnapshotBoundWarning,
            Component::Source {
                id: source_id.to_string(),
            },
            Retryability::AutoRetry,
            SafetyState::RunningDegraded,
            CauseCode::SourceOther,
        )
        .discriminate("generation", generation.to_string())
        .discriminate("class", class)
        .with_evidence(|e| {
            e.text(K::SourceId, source_id)
                .text(K::ExpectedGeneration, &generation.to_string())
                .text(K::ReasonClass, class);
        })
        .with_actions(&[ActionCode::InspectLogs])
    }
}
