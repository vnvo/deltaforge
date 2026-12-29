//! The batch driver of the script processors (`wasm`, `javascript`): a
//! batch goes to the script in chunks of at most `mem_mb / 4` bytes of
//! input JSON, every call of the batch shares one deadline, a chunk that
//! fails with `memory` is cut in two, and a failure becomes a
//! [`deltaforge_core::ProcessorError`] (incident `processor_failed`). The
//! engine gives only the call of one chunk.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use deltaforge_core::{Event, EventId};
use metrics::counter;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::debug;

use crate::js_boundary::Authority;
use crate::script_boundary::{self, Prepared};

/// Why a call failed. The class is the `class` label of
/// `deltaforge_processor_failures_total` and part of the error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The script returned an error (a thrown exception).
    Err,
    Trap,
    Fuel,
    Memory,
    Timeout,
    /// The host refused the call without a script fault (for example no
    /// free instance in the process pool).
    Host,
}

impl Failure {
    pub(crate) fn class(&self) -> &'static str {
        match self {
            Failure::Err => "err",
            Failure::Trap => "trap",
            Failure::Fuel => "fuel",
            Failure::Memory => "memory",
            Failure::Timeout => "timeout",
            Failure::Host => "host",
        }
    }
}

/// The call of one chunk: the input JSON array, the wall clock of the call
/// (the first event's `ts_ms`), the random seed and the batch deadline; the
/// output JSON array or the failure.
pub(crate) type Call<'a> = dyn Fn(&str, i64, [u8; 32], Instant) -> Result<String, (Failure, String)>
    + 'a;

/// The random seed of a call: sha256 of the processor digest, then each
/// input id in order (each followed by a NUL byte).
pub(crate) fn batch_seed<'a>(
    digest: &str,
    ids: impl IntoIterator<Item = Option<&'a EventId>>,
) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(digest.as_bytes());
    h.update([0]);
    for id in ids {
        if let Some(id) = id {
            h.update(id.to_string().as_bytes());
        }
        h.update([0]);
    }
    h.finalize().into()
}

/// The detail of a call that hit the batch deadline.
pub(crate) fn timed_out(timeout_ms: u64) -> String {
    format!(
        "the batch took longer than timeout_ms {timeout_ms} (one deadline \
         for all its calls)"
    )
}

/// An event whose JSON alone is larger than a chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Oversized {
    pub index: usize,
    pub bytes: usize,
}

/// The JSON array bytes of `n` inputs of `sum` bytes in total.
fn array_bytes(sum: usize, n: usize) -> usize {
    sum + n.saturating_sub(1) + 2
}

/// Splits a batch into chunks whose JSON array is at most `limit` bytes
/// (spec 6.3a). `sizes[i]` is the JSON size of input `i`; `tx[i]` its source
/// transaction (an event without one is a unit of its own). Events stay in
/// order; consecutive events of one transaction stay in one chunk when they
/// fit in an empty chunk, and are split at event boundaries when they do
/// not. The ranges depend only on the input.
pub(crate) fn chunks(
    sizes: &[usize],
    tx: &[Option<&str>],
    limit: usize,
) -> Result<Vec<Range<usize>>, Oversized> {
    let mut out = Vec::new();
    // The open chunk `start..i` and its JSON bytes without the brackets
    // (inputs and the commas between them).
    let mut start = 0;
    let mut used = 0usize;
    // The bytes of the open chunk after appending `inner` bytes.
    let with = |start: usize, i: usize, used: usize, inner: usize| {
        if i > start { used + 1 + inner } else { inner }
    };
    let mut i = 0;
    while i < sizes.len() {
        // The unit: one event, or the run of events of one transaction.
        let mut end = i + 1;
        if let Some(t) = tx[i] {
            while end < sizes.len() && tx[end] == Some(t) {
                end += 1;
            }
        }
        let unit = array_bytes(sizes[i..end].iter().sum(), end - i) - 2;
        if with(start, i, used, unit) + 2 <= limit {
            used = with(start, i, used, unit);
            i = end;
            continue;
        }
        if i > start {
            out.push(start..i);
            start = i;
            used = 0;
        }
        if unit + 2 <= limit {
            used = unit;
            i = end;
            continue;
        }
        // A transaction larger than a chunk: split it at event boundaries.
        for (j, &size) in sizes.iter().enumerate().take(end).skip(i) {
            if array_bytes(size, 1) > limit {
                return Err(Oversized {
                    index: j,
                    bytes: size,
                });
            }
            if with(start, j, used, size) + 2 > limit {
                out.push(start..j);
                start = j;
                used = 0;
            }
            used = with(start, j, used, size);
        }
        i = end;
    }
    if start < sizes.len() {
        out.push(start..sizes.len());
    }
    Ok(out)
}

/// The input ids of the events `range` of `p`: the only valid parents and
/// retained ids of that chunk's outputs.
pub(crate) fn chunk_input_ids(
    p: &Prepared,
    range: Range<usize>,
) -> HashSet<EventId> {
    p.events[range].iter().filter_map(|e| e.event_id).collect()
}

/// One script processor's batch settings.
pub(crate) struct ScriptRun<'a> {
    /// `wasm` or `javascript`: the start of every error text.
    pub kind: &'static str,
    pub id: &'a str,
    pub pipeline: &'a str,
    pub digest: &'a str,
    pub mem_mb: u64,
    pub timeout_ms: u64,
}

impl ScriptRun<'_> {
    pub(crate) fn fail(&self, class: Failure, detail: &str) -> anyhow::Error {
        counter!(
            "deltaforge_processor_failures_total",
            "pipeline" => self.pipeline.to_string(),
            "processor" => self.id.to_string(),
            "class" => class.class(),
        )
        .increment(1);
        // The class goes into the incident (`processor_failed`).
        anyhow::Error::new(deltaforge_core::ProcessorError {
            class: class.class(),
            message: format!(
                "{} processor {}: {}: {detail}",
                self.kind,
                self.id,
                class.class()
            ),
        })
    }

    /// One call on the events `range` of `p`; outputs go to `out`. A chunk
    /// of more than one event that fails with `memory` is cut in two halves
    /// (by event count), and each half is called in order. The cuts depend
    /// only on the input and the script, so a replay makes the same calls.
    fn run_chunk(
        &self,
        p: &Prepared,
        range: Range<usize>,
        authorities: &HashMap<EventId, Authority>,
        deadline: Instant,
        call: &Call<'_>,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        let labels = || {
            [
                ("pipeline", self.pipeline.to_string()),
                ("processor", self.id.to_string()),
            ]
        };
        counter!("deltaforge_processor_chunks_total", &labels()).increment(1);
        let input = script_boundary::input_json(p, range.clone())?;
        let seed = batch_seed(
            self.digest,
            p.events[range.clone()].iter().map(|e| e.event_id.as_ref()),
        );
        let output =
            match call(&input, p.events[range.start].ts_ms, seed, deadline) {
                Ok(output) => output,
                Err((Failure::Memory, detail)) if range.len() > 1 => {
                    drop(input);
                    counter!(
                        "deltaforge_processor_chunk_splits_total",
                        &labels()
                    )
                    .increment(1);
                    debug!(
                        processor = self.id,
                        events = range.len(),
                        "{} chunk failed with memory, cut in two: {detail}",
                        self.kind
                    );
                    let mid = range.start + range.len() / 2;
                    self.run_chunk(
                        p,
                        range.start..mid,
                        authorities,
                        deadline,
                        call,
                        out,
                    )?;
                    return self.run_chunk(
                        p,
                        mid..range.end,
                        authorities,
                        deadline,
                        call,
                        out,
                    );
                }
                Err((class, detail)) => return Err(self.fail(class, &detail)),
            };
        drop(input);
        let value: Value =
            serde_json::from_str(&output).with_context(|| {
                format!(
                    "{} processor {}: the output is not JSON",
                    self.kind, self.id
                )
            })?;
        if !value.is_array() {
            bail!(
                "{} processor {}: the output must be a JSON array of events",
                self.kind,
                self.id
            );
        }
        out.extend(
            script_boundary::finalize_output(
                value,
                &chunk_input_ids(p, range),
                authorities,
                self.digest,
            )
            .with_context(|| format!("{} processor {}", self.kind, self.id))?,
        );
        Ok(())
    }

    /// The batch `p` through `call`, chunk by chunk, in order.
    pub(crate) fn process_prepared(
        &self,
        p: Prepared,
        call: &Call<'_>,
    ) -> Result<Vec<Event>> {
        // One deadline for every call of the batch (chunks and halves).
        let deadline = Instant::now() + Duration::from_millis(self.timeout_ms);
        let sizes = script_boundary::input_sizes(&p)?;
        let tx: Vec<Option<&str>> = p
            .events
            .iter()
            .map(|e| e.transaction.as_ref().map(|t| t.id.as_str()))
            .collect();
        let limit = ((self.mem_mb << 20) / 4) as usize;
        let ranges = chunks(&sizes, &tx, limit).map_err(|o| {
            let needed = (array_bytes(o.bytes, 1) * 4).div_ceil(1 << 20);
            self.fail(
                Failure::Memory,
                &format!(
                    "event {} is {} bytes of JSON, more than one chunk \
                     ({limit} bytes, mem_mb / 4); it needs mem_mb of at least {needed}",
                    o.index, o.bytes
                ),
            )
        })?;
        let authorities = script_boundary::authorities(&p);
        let mut out = Vec::with_capacity(p.events.len());
        for range in ranges {
            self.run_chunk(&p, range, &authorities, deadline, call, &mut out)?;
        }
        Ok(out)
    }
}
