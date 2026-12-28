//! The `wasm` processor: a WASM component (WIT world
//! `deltaforge:processor/processor@0.1.0`, `wit/processor.wit`) run on each
//! batch with the JavaScript processor's JSON contract.
//!
//! Each call runs in a fresh instance from an `InstancePre`, with a memory
//! cap, fuel and a wall-time deadline. No guest state survives a call.

use std::collections::{HashMap, HashSet};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, anyhow, bail};
use async_trait::async_trait;
use deltaforge_config::{WasmLimits, validate_wasm_sha256};
use deltaforge_core::{BatchContext, Event, EventId, Processor};
use metrics::counter;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tracing::debug;
use wasmtime::StoreContextMut;
use wasmtime::component::{
    Component, HasSelf, Linker, Resource, ResourceTable,
};
use wasmtime::{
    AsContext, CallHook, Config, Engine, InstanceAllocationStrategy,
    PoolingAllocationConfig, ResourceLimiter, Store, Trap,
};
use wasmtime_wasi::p2::{DynPollable, subscribe};
use wasmtime_wasi::{WasiCtx, WasiCtxView, WasiView};

use crate::script_boundary::{self, Prepared};
use host::{GuestLog, SharedLog};

mod host;

mod bindings {
    wasmtime::component::bindgen!({
        path: "wit",
        world: "processor",
    });
}

use bindings::deltaforge::processor::host::Level;

/// The host import of the `processor` world.
const HOST_IMPORT: &str = "deltaforge:processor/host@0.1.0";
/// The WASI monotonic clock interface whose sleeps the host replaces.
const MONOTONIC_CLOCK: &str = "wasi:clocks/monotonic-clock@0.2.12";
/// The largest `mem_mb` (32-bit linear memory).
const MAX_MEM_MB: u64 = 4096;
/// The epoch ticker period: the precision of `timeout_ms`.
const EPOCH_TICK: Duration = Duration::from_millis(10);

/// Why a call failed. The class is the `class` label of
/// `deltaforge_processor_failures_total` and part of the error text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Failure {
    Err,
    Trap,
    Fuel,
    Memory,
    Timeout,
    /// The host refused the call without a guest fault (for example no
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

/// The engine all `wasm` processors share, and its epoch ticker (one per
/// process).
fn engine() -> Result<&'static Engine> {
    static ENGINE: OnceLock<Result<Engine, String>> = OnceLock::new();
    ENGINE
        .get_or_init(|| {
            let mut pool = PoolingAllocationConfig::default();
            pool.max_memory_size((MAX_MEM_MB << 20) as usize)
                .total_component_instances(256)
                .total_core_instances(1024)
                .total_memories(512)
                .total_tables(512)
                .table_elements(100_000);
            let mut config = Config::new();
            config
                .wasm_component_model(true)
                .consume_fuel(true)
                .epoch_interruption(true)
                .allocation_strategy(InstanceAllocationStrategy::Pooling(pool));
            let engine = Engine::new(&config).map_err(|e| format!("{e:#}"))?;
            let weak = engine.weak();
            std::thread::Builder::new()
                .name("wasm-epoch".into())
                .spawn(move || {
                    while let Some(engine) = weak.upgrade() {
                        engine.increment_epoch();
                        drop(engine);
                        std::thread::sleep(EPOCH_TICK);
                    }
                })
                .map_err(|e| format!("start the epoch ticker: {e}"))?;
            Ok(engine)
        })
        .as_ref()
        .map_err(|e| anyhow!("wasm engine: {e}"))
}

/// The processor's identity digest: `sha256("wasm" || component bytes ||
/// fuel LE || mem_mb LE || fuel_per_kib LE)`. The timeout is not in it: it
/// does not change a successful output.
pub(crate) fn wasm_digest(bytes: &[u8], limits: &WasmLimits) -> String {
    let mut h = Sha256::new();
    h.update(b"wasm");
    h.update(bytes);
    h.update(limits.fuel().to_le_bytes());
    h.update(limits.mem_mb().to_le_bytes());
    h.update(limits.fuel_per_kib().to_le_bytes());
    format!("wasm:{}", hex::encode(h.finalize()))
}

/// The per-call memory cap. It records a refused growth, so a trap that
/// follows it is reported as `memory`.
struct Limiter {
    max_bytes: usize,
    refused: bool,
}

impl ResourceLimiter for Limiter {
    fn memory_growing(
        &mut self,
        _current: usize,
        desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        if desired > self.max_bytes {
            self.refused = true;
            return Ok(false);
        }
        Ok(true)
    }

    fn table_growing(
        &mut self,
        _current: usize,
        _desired: usize,
        _maximum: Option<usize>,
    ) -> wasmtime::Result<bool> {
        Ok(true)
    }
}

/// The state of one call's store.
struct HostState {
    wasi: WasiCtx,
    table: ResourceTable,
    limiter: Limiter,
    log: SharedLog,
}

impl WasiView for HostState {
    fn ctx(&mut self) -> WasiCtxView<'_> {
        WasiCtxView {
            ctx: &mut self.wasi,
            table: &mut self.table,
        }
    }
}

impl bindings::deltaforge::processor::host::Host for HostState {
    fn log(&mut self, level: Level, message: String) {
        if let Ok(mut log) = self.log.lock() {
            log.line(level, &message);
        }
    }
}

struct Inner {
    id: Arc<str>,
    pipeline: String,
    digest: String,
    /// The fuel of a call comes from its input size.
    limits: WasmLimits,
    mem_mb: u64,
    timeout_ms: u64,
    pre: bindings::ProcessorPre<HostState>,
}

/// A `type: wasm` processor.
pub struct WasmProcessor {
    inner: Arc<Inner>,
}

impl WasmProcessor {
    /// Reads, checks and compiles the component at `module`. Fails when the
    /// file is missing, has another hash than `sha256`, is not a component,
    /// or imports anything but the `processor` world's host interface and
    /// WASI.
    pub fn new(
        id: String,
        pipeline: String,
        module: &Path,
        sha256: &str,
        limits: WasmLimits,
    ) -> Result<Self> {
        let ctx = || format!("wasm processor {id}");
        limits
            .validate()
            .map_err(|e| anyhow!(e))
            .with_context(ctx)?;
        validate_wasm_sha256(sha256)
            .map_err(|e| anyhow!(e))
            .with_context(ctx)?;
        if limits.mem_mb() > MAX_MEM_MB {
            bail!(
                "wasm processor {id}: mem_mb {} is larger than {MAX_MEM_MB}",
                limits.mem_mb()
            );
        }
        let bytes = std::fs::read(module).with_context(|| {
            format!("wasm processor {id}: read {}", module.display())
        })?;
        let actual = hex::encode(Sha256::digest(&bytes));
        if !actual.eq_ignore_ascii_case(sha256) {
            bail!(
                "wasm processor {id}: {} has sha256 {actual}, the config expects {}",
                module.display(),
                sha256.to_ascii_lowercase()
            );
        }
        let engine = engine()?;
        if wasmparser_is_core_module(&bytes) {
            bail!(
                "wasm processor {id}: {} is a core module, not a component",
                module.display()
            );
        }
        let component = Component::from_binary(engine, &bytes)
            .map_err(|e| anyhow!("{e:#}"))
            .with_context(|| {
                format!("wasm processor {id}: compile {}", module.display())
            })?;
        for (name, _) in component.component_type().imports(engine) {
            if name != HOST_IMPORT && !name.starts_with("wasi:") {
                bail!(
                    "wasm processor {id}: the component imports {name}, which the processor world does not provide"
                );
            }
        }
        let mut linker = Linker::<HostState>::new(engine);
        wasmtime_wasi::p2::add_to_linker_sync(&mut linker)
            .map_err(|e| anyhow!("{e:#}"))?;
        // A guest sleep is ready at once (see `host::Ready`).
        linker.allow_shadowing(true);
        let mut clock = linker
            .instance(MONOTONIC_CLOCK)
            .map_err(|e| anyhow!("{e:#}"))?;
        clock
            .func_wrap(
                "subscribe-duration",
                |mut s: StoreContextMut<'_, HostState>, (_,): (u64,)| {
                    host_ready(&mut s.data_mut().table).map(|r| (r,))
                },
            )
            .map_err(|e| anyhow!("{e:#}"))?;
        clock
            .func_wrap(
                "subscribe-instant",
                |mut s: StoreContextMut<'_, HostState>, (_,): (u64,)| {
                    host_ready(&mut s.data_mut().table).map(|r| (r,))
                },
            )
            .map_err(|e| anyhow!("{e:#}"))?;
        linker.allow_shadowing(false);
        bindings::Processor::add_to_linker::<_, HasSelf<_>>(&mut linker, |s| s)
            .map_err(|e| anyhow!("{e:#}"))?;
        let pre = linker
            .instantiate_pre(&component)
            .map_err(|e| anyhow!("{e:#}"))
            .with_context(|| {
                format!("wasm processor {id}: link the component")
            })?;
        let pre = bindings::ProcessorPre::new(pre)
            .map_err(|e| anyhow!("{e:#}"))
            .with_context(|| {
                format!("wasm processor {id}: the component does not export the processor world")
            })?;
        let digest = wasm_digest(&bytes, &limits);
        Ok(Self {
            inner: Arc::new(Inner {
                id: id.into(),
                pipeline,
                digest,
                limits: limits.clone(),
                mem_mb: limits.mem_mb(),
                timeout_ms: limits.timeout_ms(),
                pre,
            }),
        })
    }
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

fn host_ready(
    table: &mut ResourceTable,
) -> wasmtime::Result<Resource<DynPollable>> {
    let ready = table.push(host::Ready)?;
    subscribe(table, ready)
}

/// The class of a failed instantiation or call. A refused memory growth
/// makes the failure `memory`; otherwise the trap code decides, and a
/// failure without a trap code is the host's (`host`), not the guest's.
fn classify(e: &wasmtime::Error, mem_refused: bool) -> Failure {
    if mem_refused {
        return Failure::Memory;
    }
    match e.downcast_ref::<Trap>() {
        Some(Trap::OutOfFuel) => Failure::Fuel,
        Some(Trap::Interrupt) => Failure::Timeout,
        Some(_) => Failure::Trap,
        None => Failure::Host,
    }
}

/// A component starts with the magic and a layer field of 1; a core module
/// with the magic and version 1, layer 0.
fn wasmparser_is_core_module(bytes: &[u8]) -> bool {
    bytes.len() >= 8 && &bytes[0..4] == b"\0asm" && bytes[6..8] == [0, 0]
}

impl Inner {
    /// One call of the guest on `input` (a JSON array): its wall clock is
    /// `first_ts_ms`, its random stream comes from `seed`. It must end
    /// before `deadline`, the batch's deadline.
    fn call(
        &self,
        input: &str,
        first_ts_ms: i64,
        seed: [u8; 32],
        deadline: Instant,
    ) -> Result<String, (Failure, String)> {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err((Failure::Timeout, self.timed_out()));
        }
        // The fuel of this call: the base plus its input size.
        let fuel = self.limits.call_fuel(input.len());
        let engine = self.pre.engine();
        let log = GuestLog::shared(self.id.clone());
        let fuel_used = Arc::new(AtomicU64::new(0));
        let mut store = Store::new(
            engine,
            HostState {
                wasi: host::wasi_for_batch(
                    first_ts_ms,
                    seed,
                    fuel_used.clone(),
                    &log,
                ),
                table: ResourceTable::new(),
                limiter: Limiter {
                    max_bytes: (self.mem_mb << 20) as usize,
                    refused: false,
                },
                log,
            },
        );
        store.limiter(|s| &mut s.limiter);
        let mem_refused =
            |store: &Store<HostState>| store.data().limiter.refused;
        store
            .set_fuel(fuel)
            .map_err(|e| (Failure::Trap, format!("{e:#}")))?;
        // The monotonic clock: fuel used, read at each host call.
        store.call_hook(move |s, kind| {
            if matches!(kind, CallHook::CallingHost) {
                fuel_used.store(
                    fuel.saturating_sub(s.as_context().get_fuel()?),
                    Ordering::Relaxed,
                );
            }
            Ok(())
        });
        // The time left of the batch, in ticks.
        let ticks =
            (left.as_millis() as u64).div_ceil(EPOCH_TICK.as_millis() as u64);
        store.set_epoch_deadline(ticks.max(1));
        store.epoch_deadline_trap();
        let result = self.pre.instantiate(&mut store).and_then(|p| {
            p.deltaforge_processor_process()
                .call_process_batch(&mut store, input)
        });
        match result {
            Ok(Ok(output)) => Ok(output),
            Ok(Err(text)) => Err((
                Failure::Err,
                host::clip(&text, host::MAX_ERR_TEXT).into_owned(),
            )),
            Err(e) => {
                let class = classify(&e, mem_refused(&store));
                let detail = match class {
                    Failure::Memory => format!(
                        "the guest needed more than mem_mb {} MiB: {e:#}",
                        self.mem_mb
                    ),
                    Failure::Fuel => {
                        format!(
                            "the guest used all fuel ({fuel}: fuel {} + \
                             fuel_per_kib {} x {} KiB of input): {e:#}",
                            self.limits.fuel(),
                            self.limits.fuel_per_kib(),
                            (input.len() as u64).div_ceil(1024)
                        )
                    }
                    Failure::Timeout => format!("{}: {e:#}", self.timed_out()),
                    _ => format!("{e:?}"),
                };
                Err((class, detail))
            }
        }
    }

    fn timed_out(&self) -> String {
        format!(
            "the batch took longer than timeout_ms {} (one deadline for all \
             its calls)",
            self.timeout_ms
        )
    }

    fn fail(&self, class: Failure, detail: &str) -> anyhow::Error {
        counter!(
            "deltaforge_processor_failures_total",
            "pipeline" => self.pipeline.clone(),
            "processor" => self.id.to_string(),
            "class" => class.class(),
        )
        .increment(1);
        // The class goes into the incident (`processor_failed`).
        anyhow::Error::new(deltaforge_core::ProcessorError {
            class: class.class(),
            message: format!(
                "wasm processor {}: {}: {detail}",
                self.id,
                class.class()
            ),
        })
    }

    /// One call on the events `range` of `p`; outputs go to `out`. A chunk
    /// of more than one event that fails with `memory` is cut in two halves
    /// (by event count), and each half is called in order. The cuts depend
    /// only on the input and the guest, so a replay makes the same calls.
    fn run_chunk(
        &self,
        p: &Prepared,
        range: Range<usize>,
        authorities: &HashMap<EventId, crate::js_boundary::Authority>,
        deadline: Instant,
        out: &mut Vec<Event>,
    ) -> Result<()> {
        let labels = || {
            [
                ("pipeline", self.pipeline.clone()),
                ("processor", self.id.to_string()),
            ]
        };
        counter!("deltaforge_processor_chunks_total", &labels()).increment(1);
        let input = script_boundary::input_json(p, range.clone())?;
        let seed = host::batch_seed(
            &self.digest,
            p.events[range.clone()].iter().map(|e| e.event_id.as_ref()),
        );
        let output = match self.call(
            &input,
            p.events[range.start].ts_ms,
            seed,
            deadline,
        ) {
            Ok(output) => output,
            Err((Failure::Memory, detail)) if range.len() > 1 => {
                drop(input);
                counter!("deltaforge_processor_chunk_splits_total", &labels())
                    .increment(1);
                debug!(
                    processor = &*self.id,
                    events = range.len(),
                    "wasm chunk failed with memory, cut in two: {detail}"
                );
                let mid = range.start + range.len() / 2;
                self.run_chunk(
                    p,
                    range.start..mid,
                    authorities,
                    deadline,
                    out,
                )?;
                return self.run_chunk(
                    p,
                    mid..range.end,
                    authorities,
                    deadline,
                    out,
                );
            }
            Err((class, detail)) => return Err(self.fail(class, &detail)),
        };
        drop(input);
        let value: Value =
            serde_json::from_str(&output).with_context(|| {
                format!("wasm processor {}: the output is not JSON", self.id)
            })?;
        if !value.is_array() {
            bail!(
                "wasm processor {}: the output must be a JSON array of events",
                self.id
            );
        }
        out.extend(
            script_boundary::finalize_output(
                value,
                &chunk_input_ids(p, range),
                authorities,
                &self.digest,
            )
            .with_context(|| format!("wasm processor {}", self.id))?,
        );
        Ok(())
    }

    fn process_prepared(&self, p: Prepared) -> Result<Vec<Event>> {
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
            self.run_chunk(&p, range, &authorities, deadline, &mut out)?;
        }
        Ok(out)
    }
}

#[async_trait]
impl Processor for WasmProcessor {
    fn id(&self) -> &str {
        &self.inner.id
    }

    fn identity_digest(&self) -> &str {
        &self.inner.digest
    }

    async fn process(
        &self,
        events: Vec<Event>,
        ctx: &BatchContext,
    ) -> Result<Vec<Event>> {
        if events.is_empty() {
            return Ok(Vec::new());
        }
        let batch = script_boundary::resolve_schemas(events, ctx);
        let inner = self.inner.clone();
        tokio::task::spawn_blocking(move || {
            let prepared = script_boundary::prepare(batch)?;
            inner.process_prepared(prepared)
        })
        .await
        .context("wasm processor task failed")?
    }
}

#[cfg(test)]
#[allow(clippy::single_range_in_vec_init)]
mod tests {
    use super::*;

    fn ch(
        sizes: &[usize],
        tx: &[Option<&str>],
        limit: usize,
    ) -> Result<Vec<Range<usize>>, Oversized> {
        chunks(sizes, tx, limit)
    }

    #[test]
    fn a_failure_without_a_trap_code_is_a_host_failure() {
        // For example no free instance in the pool.
        let pool =
            wasmtime::Error::msg("maximum concurrent instance limit reached");
        assert_eq!(classify(&pool, false), Failure::Host);
        assert_eq!(classify(&pool, true), Failure::Memory);
        let fuel = wasmtime::Error::new(Trap::OutOfFuel);
        assert_eq!(classify(&fuel, false), Failure::Fuel);
        let epoch = wasmtime::Error::new(Trap::Interrupt);
        assert_eq!(classify(&epoch, false), Failure::Timeout);
        let panic = wasmtime::Error::new(Trap::UnreachableCodeReached);
        assert_eq!(classify(&panic, false), Failure::Trap);
        assert_eq!(Failure::Host.class(), "host");
    }

    #[test]
    fn a_small_batch_is_one_chunk() {
        assert_eq!(
            ch(&[10, 10, 10], &[None, Some("a"), Some("a")], 100),
            Ok(vec![0..3])
        );
    }

    #[test]
    fn a_transaction_moves_whole_to_the_next_chunk() {
        let a = Some("a");
        let b = Some("b");
        assert_eq!(
            ch(&[40, 40, 30, 30], &[a, a, b, b], 100),
            Ok(vec![0..2, 2..4])
        );
    }

    #[test]
    fn a_large_transaction_is_split() {
        let a = Some("a");
        assert_eq!(
            ch(&[60, 60, 60], &[a, a, a], 100),
            Ok(vec![0..1, 1..2, 2..3])
        );
    }

    #[test]
    fn an_event_larger_than_a_chunk_is_oversized() {
        assert_eq!(
            ch(&[10, 200], &[None, None], 100),
            Err(Oversized {
                index: 1,
                bytes: 200
            })
        );
    }

    #[test]
    fn the_commas_of_a_transaction_count() {
        // Chunk 1 holds 50 bytes of JSON; the transaction `b` is 3 * 15
        // bytes and 2 commas: 50 + 1 + 47 + 2 = 100 fits, 101 does not.
        let a = Some("a");
        let b = Some("b");
        let tx = [a, b, b, b];
        assert_eq!(ch(&[50, 15, 15, 15], &tx, 100), Ok(vec![0..4]));
        assert_eq!(ch(&[51, 15, 15, 15], &tx, 100), Ok(vec![0..1, 1..4]));
    }

    #[test]
    fn chunks_depend_only_on_input() {
        let sizes = [5, 50, 20, 70, 1, 1, 33, 90, 2];
        let tx = [
            None,
            Some("a"),
            Some("a"),
            Some("b"),
            Some("b"),
            None,
            Some("c"),
            Some("c"),
            None,
        ];
        let once = ch(&sizes, &tx, 100).unwrap();
        assert_eq!(once, ch(&sizes, &tx, 100).unwrap());
        // Every event is in exactly one chunk, in order, and each chunk
        // with its array overhead fits the limit.
        assert_eq!(once.first().unwrap().start, 0);
        assert_eq!(once.last().unwrap().end, sizes.len());
        for w in once.windows(2) {
            assert_eq!(w[0].end, w[1].start);
        }
        for r in &once {
            let bytes: usize =
                sizes[r.clone()].iter().sum::<usize>() + r.len() + 1;
            assert!(bytes <= 100, "{r:?}: {bytes}");
        }
    }

    #[test]
    fn a_parent_from_another_chunk_is_refused() {
        use deltaforge_core::canonical::fixture;
        use deltaforge_core::{
            EventId, Op, SourceInfo, SourcePosition, TypeMapping,
        };
        let ev = |seq| {
            Event::new_row(
                EventId::mysql_row_server(1, "f", seq, 0),
                SourceInfo {
                    version: "1".into(),
                    connector: "mysql".into(),
                    name: "db".into(),
                    ts_ms: 1,
                    db: "d".into(),
                    schema: None,
                    table: "t".into(),
                    snapshot: None,
                    position: SourcePosition::default(),
                },
                Op::Create,
                None,
                Some(fixture::row(serde_json::json!({"id": seq}))),
                TypeMapping::V2,
                1,
                8,
            )
        };
        let batch = vec![ev(1), ev(2)];
        let ctx = BatchContext::from_batch(&batch);
        let p = script_boundary::prepare(script_boundary::resolve_schemas(
            batch, &ctx,
        ))
        .unwrap();
        let chunk2 = chunk_input_ids(&p, 1..2);
        let mut out: Value = serde_json::from_str(
            &script_boundary::input_json(&p, 0..1).unwrap(),
        )
        .unwrap();
        // A derived output in chunk 2 whose parent is chunk 1's event.
        let obj = out[0].as_object_mut().unwrap();
        let parent = obj.remove(script_boundary::DF_ID).unwrap();
        obj.insert(script_boundary::DF_PARENT.into(), parent);
        let e = script_boundary::finalize_output(
            out,
            &chunk2,
            &script_boundary::authorities(&p),
            "wasm:x",
        )
        .unwrap_err();
        assert!(format!("{e:#}").contains("parent"), "{e:#}");
    }
}
