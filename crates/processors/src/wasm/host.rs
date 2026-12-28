//! The host side of a call: the guest log, and a WASI context whose clock
//! and random values come only from the batch (spec 6.5), so a replay of
//! the same batch gives the same output.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use deltaforge_core::EventId;
use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::SeedableRng;
use sha2::{Digest, Sha256};
use tokio::io::AsyncWrite;
use tracing::{debug, error, info, warn};
use wasmtime_wasi::cli::{IsTerminal, StdoutStream};
use wasmtime_wasi::clocks::{HostMonotonicClock, HostWallClock};
use wasmtime_wasi::p2::{OutputStream, Pollable, StreamResult};
use wasmtime_wasi::{WasiCtx, WasiCtxBuilder};

use super::bindings::deltaforge::processor::host::Level;

/// Most guest log lines kept per call; the rest are counted.
pub(crate) const LOG_LINES_PER_CALL: usize = 100;
/// The longest guest log line (host `log`, stdout, stderr) kept; the rest of
/// the line is cut.
const MAX_LINE: usize = 8 * 1024;
/// The longest guest error text kept in the batch error.
pub(crate) const MAX_ERR_TEXT: usize = 8 * 1024;

/// `text` cut to at most `max` bytes (at a character boundary), with the
/// full length noted when it was cut.
pub(crate) fn clip(text: &str, max: usize) -> std::borrow::Cow<'_, str> {
    if text.len() <= max {
        return text.into();
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}... (cut, {} bytes)", &text[..end], text.len()).into()
}

/// The guest log of one call: at most [`LOG_LINES_PER_CALL`] lines (host
/// `log` calls, stdout and stderr lines together), then one line with the
/// count of the dropped lines.
pub(crate) struct GuestLog {
    processor: Arc<str>,
    lines: usize,
    dropped: usize,
}

/// The guest log of one call, shared by the host `log` import and the
/// guest's stdout and stderr.
pub(crate) type SharedLog = Arc<Mutex<GuestLog>>;

impl GuestLog {
    pub(crate) fn shared(processor: Arc<str>) -> SharedLog {
        Arc::new(Mutex::new(Self {
            processor,
            lines: 0,
            dropped: 0,
        }))
    }

    pub(crate) fn line(&mut self, level: Level, message: &str) {
        if self.lines >= LOG_LINES_PER_CALL {
            self.dropped += 1;
            return;
        }
        self.lines += 1;
        let message = clip(message, MAX_LINE);
        let p = &*self.processor;
        match level {
            Level::Debug => debug!(processor = p, "guest: {message}"),
            Level::Info => info!(processor = p, "guest: {message}"),
            Level::Warn => warn!(processor = p, "guest: {message}"),
            Level::Error => error!(processor = p, "guest: {message}"),
        }
    }
}

impl Drop for GuestLog {
    fn drop(&mut self) {
        if self.dropped > 0 {
            warn!(
                processor = &*self.processor,
                dropped = self.dropped,
                "guest: {} log lines dropped",
                self.dropped
            );
        }
    }
}

/// The guest's stdout (info) or stderr (warn), line by line into the log.
#[derive(Clone)]
struct LogStream {
    log: SharedLog,
    level: Level,
}

impl IsTerminal for LogStream {
    fn is_terminal(&self) -> bool {
        false
    }
}

impl StdoutStream for LogStream {
    fn async_stream(&self) -> Box<dyn AsyncWrite + Send + Sync> {
        Box::new(LogWriter::new(self.clone()))
    }

    fn p2_stream(&self) -> Box<dyn OutputStream> {
        Box::new(LogWriter::new(self.clone()))
    }
}

struct LogWriter {
    stream: LogStream,
    partial: Vec<u8>,
}

impl LogWriter {
    fn new(stream: LogStream) -> Self {
        Self {
            stream,
            partial: Vec::new(),
        }
    }

    fn emit(&mut self) {
        let line = String::from_utf8_lossy(&self.partial).into_owned();
        self.partial.clear();
        if let Ok(mut log) = self.stream.log.lock() {
            log.line(self.stream.level, &line);
        }
    }

    fn push(&mut self, bytes: &[u8]) {
        for &b in bytes {
            if b == b'\n' {
                self.emit();
            } else if self.partial.len() < MAX_LINE {
                self.partial.push(b);
            }
        }
    }
}

impl Drop for LogWriter {
    fn drop(&mut self) {
        if !self.partial.is_empty() {
            self.emit();
        }
    }
}

impl OutputStream for LogWriter {
    fn write(&mut self, bytes: Bytes) -> StreamResult<()> {
        self.push(&bytes);
        Ok(())
    }

    fn flush(&mut self) -> StreamResult<()> {
        Ok(())
    }

    fn check_write(&mut self) -> StreamResult<usize> {
        Ok(64 * 1024)
    }
}

#[async_trait::async_trait]
impl Pollable for LogWriter {
    async fn ready(&mut self) {}
}

impl AsyncWrite for LogWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        self.get_mut().push(buf);
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<std::io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// The wall clock of a call: the first event's `ts_ms`, constant.
struct BatchWallClock(Duration);

impl HostWallClock for BatchWallClock {
    fn resolution(&self) -> Duration {
        Duration::from_millis(1)
    }

    fn now(&self) -> Duration {
        self.0
    }
}

/// The monotonic clock of a call: the fuel used so far (1 ns per unit),
/// updated at each host call. It starts at 0 and never reads real time.
struct FuelClock(Arc<AtomicU64>);

impl HostMonotonicClock for FuelClock {
    fn resolution(&self) -> u64 {
        1
    }

    fn now(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }
}

/// The pollable of a guest sleep (`wasi:clocks/monotonic-clock`
/// `subscribe-duration` and `subscribe-instant`): ready at once. The guest's
/// monotonic clock is fuel time, so a sleep never waits in real time, where
/// neither fuel nor the call deadline could end it.
pub(crate) struct Ready;

#[async_trait::async_trait]
impl Pollable for Ready {
    async fn ready(&mut self) {}
}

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

/// The WASI context of one call. No host access: no directories, no
/// network, no environment, no arguments, an empty stdin; stdout and
/// stderr go to the guest log. The clocks and random values come from the
/// batch: the wall clock is `first_ts_ms`, the monotonic clock is
/// `fuel_used`, random is a ChaCha20 stream from `seed`.
pub(crate) fn wasi_for_batch(
    first_ts_ms: i64,
    seed: [u8; 32],
    fuel_used: Arc<AtomicU64>,
    log: &SharedLog,
) -> WasiCtx {
    let secure = ChaCha20Rng::from_seed(seed);
    let mut insecure = ChaCha20Rng::from_seed(seed);
    insecure.set_stream(1);
    let mut hash_seed = [0u8; 16];
    hash_seed.copy_from_slice(&seed[..16]);
    WasiCtxBuilder::new()
        .allow_tcp(false)
        .allow_udp(false)
        .allow_ip_name_lookup(false)
        .stdout(LogStream {
            log: log.clone(),
            level: Level::Info,
        })
        .stderr(LogStream {
            log: log.clone(),
            level: Level::Warn,
        })
        .wall_clock(BatchWallClock(Duration::from_millis(
            first_ts_ms.max(0) as u64
        )))
        .monotonic_clock(FuelClock(fuel_used))
        .secure_random(secure)
        .insecure_random(insecure)
        .insecure_random_seed(u128::from_le_bytes(hash_seed))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_text_is_cut_at_a_character_boundary() {
        assert_eq!(clip("short", 8), "short");
        let long = format!("a{}", "é".repeat(10));
        let cut = clip(&long, 4);
        assert_eq!(cut, "aé... (cut, 21 bytes)");
    }

    /// A ready pollable for a guest sleep: guest time is fuel time.
    #[test]
    fn a_sleep_pollable_is_ready() {
        let mut ready = Ready;
        let fut = Pollable::ready(&mut ready);
        let waker = std::task::Waker::noop();
        let mut cx = std::task::Context::from_waker(waker);
        let mut fut = Box::pin(fut);
        assert!(fut.as_mut().poll(&mut cx).is_ready());
    }

    #[test]
    fn the_seed_depends_on_the_digest_the_ids_and_their_order() {
        let a = EventId::mysql_row_server(1, "f", 1, 0);
        let b = EventId::mysql_row_server(1, "f", 2, 0);
        let s = batch_seed("d", [Some(&a), Some(&b)]);
        assert_eq!(s, batch_seed("d", [Some(&a), Some(&b)]));
        assert_ne!(s, batch_seed("e", [Some(&a), Some(&b)]));
        assert_ne!(s, batch_seed("d", [Some(&b), Some(&a)]));
        assert_ne!(s, batch_seed("d", [Some(&a)]));
        assert_ne!(s, batch_seed("d", [Some(&a), None, Some(&b)]));
    }
}
