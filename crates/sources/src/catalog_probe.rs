//! Test observability seam for PostgreSQL catalog reads: how many proven
//! stamps and locked captures ran (design test P10: steady DML must cause no
//! catalog work beyond one stamp per Relation). Always compiled, like
//! [`crate::stream_probe`]; one relaxed atomic add per read.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

static WINDOWS_OFF: AtomicBool = AtomicBool::new(false);

/// Turn PostgreSQL activation windows off (`false`) or on again, process
/// wide: a comparison seam for tests and measurements. On by default.
pub fn set_activation_windows(on: bool) {
    WINDOWS_OFF.store(!on, Ordering::Relaxed);
}

pub(crate) fn activation_windows_enabled() -> bool {
    !WINDOWS_OFF.load(Ordering::Relaxed)
}

static STAMPS: AtomicU64 = AtomicU64::new(0);
static CAPTURES: AtomicU64 = AtomicU64::new(0);
static INCIDENT_LOOKUPS: AtomicU64 = AtomicU64::new(0);
static BATCH_CAPTURES: AtomicU64 = AtomicU64::new(0);
static BATCH_TABLES: AtomicU64 = AtomicU64::new(0);
static WINDOWS: AtomicU64 = AtomicU64::new(0);
static WINDOW_TABLES: AtomicU64 = AtomicU64::new(0);
static BATCH_STAMPS: AtomicU64 = AtomicU64::new(0);
static AHEAD_USED: AtomicU64 = AtomicU64::new(0);
static AHEAD_NOT_USED: AtomicU64 = AtomicU64::new(0);
static BATCH_STAMP_TABLES: AtomicU64 = AtomicU64::new(0);

pub(crate) fn record_stamp() {
    STAMPS.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_capture() {
    CAPTURES.fetch_add(1, Ordering::Relaxed);
}

pub(crate) fn record_batch_capture(tables: usize) {
    BATCH_CAPTURES.fetch_add(1, Ordering::Relaxed);
    BATCH_TABLES.fetch_add(tables as u64, Ordering::Relaxed);
}

pub(crate) fn record_batch_stamp(tables: usize) {
    BATCH_STAMPS.fetch_add(1, Ordering::Relaxed);
    BATCH_STAMP_TABLES.fetch_add(tables as u64, Ordering::Relaxed);
}

/// `(batched stamps, tables they proved)` since start or the last
/// [`reset`].
pub fn batch_stamps() -> (u64, u64) {
    (
        BATCH_STAMPS.load(Ordering::Relaxed),
        BATCH_STAMP_TABLES.load(Ordering::Relaxed),
    )
}

pub(crate) fn record_window(admitted: usize) {
    WINDOWS.fetch_add(1, Ordering::Relaxed);
    WINDOW_TABLES.fetch_add(admitted as u64, Ordering::Relaxed);
}

/// `(batched captures, tables they read)` since start or the last
/// [`reset`].
pub fn batch_captures() -> (u64, u64) {
    (
        BATCH_CAPTURES.load(Ordering::Relaxed),
        BATCH_TABLES.load(Ordering::Relaxed),
    )
}

/// `(activation windows decided, tables they admitted)` since start or the
/// last [`reset`].
pub fn windows() -> (u64, u64) {
    (
        WINDOWS.load(Ordering::Relaxed),
        WINDOW_TABLES.load(Ordering::Relaxed),
    )
}

pub(crate) fn record_ahead(used: bool) {
    if used {
        AHEAD_USED.fetch_add(1, Ordering::Relaxed);
    } else {
        AHEAD_NOT_USED.fetch_add(1, Ordering::Relaxed);
    }
}

/// `(window captures taken ahead and used, taken ahead and not used)`
/// since start or the last [`reset`].
pub fn captures_ahead() -> (u64, u64) {
    (
        AHEAD_USED.load(Ordering::Relaxed),
        AHEAD_NOT_USED.load(Ordering::Relaxed),
    )
}

pub(crate) fn record_incident_lookup() {
    INCIDENT_LOOKUPS.fetch_add(1, Ordering::Relaxed);
}

/// Incident-store lookups made to resolve annotation incidents, since start
/// or the last [`reset`].
pub fn incident_lookups() -> u64 {
    INCIDENT_LOOKUPS.load(Ordering::Relaxed)
}

/// `(stamps, captures)` since start or the last [`reset`].
pub fn counts() -> (u64, u64) {
    (
        STAMPS.load(Ordering::Relaxed),
        CAPTURES.load(Ordering::Relaxed),
    )
}

/// Reset every counter (tests run single-threaded).
pub fn reset() {
    STAMPS.store(0, Ordering::Relaxed);
    CAPTURES.store(0, Ordering::Relaxed);
    INCIDENT_LOOKUPS.store(0, Ordering::Relaxed);
    BATCH_CAPTURES.store(0, Ordering::Relaxed);
    BATCH_TABLES.store(0, Ordering::Relaxed);
    WINDOWS.store(0, Ordering::Relaxed);
    WINDOW_TABLES.store(0, Ordering::Relaxed);
    BATCH_STAMPS.store(0, Ordering::Relaxed);
    BATCH_STAMP_TABLES.store(0, Ordering::Relaxed);
    AHEAD_USED.store(0, Ordering::Relaxed);
    AHEAD_NOT_USED.store(0, Ordering::Relaxed);
}
