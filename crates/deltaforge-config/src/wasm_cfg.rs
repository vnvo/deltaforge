//! The `wasm` processor's limits and component hash.

use serde::{Deserialize, Deserializer, Serialize};

/// Default fuel per call (about a second of CPU).
pub const DEFAULT_WASM_FUEL: u64 = 1_000_000_000;
/// Default cap of the guest's linear memory, in MiB.
pub const DEFAULT_WASM_MEM_MB: u64 = 64;
/// Default wall time per batch, in milliseconds.
pub const DEFAULT_WASM_TIMEOUT_MS: u64 = 5000;

/// The limits of one `wasm` processor. All are enforced; `0` is refused.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct WasmLimits {
    /// Fuel per call (approximate instructions).
    #[serde(
        default,
        deserialize_with = "nonzero_fuel",
        skip_serializing_if = "Option::is_none"
    )]
    pub fuel: Option<u64>,
    /// Cap of the guest's linear memory, in MiB.
    #[serde(
        default,
        deserialize_with = "nonzero_mem_mb",
        skip_serializing_if = "Option::is_none"
    )]
    pub mem_mb: Option<u64>,
    /// Wall time per batch (one deadline for all its calls), in milliseconds.
    #[serde(
        default,
        deserialize_with = "nonzero_timeout_ms",
        skip_serializing_if = "Option::is_none"
    )]
    pub timeout_ms: Option<u64>,
}

impl WasmLimits {
    pub fn fuel(&self) -> u64 {
        self.fuel.unwrap_or(DEFAULT_WASM_FUEL)
    }

    pub fn mem_mb(&self) -> u64 {
        self.mem_mb.unwrap_or(DEFAULT_WASM_MEM_MB)
    }

    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms.unwrap_or(DEFAULT_WASM_TIMEOUT_MS)
    }

    /// Refuses a limit of `0` (it does not mean "unlimited").
    pub fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("fuel", self.fuel),
            ("mem_mb", self.mem_mb),
            ("timeout_ms", self.timeout_ms),
        ] {
            if value == Some(0) {
                return Err(format!(
                    "wasm limits: {name} must be greater than 0"
                ));
            }
        }
        Ok(())
    }
}

fn nonzero<'de, D: Deserializer<'de>>(
    d: D,
    name: &str,
) -> Result<Option<u64>, D::Error> {
    // `null` is an absent limit (the default).
    match Option::<u64>::deserialize(d)? {
        None => Ok(None),
        Some(0) => Err(serde::de::Error::custom(format!(
            "wasm limits: {name} must be greater than 0 (0 does not mean unlimited)"
        ))),
        Some(v) => Ok(Some(v)),
    }
}

fn nonzero_fuel<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<u64>, D::Error> {
    nonzero(d, "fuel")
}

fn nonzero_mem_mb<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<u64>, D::Error> {
    nonzero(d, "mem_mb")
}

fn nonzero_timeout_ms<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<Option<u64>, D::Error> {
    nonzero(d, "timeout_ms")
}

/// Checks that `hash` is a SHA-256 in hex (64 hex digits).
pub fn validate_wasm_sha256(hash: &str) -> Result<(), String> {
    if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        Ok(())
    } else {
        Err(format!("wasm sha256 must be 64 hex digits, got {:?}", hash))
    }
}

pub(crate) fn sha256_hex<'de, D: Deserializer<'de>>(
    d: D,
) -> Result<String, D::Error> {
    let hash = String::deserialize(d)?;
    validate_wasm_sha256(&hash).map_err(serde::de::Error::custom)?;
    Ok(hash)
}
