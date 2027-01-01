//! Derive a monotonic `UInt64` `_version` from an event's source position.
//!
//! `ReplacingMergeTree(_version, _deleted)` keeps the row with the max `_version`
//! per key, so the version must increase with commit order. The Postgres LSN and
//! (eventually) the MySQL binlog position provide exactly that.

use deltaforge_config::ChVersionSource;
use deltaforge_core::Event;

/// Parse a Postgres LSN of the form `"X/Y"` (hex/hex) into a u64 that preserves
/// ordering: high 32 bits = `X`, low 32 bits = `Y`.
#[cfg(test)]
pub(crate) fn lsn_to_u64(lsn: &str) -> Option<u64> {
    let (hi, lo) = lsn.split_once('/')?;
    let hi = u64::from_str_radix(hi.trim(), 16).ok()?;
    let lo = u64::from_str_radix(lo.trim(), 16).ok()?;
    Some((hi << 32) | lo)
}

/// Derive the `_version` used for `ReplacingMergeTree` replacement / ordering.
///
/// `SourcePosition`: the event's commit version (its place in the source's
/// commit order; see `SourcePosition::commit_version`). A source event
/// recorded before commit versions (a replay journal) gets the lowest
/// version its transaction can have had: the PostgreSQL commit LSN, or the
/// commit second (MySQL, MariaDB) or cluster second (MongoDB) in the
/// version's unit. It never outranks a later change, so a replayed old event
/// cannot overwrite a newer row. An event a processor made is refused.
pub fn derive_version(
    event: &Event,
    source: ChVersionSource,
) -> Result<u64, String> {
    match source {
        ChVersionSource::TsMs => Ok(event.ts_ms.max(0) as u64),
        ChVersionSource::SourcePosition => event
            .source
            .position
            .commit_version
            .or_else(|| recorded_version(event))
            .ok_or_else(|| {
                format!(
                    "event of {} has no commit version (version_source: \
                     source_position needs one; a processor-made event has \
                     none)",
                    event.source.full_table_name()
                )
            }),
    }
}

/// The lowest commit version of a source event recorded without one.
fn recorded_version(event: &Event) -> Option<u64> {
    if event.is_synthetic() || event.source.snapshot.is_some() {
        return None;
    }
    let p = &event.source.position;
    let secs = || u64::try_from(event.source.ts_ms / 1000).ok();
    match event.source.connector.as_str() {
        "postgresql" | "postgres" => {
            let lsn = p.tx_final_lsn.as_deref()?;
            let (hi, lo) = lsn.split_once('/')?;
            Some(
                (u64::from_str_radix(hi, 16).ok()? << 32)
                    | u64::from_str_radix(lo, 16).ok()?,
            )
        }
        "mysql" | "mariadb" => secs()?.checked_mul(1_000_000),
        "mongodb" => Some(secs()? << 32),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pg_lsn_to_monotonic_u64() {
        let v = lsn_to_u64("16/B374D848").unwrap();
        assert_eq!(v, (0x16u64 << 32) | 0xB374_D848);
        assert!(lsn_to_u64("16/B374D849").unwrap() > v);
        assert!(lsn_to_u64("17/0").unwrap() > v);
    }

    #[test]
    fn the_version_is_the_commit_version_and_never_the_timestamp() {
        let mut e = crate::elasticsearch::test_support::mk_event(
            deltaforge_core::Op::Update,
            serde_json::json!({"id": 1}),
            serde_json::json!(null),
            "d",
            None,
            "t",
            1_700_000_000_000,
            None,
        );
        e.source.connector = "other".into();
        assert!(derive_version(&e, ChVersionSource::SourcePosition).is_err());
        e.source.position.commit_version = Some(7);
        assert_eq!(derive_version(&e, ChVersionSource::SourcePosition), Ok(7));
        assert_eq!(
            derive_version(&e, ChVersionSource::TsMs),
            Ok(1_700_000_000_000)
        );
    }

    /// Events journaled before commit versions replay with the lowest
    /// version their transaction can have had; a processor-made event and
    /// an old snapshot row get none.
    #[test]
    fn a_recorded_event_gets_its_lowest_commit_version() {
        let mut e = crate::elasticsearch::test_support::mk_event(
            deltaforge_core::Op::Update,
            serde_json::json!({"id": 1}),
            serde_json::json!(null),
            "d",
            None,
            "t",
            1_700_000_000_500,
            None,
        );
        let v = |e: &Event| derive_version(e, ChVersionSource::SourcePosition);
        e.source.connector = "postgresql".into();
        e.source.position.tx_final_lsn = Some("16/B374D848".into());
        assert_eq!(v(&e), Ok((0x16u64 << 32) | 0xB374_D848));
        e.source.connector = "mysql".into();
        assert_eq!(v(&e), Ok(1_700_000_000_000_000));
        e.source.connector = "mongodb".into();
        assert_eq!(v(&e), Ok(1_700_000_000u64 << 32));
        e.source.snapshot = Some("true".into());
        assert!(v(&e).is_err());
        e.source.snapshot = None;
        let synthetic = e.clone().mark_synthetic("p");
        assert!(v(&synthetic).is_err());
    }

    #[test]
    fn invalid_lsn_returns_none() {
        assert!(lsn_to_u64("not-an-lsn").is_none());
        assert!(lsn_to_u64("16").is_none());
    }
}
