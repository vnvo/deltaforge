//! Derive the external `version` for ES upserts — monotonic with commit order.
//!
//! `version_type=external_gte` makes ES keep the highest version per `_id`, so
//! replays and out-of-order batches converge to the source's current state;
//! changes of one transaction share a version and apply in delivery order.
//! The same rule as the ClickHouse `_version`.

use deltaforge_config::{ChVersionSource, EsVersionSource};
use deltaforge_core::Event;

pub fn derive_es_version(
    ev: &Event,
    src: EsVersionSource,
) -> Result<u64, String> {
    crate::clickhouse::version::derive_version(
        ev,
        match src {
            EsVersionSource::TsMs => ChVersionSource::TsMs,
            EsVersionSource::SourcePosition => ChVersionSource::SourcePosition,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::elasticsearch::test_support::mk_event;
    use deltaforge_core::Op;
    use serde_json::json;

    fn ev(lsn: Option<&str>, ts_ms: i64) -> Event {
        mk_event(
            Op::Update,
            json!({}),
            json!(null),
            "d",
            None,
            "t",
            ts_ms,
            lsn,
        )
    }

    #[test]
    fn uses_the_commit_version() {
        let mut e = ev(None, 1000);
        e.source.connector = "other".into();
        assert!(
            derive_es_version(&e, EsVersionSource::SourcePosition).is_err()
        );
        e.source.position.commit_version = Some(42);
        assert_eq!(
            derive_es_version(&e, EsVersionSource::SourcePosition),
            Ok(42)
        );
        assert_eq!(derive_es_version(&e, EsVersionSource::TsMs), Ok(1000));
    }
}
