//! The unique id of each message: the event's idempotency key, or, for an
//! event without an event id, the key with a payload hash and the event's
//! place among identical events.

use std::collections::HashMap;

use deltaforge_core::Event;
use sha2::{Digest, Sha256};

/// The unique id of each event (`payloads[i]` is event `i`'s encoded
/// payload). An event with an event id: its idempotency key. Without one:
/// `{idempotency_key}#{payload hash}.{n}`, `n` the event's place among the
/// events of this call with the same key and payload (a source transaction
/// is replayed whole, so `n` is stable).
pub(crate) fn unique_ids(events: &[&Event], payloads: &[&[u8]]) -> Vec<String> {
    let mut seen: HashMap<(String, String), usize> = HashMap::new();
    events
        .iter()
        .zip(payloads)
        .map(|(e, p)| {
            let key = e.idempotency_key();
            if e.event_id.is_some() {
                return key;
            }
            let hash = hex::encode(&Sha256::digest(p)[..8]);
            let n = seen.entry((key.clone(), hash.clone())).or_default();
            let id = format!("{key}#{hash}.{n}");
            *n += 1;
            id
        })
        .collect()
}

/// A deduplication id within service limits: the lowercase hex SHA-256 of
/// the unique id (64 characters).
pub(crate) fn dedup_id(unique_id: &str) -> String {
    hex::encode(Sha256::digest(unique_id.as_bytes()))
}

/// A Kinesis partition key: `key` when it has 1 to 256 characters, else
/// the lowercase hex SHA-256 of `key` (64 characters).
pub(crate) fn partition_key(key: &str) -> String {
    let n = key.chars().count();
    if (1..=256).contains(&n) {
        key.to_string()
    } else {
        hex::encode(Sha256::digest(key.as_bytes()))
    }
}

/// A Pub/Sub ordering key: `key` when it has 1 to 1,024 bytes, else the
/// lowercase hex SHA-256 of `key` (64 characters).
pub(crate) fn ordering_key(key: &str) -> String {
    if (1..=1024).contains(&key.len()) {
        key.to_string()
    } else {
        hex::encode(Sha256::digest(key.as_bytes()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_long_ordering_key_is_hashed() {
        let ok = "a".repeat(1024);
        assert_eq!(ordering_key(&ok), ok);
        let long = "a".repeat(1025);
        let h = ordering_key(&long);
        assert_eq!(h.len(), 64);
        assert!(h.bytes().all(|b| b.is_ascii_hexdigit()));
    }

    #[test]
    fn a_long_partition_key_is_hashed() {
        assert_eq!(partition_key("k"), "k");
        let long = "é".repeat(257);
        let p = partition_key(&long);
        assert_eq!(p.len(), 64);
        assert!(p.bytes().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(partition_key(&"é".repeat(256)), "é".repeat(256));
    }

    #[test]
    fn ids_are_unique_for_events_without_an_id() {
        let mut a = crate::test_registry::row_event();
        a.event_id = None;
        let b = a.clone();
        let with_id = crate::test_registry::row_event();
        let p: &[u8] = b"{\"same\":1}";
        let ids = unique_ids(&[&a, &b, &with_id], &[p, p, p]);
        assert!(ids[0].ends_with(".0"), "{}", ids[0]);
        assert!(ids[1].ends_with(".1"), "{}", ids[1]);
        assert_ne!(ids[0], ids[1]);
        assert!(ids[0].starts_with(&a.idempotency_key()));
        assert_eq!(ids[2], with_id.idempotency_key());
        assert_eq!(dedup_id(&ids[0]).len(), 64);
        assert_ne!(dedup_id(&ids[0]), dedup_id(&ids[1]));
    }
}
