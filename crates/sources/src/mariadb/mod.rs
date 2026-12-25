//! The MariaDB source (`type: mariadb`). MariaDB shares the MySQL binlog
//! format but not its GTIDs, server identity or catalog, so it has its own
//! position type and stream.

pub mod catalog;
pub mod checkpoint;
pub mod ddl_index;
pub mod ddl_reader;
pub(crate) mod drift;
pub(crate) mod generation;
pub mod gtid_position;
pub mod health;
mod jobs;
mod lookback;
pub(crate) mod online;
pub mod prover;
pub mod rotation;
pub(crate) mod schema_cache;
pub mod schema_loader;
pub(crate) mod server;
pub(crate) mod session;
pub(crate) mod snapshot;
pub mod source;

/// Connection options for the source's DSN now (after a credential
/// rotation, the new one).
pub(crate) fn opts_now(
    dsn: &crate::credentials::SharedDsn,
) -> Result<mysql_async::Opts, String> {
    crate::mysql::connect_opts(dsn.current().expose())
}

/// A topology id (32 lowercase hex digits, as the lineage records it) as
/// its 16 bytes; `None` for anything else.
pub fn topology_bytes(hex: &str) -> Option<[u8; 16]> {
    let canonical = hex.len() == 32
        && hex
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    canonical
        .then(|| u128::from_str_radix(hex, 16).ok())
        .flatten()
        .map(u128::to_be_bytes)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_topology_id_is_read_as_its_bytes_only_in_canonical_form() {
        let hex = "0123456789abcdef0123456789abcdef";
        let bytes = super::topology_bytes(hex).unwrap();
        assert_eq!(bytes[0], 0x01);
        assert_eq!(bytes[15], 0xef);
        for bad in [
            "",
            "0123",
            &hex.to_uppercase(),
            &format!("{hex}0"),
            "g123456789abcdef0123456789abcdef",
        ] {
            assert_eq!(super::topology_bytes(bad), None, "{bad}");
        }
    }
}
