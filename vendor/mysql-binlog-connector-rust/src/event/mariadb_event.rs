//! DeltaForge patch: MariaDB binlog events.
//!
//! refer: https://mariadb.com/kb/en/gtid_event/,
//! https://mariadb.com/kb/en/gtid_list_event/,
//! https://mariadb.com/kb/en/annotate_rows_event/,
//! https://mariadb.com/kb/en/binlog_checkpoint_event/,
//! https://mariadb.com/kb/en/compressed-binary-log/

use std::fmt;
use std::io::{Cursor, Read};

use byteorder::{BigEndian, LittleEndian, ReadBytesExt};
use serde::{Deserialize, Serialize};

use crate::binlog_error::BinlogError;

/// One MariaDB GTID: `domain-server-sequence`.
#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MariadbGtid {
    pub domain_id: u32,
    pub server_id: u32,
    pub sequence: u64,
}

impl fmt::Display for MariadbGtid {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}-{}", self.domain_id, self.server_id, self.sequence)
    }
}

/// The transaction is a single statement without BEGIN (DDL, or a
/// non-transactional statement).
pub const FL_STANDALONE: u8 = 0x01;
/// The event carries a group commit id.
pub const FL_GROUP_COMMIT_ID: u8 = 0x02;
/// The transaction is an XA PREPARE.
pub const FL_PREPARED_XA: u8 = 0x40;
/// The transaction is an XA COMMIT or XA ROLLBACK.
pub const FL_COMPLETED_XA: u8 = 0x80;

/// GTID_EVENT (162): starts every transaction (event group).
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MariadbGtidEvent {
    pub gtid: MariadbGtid,
    pub flags: u8,
    pub commit_id: Option<u64>,
}

impl MariadbGtidEvent {
    /// `server_id` is the event header's.
    pub fn parse(cursor: &mut Cursor<&Vec<u8>>, server_id: u32) -> Result<Self, BinlogError> {
        let sequence = cursor.read_u64::<LittleEndian>()?;
        let domain_id = cursor.read_u32::<LittleEndian>()?;
        let flags = cursor.read_u8()?;
        let commit_id = if flags & FL_GROUP_COMMIT_ID != 0 {
            Some(cursor.read_u64::<LittleEndian>()?)
        } else {
            None
        };
        Ok(Self {
            gtid: MariadbGtid {
                domain_id,
                server_id,
                sequence,
            },
            flags,
            commit_id,
        })
    }

    /// No BEGIN follows: the group is one statement.
    pub fn standalone(&self) -> bool {
        self.flags & FL_STANDALONE != 0
    }

    /// An XA PREPARE, XA COMMIT or XA ROLLBACK group.
    pub fn xa(&self) -> bool {
        self.flags & (FL_PREPARED_XA | FL_COMPLETED_XA) != 0
    }
}

/// GTID_LIST_EVENT (163): the binlog state (last GTID of each domain and
/// server) at the start of a binlog file.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct MariadbGtidListEvent {
    pub gtids: Vec<MariadbGtid>,
}

impl MariadbGtidListEvent {
    pub fn parse(cursor: &mut Cursor<&Vec<u8>>) -> Result<Self, BinlogError> {
        // The low 28 bits count the GTIDs, the high 4 are flags.
        let count = cursor.read_u32::<LittleEndian>()? & 0x0fff_ffff;
        let mut gtids = Vec::with_capacity(count.min(1024) as usize);
        for _ in 0..count {
            let domain_id = cursor.read_u32::<LittleEndian>()?;
            let server_id = cursor.read_u32::<LittleEndian>()?;
            let sequence = cursor.read_u64::<LittleEndian>()?;
            gtids.push(MariadbGtid {
                domain_id,
                server_id,
                sequence,
            });
        }
        Ok(Self { gtids })
    }
}

/// ANNOTATE_ROWS_EVENT (160): the statement of the rows events after it.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct AnnotateRowsEvent {
    pub query: String,
}

impl AnnotateRowsEvent {
    pub fn parse(cursor: &mut Cursor<&Vec<u8>>) -> Result<Self, BinlogError> {
        let mut bytes = Vec::new();
        cursor.read_to_end(&mut bytes)?;
        Ok(Self {
            query: String::from_utf8_lossy(&bytes).into_owned(),
        })
    }
}

/// BINLOG_CHECKPOINT_EVENT (161): the oldest binlog file crash recovery
/// needs.
#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct BinlogCheckpointEvent {
    pub file: String,
}

impl BinlogCheckpointEvent {
    pub fn parse(cursor: &mut Cursor<&Vec<u8>>) -> Result<Self, BinlogError> {
        let len = cursor.read_u32::<LittleEndian>()? as usize;
        let mut bytes = vec![0u8; len];
        cursor.read_exact(&mut bytes)?;
        Ok(Self {
            file: String::from_utf8(bytes)
                .map_err(|e| BinlogError::UnexpectedData(format!("checkpoint file: {e}")))?,
        })
    }
}

/// The data of a MariaDB compressed event part: one header byte (high bit
/// set, algorithm 0 = zlib in bits 4-6, the length's byte count in bits
/// 0-2), the uncompressed length (big endian), then the zlib stream.
/// Anything else is refused.
pub fn uncompress(buf: &[u8]) -> Result<Vec<u8>, BinlogError> {
    let bad = |why: &str| BinlogError::UnexpectedData(format!("compressed event: {why}"));
    let head = *buf.first().ok_or_else(|| bad("empty"))?;
    if head & 0xf0 != 0x80 {
        return Err(bad(&format!("unknown header byte {head:#04x}")));
    }
    let lenlen = (head & 0x07) as usize;
    if !(1..=4).contains(&lenlen) || buf.len() < 1 + lenlen {
        return Err(bad("bad length field"));
    }
    let mut len_cursor = Cursor::new(&buf[1..1 + lenlen]);
    let len = len_cursor.read_uint::<BigEndian>(lenlen)? as usize;
    let mut out = Vec::with_capacity(len);
    flate2::read::ZlibDecoder::new(&buf[1 + lenlen..])
        .take(len as u64 + 1)
        .read_to_end(&mut out)
        .map_err(|e| bad(&format!("zlib: {e}")))?;
    if out.len() != len {
        return Err(bad(&format!("{} bytes, the header says {len}", out.len())));
    }
    Ok(out)
}
