use crate::binlog_error::BinlogError;
use byteorder::{LittleEndian, ReadBytesExt};
use serde::{Deserialize, Serialize};
use std::fmt::Write;
use std::io::Cursor;

#[derive(Debug, Deserialize, Serialize, Clone)]
pub struct GtidEvent {
    pub flags: u8,
    pub gtid: String,
    /// When the transaction was committed on its originating server, in
    /// microseconds since the epoch (MySQL 8.0.1 and later; replicas keep
    /// it). DeltaForge patch.
    #[serde(default)]
    pub original_commit_us: Option<u64>,
}

impl GtidEvent {
    pub fn parse(cursor: &mut Cursor<&Vec<u8>>) -> Result<Self, BinlogError> {
        // refer: https://dev.mysql.com/doc/refman/8.0/en/replication-gtids-concepts.html
        // refer: https://dev.mysql.com/doc/dev/mysql-server/latest/classbinary__log_1_1Gtid__event.html
        let flags = cursor.read_u8()?;
        // `uuid:gno` written once into one buffer (DeltaForge patch: this
        // runs for every transaction).
        let mut gtid = String::with_capacity(36 + 1 + 20);
        Self::write_uuid(cursor, &mut gtid)?;
        let gno = cursor.read_u64::<LittleEndian>()?;
        write!(gtid, ":{gno}")?;
        let original_commit_us = Self::read_commit_timestamps(cursor)?;
        Ok(GtidEvent {
            flags,
            gtid,
            original_commit_us,
        })
    }

    /// After the GTID: the logical clock (type code 2, `last_committed`,
    /// `sequence_number`), then `immediate_commit_timestamp` (7 bytes; its
    /// top bit set when `original_commit_timestamp`, 7 bytes, follows;
    /// otherwise the original is the immediate one). `None` for a server
    /// that writes no timestamps.
    fn read_commit_timestamps(cursor: &mut Cursor<&Vec<u8>>) -> Result<Option<u64>, BinlogError> {
        const LOGICAL_TIMESTAMP_TYPECODE: u8 = 2;
        const ORIGINAL_FOLLOWS: u64 = 1 << 55;
        let left = |c: &Cursor<&Vec<u8>>| (c.get_ref().len() as u64).saturating_sub(c.position());
        if left(cursor) < 1 + 16 + 7 {
            return Ok(None);
        }
        if cursor.read_u8()? != LOGICAL_TIMESTAMP_TYPECODE {
            return Ok(None);
        }
        let _last_committed = cursor.read_u64::<LittleEndian>()?;
        let _sequence_number = cursor.read_u64::<LittleEndian>()?;
        let immediate = cursor.read_uint::<LittleEndian>(7)?;
        if immediate & ORIGINAL_FOLLOWS == 0 {
            return Ok(Some(immediate));
        }
        if left(cursor) < 7 {
            return Ok(None);
        }
        Ok(Some(cursor.read_uint::<LittleEndian>(7)?))
    }

    pub fn read_uuid(cursor: &mut Cursor<&Vec<u8>>) -> Result<String, BinlogError> {
        let mut s = String::with_capacity(36);
        Self::write_uuid(cursor, &mut s)?;
        Ok(s)
    }

    /// The next 16 bytes as a lowercase hyphenated UUID (8-4-4-4-12 hex digits).
    fn write_uuid(cursor: &mut Cursor<&Vec<u8>>, out: &mut String) -> Result<(), BinlogError> {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut b = [0u8; 16];
        std::io::Read::read_exact(cursor, &mut b)?;
        for (i, x) in b.iter().enumerate() {
            if matches!(i, 4 | 6 | 8 | 10) {
                out.push('-');
            }
            out.push(HEX[(x >> 4) as usize] as char);
            out.push(HEX[(x & 0xf) as usize] as char);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(flags: u8, sid: [u8; 16], gno: u64) -> Vec<u8> {
        let mut b = vec![flags];
        b.extend_from_slice(&sid);
        b.extend_from_slice(&gno.to_le_bytes());
        b
    }

    fn with_timestamps(mut b: Vec<u8>, immediate: u64, original: Option<u64>) -> Vec<u8> {
        b.push(2);
        b.extend_from_slice(&7u64.to_le_bytes());
        b.extend_from_slice(&8u64.to_le_bytes());
        let flagged = if original.is_some() {
            immediate | (1 << 55)
        } else {
            immediate
        };
        b.extend_from_slice(&flagged.to_le_bytes()[..7]);
        if let Some(o) = original {
            b.extend_from_slice(&o.to_le_bytes()[..7]);
        }
        b.extend_from_slice(&[0xfc, 0, 1]); // transaction length and more
        b
    }

    /// The original commit timestamp is read when the server writes it, the
    /// immediate one stands for it when the original is not written, and
    /// an event without timestamps has none.
    #[test]
    fn the_original_commit_timestamp_is_read() {
        let sid = [7u8; 16];
        let ts = 1_767_225_600_123_456u64;
        let b = with_timestamps(event(0, sid, 5), ts + 9, Some(ts));
        assert_eq!(
            GtidEvent::parse(&mut Cursor::new(&b))
                .unwrap()
                .original_commit_us,
            Some(ts)
        );
        let b = with_timestamps(event(0, sid, 5), ts, None);
        assert_eq!(
            GtidEvent::parse(&mut Cursor::new(&b))
                .unwrap()
                .original_commit_us,
            Some(ts)
        );
        let b = event(0, sid, 5);
        assert_eq!(
            GtidEvent::parse(&mut Cursor::new(&b))
                .unwrap()
                .original_commit_us,
            None
        );
    }

    #[test]
    fn a_gtid_reads_as_its_lowercase_uuid_and_number() {
        let sid = [
            0xf3, 0xbc, 0x6e, 0x9d, 0xe1, 0x27, 0x11, 0xf1, 0x97, 0x4c, 0x02, 0x42, 0xac, 0x1d,
            0x00, 0x03,
        ];
        let b = event(1, sid, 2402528);
        let g = GtidEvent::parse(&mut Cursor::new(&b)).unwrap();
        assert_eq!(g.flags, 1);
        assert_eq!(g.gtid, "f3bc6e9d-e127-11f1-974c-0242ac1d0003:2402528");
    }

    #[test]
    fn every_byte_value_and_the_number_extremes_read_as_hex_and_decimal() {
        for (start, gno) in [(0u8, 0u64), (16, 1), (240, u64::MAX)] {
            let sid: [u8; 16] = std::array::from_fn(|i| start.wrapping_add(i as u8));
            let b = event(0, sid, gno);
            let hex: Vec<String> = sid.iter().map(|x| format!("{x:02x}")).collect();
            let want = format!(
                "{}-{}-{}-{}-{}:{gno}",
                hex[0..4].concat(),
                hex[4..6].concat(),
                hex[6..8].concat(),
                hex[8..10].concat(),
                hex[10..16].concat()
            );
            assert_eq!(GtidEvent::parse(&mut Cursor::new(&b)).unwrap().gtid, want);
        }
    }

    #[test]
    fn a_short_event_is_an_error() {
        let b = event(0, [0; 16], 7);
        for n in [0, 1, 10, 17, 24] {
            let short = b[..n].to_vec();
            assert!(
                GtidEvent::parse(&mut Cursor::new(&short)).is_err(),
                "{n} bytes"
            );
        }
    }
}
