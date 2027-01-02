//! The Protobuf wire format, written directly from the values conversion
//! writes to an Avro schema (a third [`Out`], beside `BytesOut` and
//! `ValueOut`), following the [`Wire`] tree of the schema generated from it
//! (see [`super::proto_schema`]).
//!
//! Values arrive in the Avro schema's order; each goes to the pending target
//! (a field number and its wire). A nested message, a wrapper message and a
//! map entry are length-delimited: the length is written when the message
//! ends. The null branch of a union writes nothing (the field is absent).
//! A value whose kind does not fit its target, which a schema generated from
//! the same Avro schema never gives, is recorded and fails the encode.

use super::avro_plan::Out;
use super::proto_schema::{MessageWire, Scalar, Wire};

/// The target of a union's null branch.
static NULL: Wire = Wire::Null;

const VARINT: u32 = 0;
const FIXED64: u32 = 1;
const LEN: u32 = 2;

enum Frame<'w> {
    /// A message: its wire, the index of its next field, and where its
    /// content starts (`None` for the root, which has no length).
    Message {
        wire: &'w MessageWire,
        next: usize,
        start: Option<usize>,
    },
    /// Repeated items of a field.
    Array { number: u32, item: &'w Wire },
    /// Map entries of a field.
    Map { number: u32, value: &'w Wire },
    /// A wrapper message or map entry, closed when its value ends.
    Wrap { start: usize },
}

pub(super) struct ProtoOut<'w> {
    buf: Vec<u8>,
    root: &'w MessageWire,
    stack: Vec<Frame<'w>>,
    /// The target of the next value.
    pending: Option<(u32, &'w Wire)>,
    /// What did not fit (`a date`), first first.
    errors: Vec<&'static str>,
}

#[derive(Clone, Copy)]
pub(super) struct Mark<'w> {
    len: usize,
    depth: usize,
    pending: Option<(u32, &'w Wire)>,
    errors: usize,
}

impl<'w> ProtoOut<'w> {
    /// An output starting with `prefix` (the wire-format header) for a
    /// message of `root`'s wire.
    pub(super) fn with_prefix(prefix: &[u8], root: &'w MessageWire) -> Self {
        let mut buf = Vec::with_capacity(256);
        buf.extend_from_slice(prefix);
        Self {
            buf,
            root,
            stack: Vec::with_capacity(8),
            pending: None,
            errors: Vec::new(),
        }
    }

    /// The bytes, or what first did not fit the generated schema.
    pub(super) fn finish(self) -> Result<Vec<u8>, &'static str> {
        match self.errors.into_iter().next() {
            Some(e) => Err(e),
            None if !self.stack.is_empty() => Err("an unterminated message"),
            None => Ok(self.buf),
        }
    }

    fn fail(&mut self, what: &'static str) {
        self.errors.push(what);
    }

    fn varint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.buf.push((v as u8) | 0x80);
            v >>= 7;
        }
        self.buf.push(v as u8);
    }

    fn tag(&mut self, number: u32, wire_type: u32) {
        self.varint(((number as u64) << 3) | wire_type as u64);
    }

    fn len_bytes(&mut self, number: u32, b: &[u8]) {
        self.tag(number, LEN);
        self.varint(b.len() as u64);
        self.buf.extend_from_slice(b);
    }

    /// Open a length-delimited field: its tag and a one-byte length
    /// placeholder; the content's start.
    fn open(&mut self, number: u32) -> usize {
        self.tag(number, LEN);
        self.buf.push(0);
        self.buf.len()
    }

    /// Write the length of the content from `start`, widening the
    /// placeholder when the length needs more than one byte.
    fn close(&mut self, start: usize) {
        let len = self.buf.len() - start;
        let mut v = len as u64;
        let mut enc = [0u8; 10];
        let mut n = 0;
        while v >= 0x80 {
            enc[n] = (v as u8) | 0x80;
            v >>= 7;
            n += 1;
        }
        enc[n] = v as u8;
        n += 1;
        self.buf.splice(start - 1..start, enc[..n].iter().copied());
    }

    /// The target of the value that starts now. A wrapped target opens its
    /// wrapper message, whose one field is the target then.
    fn target(&mut self) -> Option<(u32, &'w Wire)> {
        loop {
            let (number, wire) = self.pending.take()?;
            if let Wire::Wrapped(field, inner) = wire {
                let start = self.open(number);
                self.stack.push(Frame::Wrap { start });
                self.pending = Some((*field, inner));
                continue;
            }
            return Some((number, wire));
        }
    }

    /// A value ended: close the wrappers it completes, and make the next
    /// array item the target.
    fn done(&mut self) {
        while let Some(top) = self.stack.last() {
            match *top {
                Frame::Wrap { start } => {
                    self.stack.pop();
                    self.close(start);
                }
                Frame::Array { number, item } => {
                    self.pending = Some((number, item));
                    return;
                }
                _ => return,
            }
        }
    }

    /// A scalar of the target: `write` gets the field number, or the value
    /// is recorded as a mismatch.
    fn scalar(
        &mut self,
        what: &'static str,
        write: impl FnOnce(&mut Self, u32, Scalar) -> bool,
    ) {
        match self.target() {
            Some((number, Wire::Scalar(s))) => {
                if !write(self, number, *s) {
                    self.fail(what);
                }
            }
            _ => self.fail(what),
        }
        self.done();
    }

    fn timestamp(&mut self, number: u32, seconds: i64, nanos: i32) {
        let start = self.open(number);
        if seconds != 0 {
            self.tag(1, VARINT);
            self.varint(seconds as u64);
        }
        if nanos != 0 {
            self.tag(2, VARINT);
            self.varint(nanos as i64 as u64);
        }
        self.close(start);
    }
}

/// The seconds a `google.protobuf.Timestamp` may hold: 0001-01-01T00:00:00Z
/// to 9999-12-31T23:59:59Z. A value outside is refused (a conversion
/// failure), never written as an invalid timestamp.
const TIMESTAMP_SECONDS: std::ops::RangeInclusive<i64> =
    -62_135_596_800..=253_402_300_799;

/// Split a count of `unit`s per second since the epoch into seconds and
/// non-negative nanoseconds.
fn split(v: i64, per_second: i64, nanos_per_unit: i64) -> (i64, i32) {
    let s = v.div_euclid(per_second);
    let n = v.rem_euclid(per_second) * nanos_per_unit;
    (s, n as i32)
}

/// A day count since the epoch as native JSON writes a date (any year: one
/// outside 0..=9999 with a sign and at least five digits).
fn date_text(days: i32) -> Option<String> {
    Some(crate::canonical::render::civil_date_text(&civil(
        days as i64,
    )?))
}

fn civil(days: i64) -> Option<crate::canonical::CivilDate> {
    let (y, m, d) = crate::canonical::civil_from_days(days);
    crate::canonical::CivilDate::new(i32::try_from(y).ok()?, m as u8, d as u8)
        .ok()
}

fn time_text(micros: i64) -> Option<String> {
    let secs = u32::try_from(micros.div_euclid(1_000_000)).ok()?;
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as u32;
    let t = chrono::NaiveTime::from_num_seconds_from_midnight_opt(secs, nanos)?;
    Some(t.format("%H:%M:%S%.6f").to_string())
}

/// A naive date-time in microseconds as native JSON writes one, with six
/// fractional digits.
fn local_text(micros: i64) -> Option<String> {
    use crate::canonical::{DateTimeValue, MICROS_PER_DAY, Precision};
    let value = DateTimeValue::Civil {
        date: civil(micros.div_euclid(MICROS_PER_DAY))?,
        micros_of_day: micros.rem_euclid(MICROS_PER_DAY),
        precision: Precision::Fixed(6),
    };
    Some(crate::canonical::render::datetime_text(&value))
}

impl<'w> Out for ProtoOut<'w> {
    type Mark = Mark<'w>;

    fn mark(&self) -> Mark<'w> {
        Mark {
            len: self.buf.len(),
            depth: self.stack.len(),
            pending: self.pending,
            errors: self.errors.len(),
        }
    }

    fn reset(&mut self, m: Mark<'w>) {
        self.buf.truncate(m.len);
        self.stack.truncate(m.depth);
        self.pending = m.pending;
        self.errors.truncate(m.errors);
    }

    fn null(&mut self) {
        match self.target() {
            Some((_, Wire::Null)) => {}
            _ => self.fail("null"),
        }
        self.done();
    }

    fn boolean(&mut self, b: bool) {
        self.scalar("a boolean", |o, n, s| {
            s == Scalar::Bool && {
                o.tag(n, VARINT);
                o.varint(u64::from(b));
                true
            }
        });
    }

    fn int(&mut self, v: i32) {
        self.long(v as i64);
    }

    fn long(&mut self, v: i64) {
        self.scalar("an integer", |o, n, s| {
            s == Scalar::Int64 && {
                o.tag(n, VARINT);
                o.varint(v as u64);
                true
            }
        });
    }

    fn float(&mut self, v: f32) {
        self.double(v as f64);
    }

    fn double(&mut self, v: f64) {
        self.scalar("a floating-point number", |o, n, s| {
            s == Scalar::Double && {
                o.tag(n, FIXED64);
                o.buf.extend_from_slice(&v.to_le_bytes());
                true
            }
        });
    }

    fn date(&mut self, days: i32) {
        self.scalar("a date", |o, n, s| match (s, date_text(days)) {
            (Scalar::String, Some(t)) => {
                o.len_bytes(n, t.as_bytes());
                true
            }
            _ => false,
        });
    }

    fn time_millis(&mut self, v: i32) {
        self.time_micros(v as i64 * 1_000);
    }

    fn time_micros(&mut self, v: i64) {
        self.scalar("a time", |o, n, s| match (s, time_text(v)) {
            (Scalar::String, Some(t)) => {
                o.len_bytes(n, t.as_bytes());
                true
            }
            _ => false,
        });
    }

    fn timestamp_millis(&mut self, v: i64) {
        match v.checked_mul(1_000) {
            Some(micros) => self.timestamp_micros(micros),
            None => {
                self.fail("a timestamp");
                self.done();
            }
        }
    }

    /// A UTC instant: a `google.protobuf.Timestamp` in the years 0001 to
    /// 9999 (outside, the value is refused, never written invalid), or its
    /// ISO-8601 text (a PostgreSQL `timestamptz` field: any year).
    fn timestamp_micros(&mut self, v: i64) {
        self.scalar("a timestamp in the years 0001 to 9999", |o, n, s| {
            let (secs, nanos) = split(v, 1_000_000, 1_000);
            match s {
                Scalar::Timestamp if TIMESTAMP_SECONDS.contains(&secs) => {
                    o.timestamp(n, secs, nanos);
                    true
                }
                Scalar::String => match local_text(v) {
                    Some(t) => {
                        o.len_bytes(n, format!("{t}Z").as_bytes());
                        true
                    }
                    None => false,
                },
                _ => false,
            }
        });
    }

    fn local_timestamp_millis(&mut self, v: i64) {
        self.local_timestamp_micros(v.saturating_mul(1_000));
    }

    fn local_timestamp_micros(&mut self, v: i64) {
        self.scalar("a local timestamp", |o, n, s| match (s, local_text(v)) {
            (Scalar::String, Some(t)) => {
                o.len_bytes(n, t.as_bytes());
                true
            }
            _ => false,
        });
    }

    fn bytes(&mut self, b: &[u8]) {
        self.scalar("bytes", |o, n, s| {
            s == Scalar::Bytes && {
                o.len_bytes(n, b);
                true
            }
        });
    }

    fn string(&mut self, text: &str) {
        self.scalar("a string", |o, n, s| match s {
            Scalar::String => {
                o.len_bytes(n, text.as_bytes());
                true
            }
            // BIGINT UNSIGNED: its exact decimal text.
            Scalar::Uint64 => match text.parse::<u64>() {
                Ok(v) => {
                    o.tag(n, VARINT);
                    o.varint(v);
                    true
                }
                Err(_) => false,
            },
            _ => false,
        });
    }

    fn uuid(&mut self, u: &[u8; 16]) {
        let owned = uuid::Uuid::from_bytes(*u).hyphenated().to_string();
        self.scalar("a uuid", |o, n, sc| {
            sc == Scalar::String && {
                o.len_bytes(n, owned.as_bytes());
                true
            }
        });
    }

    fn fixed(&mut self, b: &[u8]) {
        self.bytes(b);
    }

    fn enum_symbol(&mut self, index: u32, _: &str) {
        match self.target() {
            Some((number, Wire::Enum(values))) => {
                match values.get(index as usize) {
                    Some(&value) => {
                        self.tag(number, VARINT);
                        self.varint(u64::from(value));
                    }
                    None => self.fail("an enum symbol"),
                }
            }
            _ => self.fail("an enum symbol"),
        }
        self.done();
    }

    fn union_branch(&mut self, index: u32) {
        match self.target() {
            Some((_, Wire::Union(branches))) => {
                match branches.get(index as usize) {
                    Some(Some((number, wire))) => {
                        self.pending = Some((*number, wire));
                    }
                    Some(None) => self.pending = Some((0, &NULL)),
                    None => self.fail("a union branch"),
                }
            }
            _ => self.fail("a union"),
        }
    }

    fn record_begin(&mut self, _: usize) {
        if self.stack.is_empty() && self.pending.is_none() {
            // The root message: no tag, no length.
            self.stack.push(Frame::Message {
                wire: self.root,
                next: 0,
                start: None,
            });
            return;
        }
        match self.target() {
            Some((number, Wire::Message(m))) => {
                let start = self.open(number);
                self.stack.push(Frame::Message {
                    wire: m,
                    next: 0,
                    start: Some(start),
                });
            }
            _ => self.fail("a record"),
        }
    }

    fn field(&mut self, _: &str) {
        match self.stack.last_mut() {
            Some(Frame::Message { wire, next, .. }) => {
                match wire.fields.get(*next) {
                    Some((number, w)) => {
                        *next += 1;
                        self.pending = Some((*number, w));
                    }
                    None => self.fail("a field"),
                }
            }
            _ => self.fail("a field"),
        }
    }

    fn record_end(&mut self) {
        match self.stack.pop() {
            Some(Frame::Message { start, .. }) => {
                if let Some(start) = start {
                    self.close(start);
                }
                self.pending = None;
                self.done();
            }
            _ => self.fail("the end of a record"),
        }
    }

    fn array_begin(&mut self, items: usize) {
        match self.target() {
            Some((number, Wire::Array(item))) => {
                self.stack.push(Frame::Array { number, item });
                if items > 0 {
                    self.pending = Some((number, item));
                }
            }
            _ => self.fail("an array"),
        }
    }

    fn array_end(&mut self) {
        match self.stack.pop() {
            Some(Frame::Array { .. }) => {
                self.pending = None;
                self.done();
            }
            _ => self.fail("the end of an array"),
        }
    }

    fn map_begin(&mut self, _: usize) {
        match self.target() {
            Some((number, Wire::Map(value))) => {
                self.stack.push(Frame::Map { number, value });
            }
            _ => self.fail("a map"),
        }
    }

    fn map_key(&mut self, key: &str) {
        match self.stack.last() {
            Some(&Frame::Map { number, value }) => {
                let start = self.open(number);
                self.stack.push(Frame::Wrap { start });
                self.len_bytes(1, key.as_bytes());
                self.pending = Some((2, value));
            }
            _ => self.fail("a map key"),
        }
    }

    fn map_end(&mut self) {
        match self.stack.pop() {
            Some(Frame::Map { .. }) => {
                self.pending = None;
                self.done();
            }
            _ => self.fail("the end of a map"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One field `1` of `wire`, written by `write`.
    fn one(
        wire: Wire,
        write: impl FnOnce(&mut ProtoOut<'_>),
    ) -> Result<Vec<u8>, &'static str> {
        let root = MessageWire {
            fields: Box::new([(1, wire)]),
        };
        let mut o = ProtoOut::with_prefix(&[], &root);
        o.record_begin(1);
        o.field("f");
        write(&mut o);
        o.record_end();
        o.finish()
    }

    /// A `google.protobuf.Timestamp` holds the years 0001 to 9999: a value
    /// outside (a PostgreSQL timestamp) is refused, never written invalid.
    #[test]
    fn timestamps_outside_the_protobuf_range_are_refused() {
        let ts = || Wire::Scalar(Scalar::Timestamp);
        let first = -62_135_596_800_i64;
        let last = 253_402_300_799_i64;
        assert!(one(ts(), |o| o.timestamp_micros(first * 1_000_000)).is_ok());
        assert!(
            one(ts(), |o| o.timestamp_micros(last * 1_000_000 + 999_999))
                .is_ok()
        );
        assert!(one(ts(), |o| o.timestamp_millis(last * 1_000 + 999)).is_ok());
        for bad in [
            (first - 1) * 1_000_000,
            (last + 1) * 1_000_000,
            i64::MIN,
            i64::MAX,
        ] {
            assert!(one(ts(), |o| o.timestamp_micros(bad)).is_err(), "{bad}");
        }
        assert!(one(ts(), |o| o.timestamp_millis((last + 1) * 1_000)).is_err());
        // A PostgreSQL `timestamptz` field (string): every year, exact.
        let text = |v: i64| {
            let b =
                one(Wire::Scalar(Scalar::String), |o| o.timestamp_micros(v))
                    .unwrap();
            String::from_utf8(b[2..].to_vec()).unwrap()
        };
        assert_eq!(text(1_767_323_045_123_456), "2026-01-02T03:04:05.123456Z");
        assert_eq!(
            text(-210_866_803_200_000_000),
            "-04713-11-24T00:00:00.000000Z"
        );
        assert_eq!(text(i64::MAX), "+294247-01-10T04:00:54.775807Z");
    }

    /// An enum symbol is written as its value number (not its index).
    #[test]
    fn an_enum_symbol_is_written_as_its_number() {
        let bytes = one(Wire::Enum(vec![2, 0].into()), |o| {
            o.enum_symbol(0, "pending")
        })
        .unwrap();
        assert_eq!(bytes, [0x08, 0x02]);
        let bytes =
            one(Wire::Enum(vec![2, 0].into()), |o| o.enum_symbol(1, "paid"))
                .unwrap();
        assert_eq!(bytes, [0x08, 0x00]);
        assert!(
            one(Wire::Enum(vec![0].into()), |o| o.enum_symbol(1, "x")).is_err()
        );
    }

    /// Dates and naive date-times over PostgreSQL's whole range, as native
    /// JSON writes them (a year outside 0..=9999 with a sign and at least
    /// five digits).
    #[test]
    fn dates_and_local_times_cover_the_whole_range() {
        assert_eq!(date_text(0).as_deref(), Some("1970-01-01"));
        assert_eq!(date_text(2_145_042_905).as_deref(), Some("+5874897-12-31"));
        assert_eq!(date_text(-2_440_588).as_deref(), Some("-04713-11-24"));
        assert_eq!(
            local_text(i64::MAX).as_deref(),
            Some("+294247-01-10T04:00:54.775807")
        );
        assert_eq!(
            local_text(-210_866_803_200_000_000).as_deref(),
            Some("-04713-11-24T00:00:00.000000")
        );
        assert_eq!(
            local_text(1).as_deref(),
            Some("1970-01-01T00:00:00.000001")
        );
    }
}
