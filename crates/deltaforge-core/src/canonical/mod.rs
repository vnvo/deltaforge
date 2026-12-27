//! Canonical values: the single representation of row images.
//!
//! A row image is a [`CanonicalRow`] of [`CanonicalValue`]s. Sources decode
//! into it (MySQL and PostgreSQL, snapshot and CDC, through one decoder per
//! engine); every consumer renders from it according to the event's
//! [`TypeMapping`] (see [`render`]); the replay journal, the DLQ and durable
//! S3 objects keep its lossless tagged form (see [`durable`]).
//!
//! Every value is built through a validating constructor, so an invariant
//! that a constructor checks holds for every value in the system. No two
//! variants mean the same thing: see `docs/design/canonical-event-model.md`.

pub mod durable;
#[cfg(any(test, feature = "test-fixtures"))]
pub mod fixture;
pub mod parse;
pub mod render;
pub mod schema;
pub mod view;

use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Mapping version
// ---------------------------------------------------------------------------

/// The type-mapping version an event is stamped with at its source. Every
/// encoder renders the event's own version.
#[derive(
    Clone,
    Copy,
    Debug,
    Default,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
)]
pub enum TypeMapping {
    /// Legacy rendering, kept only where the old output was lossless.
    #[serde(rename = "v1")]
    V1,
    /// The canonical rendering (default).
    #[default]
    #[serde(rename = "v2")]
    V2,
}

impl TypeMapping {
    pub fn as_str(self) -> &'static str {
        match self {
            TypeMapping::V1 => "v1",
            TypeMapping::V2 => "v2",
        }
    }

    /// Every version this build can render.
    pub const ALL: [TypeMapping; 2] = [TypeMapping::V1, TypeMapping::V2];

    pub fn parse(s: &str) -> Option<TypeMapping> {
        TypeMapping::ALL.into_iter().find(|v| v.as_str() == s)
    }
}

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

/// A value that violates a canonical invariant. Raised by constructors,
/// never by rendering a valid value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid canonical value: {0}")]
pub struct CanonicalError(pub String);

fn invalid<T>(msg: impl Into<String>) -> Result<T, CanonicalError> {
    Err(CanonicalError(msg.into()))
}

// ---------------------------------------------------------------------------
// Source types
// ---------------------------------------------------------------------------

/// The database engine a source type belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Engine {
    Mysql,
    Postgres,
}

/// A source type's identity: enough to interpret its values (PostgreSQL:
/// the type OID and modifier with its name; MySQL: the column type).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceType {
    pub engine: Engine,
    /// The type name as the source reports it (`int4range`, `inet`,
    /// `geometry`, a user-defined type's name).
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oid: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typmod: Option<i32>,
}

// ---------------------------------------------------------------------------
// Values
// ---------------------------------------------------------------------------

/// One value of a row image.
#[derive(Clone, Debug, PartialEq)]
pub enum CanonicalValue {
    /// SQL NULL.
    Null,
    /// A value the source did not send: a PostgreSQL unchanged TOAST value
    /// (an update's after image), or a column a MySQL partial row image
    /// omits (`binlog_row_image` MINIMAL or NOBLOB: an update's or a
    /// delete's image).
    Unchanged,
    /// A schema-typed database value.
    Db(DbValue),
    /// A value of a source type without a canonical mapping, as the source's
    /// deterministic text.
    Opaque(OpaqueText),
    /// An untyped JSON document produced without a column type.
    Document(Document),
    /// Arbitrary bytes without a column type.
    Bytes(Vec<u8>),
}

impl CanonicalValue {
    pub fn is_null(&self) -> bool {
        matches!(self, CanonicalValue::Null)
    }

    /// Heap bytes this value owns (its inline part is counted by the row
    /// that holds it). Strings and lists count their capacity.
    pub fn heap_size(&self) -> usize {
        use std::mem::size_of;
        match self {
            CanonicalValue::Null | CanonicalValue::Unchanged => 0,
            CanonicalValue::Opaque(o) => {
                o.text.capacity() + o.source_type.name.capacity()
            }
            CanonicalValue::Document(d) => {
                crate::memory_size::json_heap_size(&d.0)
            }
            CanonicalValue::Bytes(b) => b.capacity(),
            CanonicalValue::Db(db) => match db {
                DbValue::Text(s) => s.capacity(),
                DbValue::Binary(b) => b.capacity(),
                DbValue::Json(j) => j.0.capacity(),
                DbValue::Decimal(Decimal::Finite(s)) => s.capacity(),
                DbValue::Bits(b) => b.bytes.capacity(),
                DbValue::Enum(e) => e.label.capacity(),
                DbValue::Set(s) => {
                    s.members.capacity() * size_of::<String>()
                        + s.members.iter().map(String::capacity).sum::<usize>()
                }
                DbValue::Array(a) => {
                    a.element_type.name.capacity()
                        + a.items.capacity() * size_of::<CanonicalValue>()
                        + a.items.iter().map(Self::heap_size).sum::<usize>()
                }
                _ => 0,
            },
        }
    }
}

/// A source-typed value without a canonical mapping.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpaqueText {
    pub source_type: SourceType,
    pub text: String,
}

/// An untyped JSON document. Holds valid JSON only (a `serde_json::Value`
/// cannot hold a non-finite number); its canonical bytes sort object keys at
/// every level.
#[derive(Clone, Debug, PartialEq)]
pub struct Document(serde_json::Value);

/// `v` with object keys sorted at every level.
fn sorted(v: serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut entries: Vec<_> = map.into_iter().collect();
            entries.sort_by(|a, b| a.0.cmp(&b.0));
            serde_json::Value::Object(
                entries.into_iter().map(|(k, v)| (k, sorted(v))).collect(),
            )
        }
        serde_json::Value::Array(items) => {
            serde_json::Value::Array(items.into_iter().map(sorted).collect())
        }
        other => other,
    }
}

impl Document {
    /// A document with its object keys sorted at every level: one
    /// representation whatever the insertion order, so a document renders
    /// identically live and after the durable round trip (replay, DLQ),
    /// even where `serde_json` preserves insertion order (a feature other
    /// crates of a binary may enable).
    pub fn new(value: serde_json::Value) -> Self {
        Document(sorted(value))
    }

    pub fn value(&self) -> &serde_json::Value {
        &self.0
    }

    pub fn into_value(self) -> serde_json::Value {
        self.0
    }

    /// Canonical JSON bytes: object keys sorted at every level, compact,
    /// numbers as `serde_json` writes them.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        crate::canonical_json::canonical_json_bytes(&self.0)
    }

    /// The canonical JSON text.
    pub fn canonical_text(&self) -> String {
        String::from_utf8(self.canonical_bytes())
            .expect("canonical JSON is UTF-8")
    }
}

/// The declared width of an integer column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum IntWidth {
    W8,
    W16,
    W24,
    W32,
    W64,
}

impl IntWidth {
    pub fn bits(self) -> u32 {
        match self {
            IntWidth::W8 => 8,
            IntWidth::W16 => 16,
            IntWidth::W24 => 24,
            IntWidth::W32 => 32,
            IntWidth::W64 => 64,
        }
    }

    pub fn from_bits(bits: u32) -> Option<IntWidth> {
        [
            IntWidth::W8,
            IntWidth::W16,
            IntWidth::W24,
            IntWidth::W32,
            IntWidth::W64,
        ]
        .into_iter()
        .find(|w| w.bits() == bits)
    }

    fn signed_range(self) -> (i64, i64) {
        match self {
            IntWidth::W64 => (i64::MIN, i64::MAX),
            w => {
                let half = 1i64 << (w.bits() - 1);
                (-half, half - 1)
            }
        }
    }

    fn unsigned_max(self) -> u64 {
        match self {
            IntWidth::W64 => u64::MAX,
            w => (1u64 << w.bits()) - 1,
        }
    }
}

/// Fractional-second precision of a temporal column.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Precision {
    /// The declared precision, 0..=6 digits.
    Fixed(u8),
    /// No declared precision (PostgreSQL without a typmod): rendered with
    /// trailing fractional zeros removed.
    Variable,
}

impl Precision {
    pub fn fixed(digits: u8) -> Result<Precision, CanonicalError> {
        if digits <= 6 {
            Ok(Precision::Fixed(digits))
        } else {
            invalid(format!("fractional precision {digits} above 6"))
        }
    }

    /// Whether `micros` (a fractional part, or any microsecond count) is
    /// representable at this precision.
    fn admits(self, micros: i64) -> bool {
        match self {
            Precision::Variable => true,
            Precision::Fixed(d) => micros % 10i64.pow(6 - d as u32) == 0,
        }
    }
}

/// A schema-typed database value.
#[derive(Clone, Debug, PartialEq)]
pub enum DbValue {
    Int { value: i64, width: IntWidth },
    UInt { value: u64, width: IntWidth },
    Decimal(Decimal),
    Float32(f32),
    Float64(f64),
    Bool(bool),
    Text(String),
    Binary(Vec<u8>),
    Bits(Bits),
    Enum(EnumValue),
    Set(SetValue),
    Json(JsonText),
    Date(DateValue),
    Time(TimeValue),
    DateTime(DateTimeValue),
    Timestamp(TimestampValue),
    Year(u16),
    Uuid([u8; 16]),
    Array(ArrayValue),
}

impl DbValue {
    pub fn int(value: i64, width: IntWidth) -> Result<DbValue, CanonicalError> {
        let (lo, hi) = width.signed_range();
        if value < lo || value > hi {
            return invalid(format!(
                "{value} outside a {}-bit signed integer",
                width.bits()
            ));
        }
        Ok(DbValue::Int { value, width })
    }

    pub fn uint(
        value: u64,
        width: IntWidth,
    ) -> Result<DbValue, CanonicalError> {
        if value > width.unsigned_max() {
            return invalid(format!(
                "{value} outside a {}-bit unsigned integer",
                width.bits()
            ));
        }
        Ok(DbValue::UInt { value, width })
    }

    pub fn year(value: u16) -> Result<DbValue, CanonicalError> {
        if value == 0 || (1901..=2155).contains(&value) {
            Ok(DbValue::Year(value))
        } else {
            invalid(format!("year {value} outside 0 and 1901..2155"))
        }
    }
}

/// An exact decimal.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Decimal {
    /// Canonical text: optional `-`, an integer part without leading zeros
    /// (`0` when zero), optionally `.` and fraction digits. Never `-0`.
    Finite(String),
    NaN,
    PosInfinity,
    NegInfinity,
}

impl Decimal {
    /// Parse exact decimal text (`-12.50`, `0.001`, `.5`, `+3`), keeping the
    /// fraction digits as given (the scale is part of the value). Exponents
    /// are refused: no source renders them for an exact decimal.
    pub fn parse(text: &str) -> Result<Decimal, CanonicalError> {
        let (neg, body) = match text.as_bytes().first() {
            Some(b'-') => (true, &text[1..]),
            Some(b'+') => (false, &text[1..]),
            _ => (false, text),
        };
        let (int, frac) = match body.split_once('.') {
            Some((i, f)) => (i, Some(f)),
            None => (body, None),
        };
        let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
        if !digits(int)
            || frac.is_some_and(|f| f.is_empty() || !digits(f))
            || (int.is_empty() && frac.is_none())
        {
            return invalid("not an exact decimal");
        }
        let int = int.trim_start_matches('0');
        let int = if int.is_empty() { "0" } else { int };
        let zero =
            int == "0" && frac.is_none_or(|f| f.bytes().all(|b| b == b'0'));
        let mut out = String::with_capacity(text.len());
        if neg && !zero {
            out.push('-');
        }
        out.push_str(int);
        if let Some(f) = frac {
            out.push('.');
            out.push_str(f);
        }
        Ok(Decimal::Finite(out))
    }
}

/// MySQL BIT(len): ceil(len/8) big-endian bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bits {
    len: u8,
    bytes: Vec<u8>,
}

impl Bits {
    pub fn new(len: u8, bytes: Vec<u8>) -> Result<Bits, CanonicalError> {
        if !(1..=64).contains(&len) {
            return invalid(format!("BIT length {len} outside 1..=64"));
        }
        let want = (len as usize).div_ceil(8);
        if bytes.len() != want {
            return invalid(format!(
                "BIT({len}) needs {want} bytes, got {}",
                bytes.len()
            ));
        }
        let spare = (want * 8) as u32 - len as u32;
        if spare > 0 && bytes[0] >> (8 - spare) != 0 {
            return invalid(format!("a bit above BIT({len}) is set"));
        }
        Ok(Bits { len, bytes })
    }

    /// From the bit pattern as an integer.
    pub fn from_u64(len: u8, value: u64) -> Result<Bits, CanonicalError> {
        let want = (len as usize).div_ceil(8);
        let all = value.to_be_bytes();
        if want > 8 || all[..8 - want].iter().any(|b| *b != 0) {
            return invalid(format!("value does not fit BIT({len})"));
        }
        Bits::new(len, all[8 - want..].to_vec())
    }

    pub fn len(&self) -> u8 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        false
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn to_u64(&self) -> u64 {
        self.bytes
            .iter()
            .fold(0u64, |acc, b| (acc << 8) | *b as u64)
    }
}

/// An ENUM value: its label and, for MySQL, the stored 1-based index.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnumValue {
    pub label: String,
    pub index: u16,
}

impl EnumValue {
    /// A MySQL ENUM value; index 0 (the error sentinel) is refused.
    pub fn mysql(
        index: u16,
        label: String,
    ) -> Result<EnumValue, CanonicalError> {
        if index == 0 {
            return invalid("ENUM index 0 (MySQL's error sentinel)");
        }
        Ok(EnumValue { label, index })
    }
}

/// A MySQL SET value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetValue {
    bitmask: u64,
    members: Vec<String>,
}

impl SetValue {
    /// From the stored bitmask and the column's definition (labels in
    /// definition order); a bit outside the definition is refused.
    pub fn from_bitmask(
        bitmask: u64,
        definition: &[String],
    ) -> Result<SetValue, CanonicalError> {
        if definition.len() < 64 && bitmask >> definition.len() != 0 {
            return invalid("a SET bit outside the definition");
        }
        let members = definition
            .iter()
            .enumerate()
            .filter(|(i, _)| bitmask & (1u64 << i) != 0)
            .map(|(_, l)| l.clone())
            .collect();
        Ok(SetValue { bitmask, members })
    }

    /// From a bitmask and its member labels (the durable form): one label
    /// per set bit.
    pub fn from_parts(
        bitmask: u64,
        members: Vec<String>,
    ) -> Result<SetValue, CanonicalError> {
        if bitmask.count_ones() as usize != members.len() {
            return invalid("SET members do not match the bitmask");
        }
        Ok(SetValue { bitmask, members })
    }

    pub fn bitmask(&self) -> u64 {
        self.bitmask
    }

    pub fn members(&self) -> &[String] {
        &self.members
    }
}

/// A SQL JSON column's value: the source's canonical JSON text.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonText(String);

impl JsonText {
    pub fn new(text: String) -> Result<JsonText, CanonicalError> {
        if serde_json::from_str::<serde::de::IgnoredAny>(&text).is_err() {
            return invalid("not valid JSON text");
        }
        Ok(JsonText(text))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A civil date. MySQL zero dates and dates with zero parts (`0000-00-00`,
/// `2024-00-15`) are representable; any other invalid date is refused. The
/// year uses astronomical numbering (1 BC is 0).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct CivilDate {
    year: i32,
    month: u8,
    day: u8,
}

impl CivilDate {
    /// A real calendar date.
    pub fn new(
        year: i32,
        month: u8,
        day: u8,
    ) -> Result<CivilDate, CanonicalError> {
        if !(1..=12).contains(&month)
            || day < 1
            || day > days_in_month(year, month)
        {
            return invalid(format!(
                "{year}-{month:02}-{day:02} is not a calendar date"
            ));
        }
        Ok(CivilDate { year, month, day })
    }

    /// A MySQL date: a real date, or one with a zero month and/or day.
    pub fn mysql(
        year: i32,
        month: u8,
        day: u8,
    ) -> Result<CivilDate, CanonicalError> {
        if month == 0 || day == 0 {
            if !(0..=9999).contains(&year) || month > 12 || day > 31 {
                return invalid("invalid MySQL zero-part date");
            }
            return Ok(CivilDate { year, month, day });
        }
        CivilDate::new(year, month, day)
    }

    pub fn year(&self) -> i32 {
        self.year
    }

    pub fn month(&self) -> u8 {
        self.month
    }

    pub fn day(&self) -> u8 {
        self.day
    }

    /// A MySQL zero or partial-zero date.
    pub fn has_zero_part(&self) -> bool {
        self.month == 0 || self.day == 0
    }

    /// Days since 1970-01-01; `None` for a zero-part date.
    pub fn days_since_epoch(&self) -> Option<i64> {
        (!self.has_zero_part()).then(|| {
            days_from_civil(
                self.year as i64,
                self.month as i64,
                self.day as i64,
            )
        })
    }

    pub fn from_days_since_epoch(
        days: i64,
    ) -> Result<CivilDate, CanonicalError> {
        let (y, m, d) = civil_from_days(days);
        let year = i32::try_from(y)
            .map_err(|_| CanonicalError("year out of range".into()))?;
        CivilDate::new(year, m as u8, d as u8)
    }
}

fn is_leap(y: i32) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i32, m: u8) -> u8 {
    match m {
        2 if is_leap(y) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (H. Hinnant).
pub(crate) fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// The proleptic Gregorian date of a day count since 1970-01-01.
pub(crate) fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub const MICROS_PER_DAY: i64 = 86_400_000_000;

/// A DATE value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateValue {
    Civil(CivilDate),
    PosInfinity,
    NegInfinity,
}

/// A TIME value: MySQL's signed duration (-838:59:59 to 838:59:59) or
/// PostgreSQL's time of day (00:00:00 to 24:00:00).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeValue {
    micros: i64,
    precision: Precision,
}

impl TimeValue {
    const MYSQL_MAX: i64 = (838 * 3600 + 59 * 60 + 59) * 1_000_000;

    pub fn mysql(
        micros: i64,
        precision: Precision,
    ) -> Result<TimeValue, CanonicalError> {
        if micros.abs() > Self::MYSQL_MAX + 999_999 || !precision.admits(micros)
        {
            return invalid("not a MySQL TIME at its precision");
        }
        Ok(TimeValue { micros, precision })
    }

    pub fn time_of_day(
        micros: i64,
        precision: Precision,
    ) -> Result<TimeValue, CanonicalError> {
        if !(0..=MICROS_PER_DAY).contains(&micros) || !precision.admits(micros)
        {
            return invalid("not a time of day at its precision");
        }
        Ok(TimeValue { micros, precision })
    }

    pub fn micros(&self) -> i64 {
        self.micros
    }

    pub fn precision(&self) -> Precision {
        self.precision
    }
}

/// A civil date-time without a zone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateTimeValue {
    Civil {
        date: CivilDate,
        micros_of_day: i64,
        precision: Precision,
    },
    PosInfinity,
    NegInfinity,
}

impl DateTimeValue {
    pub fn civil(
        date: CivilDate,
        micros_of_day: i64,
        precision: Precision,
    ) -> Result<DateTimeValue, CanonicalError> {
        if !(0..MICROS_PER_DAY).contains(&micros_of_day)
            || !precision.admits(micros_of_day)
        {
            return invalid("not a time of day at its precision");
        }
        Ok(DateTimeValue::Civil {
            date,
            micros_of_day,
            precision,
        })
    }
}

/// A UTC instant, MySQL's zero TIMESTAMP, or an infinity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampValue {
    Instant {
        micros: i64,
        precision: Precision,
    },
    /// MySQL's `0000-00-00 00:00:00` TIMESTAMP.
    Zero {
        precision: Precision,
    },
    PosInfinity,
    NegInfinity,
}

impl TimestampValue {
    pub fn instant(
        micros: i64,
        precision: Precision,
    ) -> Result<TimestampValue, CanonicalError> {
        if !precision.admits(micros.rem_euclid(1_000_000)) {
            return invalid("instant not representable at its precision");
        }
        Ok(TimestampValue::Instant { micros, precision })
    }
}

/// A PostgreSQL array: one nesting level per dimension (lower bound 1),
/// items typed by the declared element type.
#[derive(Clone, Debug, PartialEq)]
pub struct ArrayValue {
    element_type: SourceType,
    items: Vec<CanonicalValue>,
}

impl ArrayValue {
    /// Items are `Null`, `Db` values (an inner dimension is a `Db(Array)`)
    /// or `Opaque` values of the element type.
    pub fn new(
        element_type: SourceType,
        items: Vec<CanonicalValue>,
    ) -> Result<ArrayValue, CanonicalError> {
        for item in &items {
            match item {
                CanonicalValue::Null
                | CanonicalValue::Db(_)
                | CanonicalValue::Opaque(_) => {}
                other => return invalid(format!("array item {other:?}")),
            }
        }
        Ok(ArrayValue {
            element_type,
            items,
        })
    }

    pub fn element_type(&self) -> &SourceType {
        &self.element_type
    }

    pub fn items(&self) -> &[CanonicalValue] {
        &self.items
    }
}

// ---------------------------------------------------------------------------
// Rows
// ---------------------------------------------------------------------------

/// The first name `names` repeats. A narrow list is checked by comparison
/// (no allocation), a wide one with a set sized up front.
fn duplicate_name<'a>(
    names: impl ExactSizeIterator<Item = &'a str> + Clone,
) -> Option<&'a str> {
    if names.len() <= 32 {
        names.clone().enumerate().find_map(|(i, name)| {
            names.clone().take(i).any(|n| n == name).then_some(name)
        })
    } else {
        let mut seen = std::collections::HashSet::with_capacity(names.len());
        names.into_iter().find(|n| !seen.insert(*n))
    }
}

/// Evidence that a list of column names was checked distinct, once, so the
/// rows built from it ([`CanonicalRow::from_distinct`]) need no check each.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DistinctNames(());

impl DistinctNames {
    /// `Some` when no name in `names` repeats.
    pub fn check<'a>(
        names: impl ExactSizeIterator<Item = &'a str> + Clone,
    ) -> Option<DistinctNames> {
        duplicate_name(names).is_none().then_some(DistinctNames(()))
    }
}

/// A row image: its declared columns (values in source order, names
/// unique) and its processor-added document extensions.
///
/// Extensions are not database columns: they hold JSON documents a
/// processor added to an event whose columns its source schema declares.
/// Typed sinks carry them in a stable extension slot of their own, never as
/// a column. An extension name never equals a column name, and no extension
/// name is a dotted path prefix of another.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct CanonicalRow {
    columns: Vec<(String, CanonicalValue)>,
    extensions: std::collections::BTreeMap<String, Document>,
}

impl CanonicalRow {
    pub fn new(
        columns: Vec<(String, CanonicalValue)>,
    ) -> Result<CanonicalRow, CanonicalError> {
        if let Some(name) =
            duplicate_name(columns.iter().map(|(n, _)| n.as_str()))
        {
            return invalid(format!("duplicate column {name}"));
        }
        Ok(CanonicalRow {
            columns,
            extensions: Default::default(),
        })
    }

    /// [`Self::new`] without the per-row duplicate check, for a row whose
    /// columns are taken, each at most once, from a name list `_names` was
    /// checked on (a table schema's, checked once when its decoder is built).
    pub fn from_distinct(
        columns: Vec<(String, CanonicalValue)>,
        _names: DistinctNames,
    ) -> CanonicalRow {
        debug_assert!(
            duplicate_name(columns.iter().map(|(n, _)| n.as_str())).is_none(),
            "a row built from distinct names repeats a column"
        );
        CanonicalRow {
            columns,
            extensions: Default::default(),
        }
    }

    /// A row with document extensions (checked like
    /// [`Self::set_extension`]).
    pub fn with_extensions(
        columns: Vec<(String, CanonicalValue)>,
        extensions: impl IntoIterator<Item = (String, Document)>,
    ) -> Result<CanonicalRow, CanonicalError> {
        let mut row = CanonicalRow::new(columns)?;
        for (name, doc) in extensions {
            row.set_extension(name, doc)?;
        }
        Ok(row)
    }

    pub fn get(&self, name: &str) -> Option<&CanonicalValue> {
        self.columns.iter().find(|(n, _)| n == name).map(|(_, v)| v)
    }

    /// [`Self::get`], looking at position `hint` first: a row usually holds
    /// its columns in its schema's order, so a caller walking the schema
    /// finds each column in constant time instead of scanning the row.
    pub fn get_hinted(
        &self,
        hint: usize,
        name: &str,
    ) -> Option<&CanonicalValue> {
        match self.columns.get(hint) {
            Some((n, v)) if n == name => Some(v),
            _ => self.get(name),
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &CanonicalValue)> {
        self.columns.iter().map(|(n, v)| (n.as_str(), v))
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.columns.iter().map(|(n, _)| n.as_str())
    }

    /// The number of declared columns.
    pub fn len(&self) -> usize {
        self.columns.len()
    }

    /// No declared columns and no extensions.
    pub fn is_empty(&self) -> bool {
        self.columns.is_empty() && self.extensions.is_empty()
    }

    /// Set column `name` (replacing its value in place, or appending it).
    pub fn set(&mut self, name: impl Into<String>, value: CanonicalValue) {
        let name = name.into();
        match self.columns.iter_mut().find(|(n, _)| *n == name) {
            Some((_, v)) => *v = value,
            None => self.columns.push((name, value)),
        }
    }

    /// Remove column `name`, returning its value.
    pub fn remove(&mut self, name: &str) -> Option<CanonicalValue> {
        let i = self.columns.iter().position(|(n, _)| n == name)?;
        Some(self.columns.remove(i).1)
    }

    pub fn into_columns(self) -> Vec<(String, CanonicalValue)> {
        self.columns
    }

    /// The columns and the extensions.
    pub fn into_parts(
        self,
    ) -> (
        Vec<(String, CanonicalValue)>,
        std::collections::BTreeMap<String, Document>,
    ) {
        (self.columns, self.extensions)
    }

    /// The document extensions, in name order.
    pub fn extensions(&self) -> &std::collections::BTreeMap<String, Document> {
        &self.extensions
    }

    /// Set extension `name` (replacing an extension of that name). A name
    /// that is a column's, or whose dotted path conflicts with another
    /// extension's (`a` and `a.b`), is refused.
    pub fn set_extension(
        &mut self,
        name: impl Into<String>,
        doc: Document,
    ) -> Result<(), CanonicalError> {
        let name = name.into();
        if self.get(&name).is_some() {
            return invalid(format!(
                "extension `{name}` has a declared column's name"
            ));
        }
        let conflicts = |a: &str, b: &str| {
            a.len() > b.len()
                && a.starts_with(b)
                && a.as_bytes()[b.len()] == b'.'
        };
        if let Some(other) = self
            .extensions
            .keys()
            .find(|k| conflicts(k, &name) || conflicts(&name, k))
        {
            return invalid(format!(
                "extension `{name}` conflicts with extension `{other}`"
            ));
        }
        self.extensions.insert(name, doc);
        Ok(())
    }

    /// Remove extension `name`, returning it.
    pub fn remove_extension(&mut self, name: &str) -> Option<Document> {
        self.extensions.remove(name)
    }

    /// Heap bytes this row owns: its column list (by capacity), the
    /// names and the values, and its extensions.
    pub fn heap_size(&self) -> usize {
        use std::mem::size_of;
        self.columns.capacity() * size_of::<(String, CanonicalValue)>()
            + self
                .columns
                .iter()
                .map(|(n, v)| n.capacity() + v.heap_size())
                .sum::<usize>()
            + self
                .extensions
                .iter()
                .map(|(n, d)| {
                    size_of::<(String, Document)>()
                        + n.capacity()
                        + crate::memory_size::json_heap_size(&d.0)
                })
                .sum::<usize>()
    }

    /// Whether the row holds an [`CanonicalValue::Unchanged`] value.
    pub fn has_unchanged(&self) -> bool {
        self.columns
            .iter()
            .any(|(_, v)| matches!(v, CanonicalValue::Unchanged))
    }
}

#[cfg(test)]
mod tests;
