//! Canonical TableMap signature and its comparison with a recorded schema
//! (design spec 7.14 #4, Round 32 rulings).
//!
//! Every field the TableMap carries that can affect decoding or the logical
//! schema assignment is compared against the schema's own definition:
//! column count and order, the exact wire type code, the type metadata
//! (decimal precision/scale, temporal fractional precision, bit width,
//! string/ENUM/SET packing and byte length, BLOB pack length), nullability;
//! and under `binlog_row_metadata=FULL` names, signedness, ENUM/SET values,
//! collations, visibility, geometry subtype and primary-key metadata.
//!
//! The outcome is three-valued. A field the schema cannot answer reliably
//! (a byte length or collation of a version captured before those were
//! recorded) makes the schema UNVERIFIABLE for this TableMap: neither
//! a match nor a non-match, so it can never be selected or contribute to a
//! unique match.

use mysql_binlog_connector_rust::column::column_type::ColumnType;
use mysql_binlog_connector_rust::event::table_map_event::TableMapEvent;
use sha2::{Digest, Sha256};

use super::mysql_table_schema::{MySqlColumn, MySqlTableSchema};

/// Format of the canonical signature (bound into FULL evidence).
pub(crate) const SIGNATURE_FORMAT: &str = "mysql-tablemap-signature-v1";

/// How a schema relates to a TableMap.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Verdict {
    /// Every carried field matches.
    Match,
    /// A carried field contradicts the schema.
    Mismatch(String),
    /// A carried field cannot be compared with this schema.
    Unverifiable(String),
}

/// Whether the TableMap carries FULL metadata (a name for every column).
pub(crate) fn is_full(tm: &TableMapEvent) -> bool {
    tm.table_metadata.as_ref().is_some_and(|m| {
        m.columns.len() == tm.column_types.len()
            && m.columns.iter().all(|c| c.column_name.is_some())
    })
}

/// Every field of a TableMap the comparison uses (not the table id or
/// names, which do not affect decoding), as stored in FULL evidence.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Signature {
    pub column_types: Vec<u8>,
    pub column_metas: Vec<u16>,
    pub null_bits: Vec<bool>,
    pub table_metadata: Option<
        mysql_binlog_connector_rust::event::table_map::table_metadata::TableMetadata,
    >,
}

impl Signature {
    pub(crate) fn of(tm: &TableMapEvent) -> Self {
        Self {
            column_types: tm.column_types.clone(),
            column_metas: tm.column_metas.clone(),
            null_bits: tm.null_bits.clone(),
            table_metadata: tm.table_metadata.clone(),
        }
    }

    /// A TableMap with this signature (for comparison).
    pub(crate) fn table_map(&self) -> TableMapEvent {
        TableMapEvent {
            table_id: 0,
            database_name: String::new(),
            table_name: String::new(),
            column_types: self.column_types.clone(),
            column_metas: self.column_metas.clone(),
            null_bits: self.null_bits.clone(),
            table_metadata: self.table_metadata.clone(),
        }
    }

    /// Deterministic digest (with the signature format).
    pub(crate) fn digest(&self) -> String {
        let bytes = serde_json::to_vec(&(SIGNATURE_FORMAT, self))
            .expect("signature serializes");
        hex::encode(Sha256::digest(bytes))
    }
}

/// The share of the selection cache's bound the memo may hold (its
/// entries are outside that bound, and serve the same tables).
const MEMO_SHARE: u64 = 8;
/// One entry's bookkeeping beyond its encoded signature (the map slot, the
/// list node, the boxed bytes' header and the digest).
const MEMO_ENTRY: u64 = 128;

/// Signatures in a compact exact encoding ([`encode`]) and their digests,
/// keyed by the encoding itself: a TableMap whose encoding is held reuses
/// the digest instead of serializing and hashing it again (a digest is a
/// function of the signature alone, and equal encodings are equal
/// signatures). It is not keyed by table: MySQL assigns a table a new id
/// each time it reopens it, which at a large active set is most TableMaps,
/// and copies of one definition share one entry. Bounded by bytes (an
/// eighth of the selection cache's bound), least recently used first out; a
/// signature that would take more than a sixteenth of it is not kept.
/// Nothing is allocated before the first digest.
pub(crate) struct SignatureMemo {
    by_signature: lru::LruCache<Box<[u8]>, [u8; 32]>,
    bytes: u64,
    budget: u64,
    /// The encoding of the TableMap being looked up (reused).
    scratch: Vec<u8>,
}

impl SignatureMemo {
    /// The memo for a selection cache bounded by `cache_bytes`.
    pub(crate) fn for_cache(cache_bytes: u64) -> Self {
        Self::within(cache_bytes / MEMO_SHARE)
    }

    fn within(budget: u64) -> Self {
        Self {
            by_signature: lru::LruCache::unbounded(),
            bytes: 0,
            budget,
            scratch: Vec::new(),
        }
    }

    /// What an entry of an `len`-byte encoding counts against the budget.
    fn cost(len: usize) -> u64 {
        super::mysql_cache_cost::allocated(len as u64) + MEMO_ENTRY
    }

    /// `Signature::of(tm).digest()`.
    pub(crate) fn digest(&mut self, tm: &TableMapEvent) -> String {
        encode(tm, &mut self.scratch);
        if let Some(digest) = self.by_signature.get(self.scratch.as_slice()) {
            return hex::encode(digest);
        }
        let hexed = Signature::of(tm).digest();
        let mut digest = [0u8; 32];
        hex::decode_to_slice(&hexed, &mut digest)
            .expect("a SHA-256 hex digest");
        let cost = Self::cost(self.scratch.len());
        if cost <= self.budget / 16 {
            self.by_signature
                .put(self.scratch.as_slice().into(), digest);
            self.bytes += cost;
            while self.bytes > self.budget {
                let (out, _) = self
                    .by_signature
                    .pop_lru()
                    .expect("over budget is not empty");
                self.bytes -= Self::cost(out.len());
            }
        }
        hexed
    }

    /// The bytes held now (as counted against the budget).
    #[cfg(test)]
    fn held(&self) -> u64 {
        self.bytes
    }
}

/// `tm`'s signature fields ([`Signature`]: not the table id or names) in a
/// compact encoding into `out`, which it replaces. Two TableMaps have the
/// same encoding exactly when their signatures are equal: every field is
/// written, each value self-delimiting (LEB128 integers, length-prefixed
/// sequences and strings, a tag before each optional value), in a fixed
/// order. Every struct is destructured in full, so a field added to the
/// connector's types is a compile error here, never a field left out.
fn encode(tm: &TableMapEvent, out: &mut Vec<u8>) {
    use mysql_binlog_connector_rust::event::table_map::default_charset::DefaultCharset;
    use mysql_binlog_connector_rust::event::table_map::table_metadata::{
        ColumnMetadata, TableMetadata,
    };
    fn int(out: &mut Vec<u8>, mut v: u64) {
        loop {
            let low = (v & 0x7f) as u8;
            v >>= 7;
            if v == 0 {
                out.push(low);
                return;
            }
            out.push(low | 0x80);
        }
    }
    fn bytes(out: &mut Vec<u8>, b: &[u8]) {
        int(out, b.len() as u64);
        out.extend_from_slice(b);
    }
    fn opt<T>(
        out: &mut Vec<u8>,
        v: &Option<T>,
        f: impl FnOnce(&mut Vec<u8>, &T),
    ) {
        match v {
            None => out.push(0),
            Some(v) => {
                out.push(1);
                f(out, v);
            }
        }
    }
    fn strings(out: &mut Vec<u8>, v: &[String]) {
        int(out, v.len() as u64);
        for s in v {
            bytes(out, s.as_bytes());
        }
    }
    fn charset(out: &mut Vec<u8>, c: &DefaultCharset) {
        let DefaultCharset {
            default_charset_collation,
            charset_collations,
        } = c;
        int(out, u64::from(*default_charset_collation));
        int(out, charset_collations.len() as u64);
        for (column, collation) in charset_collations {
            int(out, u64::from(*column));
            int(out, u64::from(*collation));
        }
    }
    fn column(out: &mut Vec<u8>, c: &ColumnMetadata) {
        let ColumnMetadata {
            column_name,
            is_signed,
            charset_collation,
            enum_string_values,
            set_string_values,
            geometry_type,
            is_simple_primary_key,
            primary_key_prefix,
            enum_and_set_charset_collation,
            is_visible,
        } = c;
        let flag = |out: &mut Vec<u8>, b: &bool| out.push(u8::from(*b));
        let n = |out: &mut Vec<u8>, v: &u32| int(out, u64::from(*v));
        opt(out, column_name, |o, s| bytes(o, s.as_bytes()));
        opt(out, is_signed, flag);
        opt(out, charset_collation, n);
        opt(out, enum_string_values, |o, v| strings(o, v));
        opt(out, set_string_values, |o, v| strings(o, v));
        opt(out, geometry_type, n);
        opt(out, is_simple_primary_key, flag);
        opt(out, primary_key_prefix, n);
        opt(out, enum_and_set_charset_collation, n);
        opt(out, is_visible, flag);
    }
    let TableMapEvent {
        table_id: _,
        database_name: _,
        table_name: _,
        column_types,
        column_metas,
        null_bits,
        table_metadata,
    } = tm;
    out.clear();
    bytes(out, column_types);
    int(out, column_metas.len() as u64);
    for m in column_metas {
        int(out, u64::from(*m));
    }
    int(out, null_bits.len() as u64);
    for chunk in null_bits.chunks(8) {
        out.push(
            chunk
                .iter()
                .enumerate()
                .fold(0u8, |b, (i, &set)| b | (u8::from(set) << i)),
        );
    }
    opt(out, table_metadata, |out, m| {
        let TableMetadata {
            default_charset,
            enum_and_set_default_charset,
            columns,
            primary_key,
        } = m;
        opt(out, default_charset, charset);
        opt(out, enum_and_set_default_charset, charset);
        int(out, columns.len() as u64);
        for c in columns {
            column(out, c);
        }
        int(out, primary_key.len() as u64);
        for (index, prefix) in primary_key {
            int(out, *index as u64);
            int(out, u64::from(*prefix));
        }
    });
}

/// Base type, lower-cased, without length/attributes ("varchar", "int").
fn base(c: &MySqlColumn) -> String {
    c.data_type.trim().to_ascii_lowercase()
}

/// MySQL flags YEAR unsigned in the binlog although its type does not say so.
fn unsigned(c: &MySqlColumn) -> bool {
    base(c) == "year" || c.column_type.to_ascii_lowercase().contains("unsigned")
}

/// The quoted values of `enum('a','b')` / `set(...)`.
pub(crate) fn quoted_values(column_type: &str) -> Option<Vec<String>> {
    let open = column_type.find('(')?;
    let close = column_type.rfind(')')?;
    let inner: Vec<char> = column_type[open + 1..close].chars().collect();
    let mut out = Vec::new();
    let mut i = 0;
    while i < inner.len() {
        if inner[i] != '\'' {
            i += 1;
            continue;
        }
        let mut v = String::new();
        i += 1;
        loop {
            match inner.get(i) {
                None => return None,
                Some('\'') if inner.get(i + 1) == Some(&'\'') => {
                    v.push('\'');
                    i += 2;
                }
                Some('\'') => {
                    i += 1;
                    break;
                }
                Some('\\') => {
                    v.push(*inner.get(i + 1)?);
                    i += 2;
                }
                Some(&ch) => {
                    v.push(ch);
                    i += 1;
                }
            }
        }
        out.push(v);
    }
    Some(out)
}

/// The fractional-seconds precision of a temporal column: recorded, or the
/// `(n)` suffix of its type, or 0.
fn fsp(c: &MySqlColumn) -> i64 {
    if let Some(p) = c.datetime_precision {
        return p;
    }
    let t = c.column_type.to_ascii_lowercase();
    t.find('(')
        .and_then(|o| t[o + 1..].split(')').next())
        .and_then(|n| n.trim().parse().ok())
        .unwrap_or(0)
}

/// What the TableMap must carry for column `c`: exact wire type and the
/// interpretation metadata; `Err` = unverifiable from this schema.
enum Expect {
    /// Exact `(type code, meta)`.
    Exact(u8, u16),
    /// A string-family column (CHAR/BINARY, ENUM, SET) sent as
    /// MYSQL_TYPE_STRING: the real type and its decoded length.
    Str { real: u8, length: u16 },
}

fn expect(c: &MySqlColumn) -> Result<Expect, String> {
    use ColumnType as T;
    let code = |t: T| t as u8;
    let b = base(c);
    let octets = || {
        c.char_octet_length
            .map(|n| n as u16)
            .ok_or_else(|| format!("{}: byte length not recorded", c.name))
    };
    Ok(match b.as_str() {
        "tinyint" | "bool" | "boolean" => Expect::Exact(code(T::Tiny), 0),
        "smallint" => Expect::Exact(code(T::Short), 0),
        "mediumint" => Expect::Exact(code(T::Int24), 0),
        "int" | "integer" => Expect::Exact(code(T::Long), 0),
        "bigint" => Expect::Exact(code(T::LongLong), 0),
        "float" => Expect::Exact(code(T::Float), 4),
        "double" | "real" => Expect::Exact(code(T::Double), 8),
        "decimal" | "numeric" => {
            let p = c.numeric_precision.ok_or("decimal precision unknown")?;
            let s = c.numeric_scale.ok_or("decimal scale unknown")?;
            Expect::Exact(code(T::NewDecimal), ((s as u16) << 8) | (p as u16))
        }
        "bit" => {
            let w = c.numeric_precision.ok_or("bit width unknown")? as u16;
            Expect::Exact(code(T::Bit), ((w / 8) << 8) | (w % 8))
        }
        "date" => Expect::Exact(code(T::Date), 0),
        "year" => Expect::Exact(code(T::Year), 0),
        "time" => Expect::Exact(code(T::Time2), fsp(c) as u16),
        "datetime" => Expect::Exact(code(T::DateTime2), fsp(c) as u16),
        "timestamp" => Expect::Exact(code(T::TimeStamp2), fsp(c) as u16),
        "varchar" => Expect::Exact(code(T::VarChar), octets()?),
        // Binary strings: one byte per character.
        "varbinary" => Expect::Exact(
            code(T::VarChar),
            c.char_max_length.ok_or("varbinary length unknown")? as u16,
        ),
        "char" => Expect::Str {
            real: code(T::String),
            length: octets()?,
        },
        "binary" => Expect::Str {
            real: code(T::String),
            length: c.char_max_length.ok_or("binary length unknown")? as u16,
        },
        // MariaDB: fixed binary strings in the table map.
        "uuid" | "inet6" => Expect::Str {
            real: code(T::String),
            length: 16,
        },
        "inet4" => Expect::Str {
            real: code(T::String),
            length: 4,
        },
        "enum" => {
            let n = quoted_values(&c.column_type)
                .ok_or("enum values unparseable")?
                .len();
            Expect::Str {
                real: code(T::Enum),
                length: if n > 255 { 2 } else { 1 },
            }
        }
        "set" => {
            let n = quoted_values(&c.column_type)
                .ok_or("set values unparseable")?
                .len();
            let bytes = n.div_ceil(8);
            Expect::Str {
                real: code(T::Set),
                length: if bytes > 4 { 8 } else { bytes as u16 },
            }
        }
        "tinyblob" | "tinytext" => Expect::Exact(code(T::Blob), 1),
        "blob" | "text" => Expect::Exact(code(T::Blob), 2),
        "mediumblob" | "mediumtext" => Expect::Exact(code(T::Blob), 3),
        "longblob" | "longtext" => Expect::Exact(code(T::Blob), 4),
        "json" => Expect::Exact(code(T::Json), 4),
        "geometry" | "point" | "linestring" | "polygon" | "multipoint"
        | "multilinestring" | "multipolygon" | "geometrycollection"
        | "geomcollection" => Expect::Exact(code(T::Geometry), 4),
        other => {
            return Err(format!("{}: type {other} not comparable", c.name));
        }
    })
}

fn geometry_code(b: &str) -> Option<u32> {
    Some(match b {
        "geometry" => 0,
        "point" => 1,
        "linestring" => 2,
        "polygon" => 3,
        "multipoint" => 4,
        "multilinestring" => 5,
        "multipolygon" => 6,
        "geometrycollection" | "geomcollection" => 7,
        _ => return None,
    })
}

fn is_character(b: &str) -> bool {
    matches!(
        b,
        "char"
            | "varchar"
            | "tinytext"
            | "text"
            | "mediumtext"
            | "longtext"
            | "enum"
            | "set"
    )
}

/// Compare `schema` with every field `tm` carries.
pub(crate) fn compare(
    schema: &MySqlTableSchema,
    tm: &TableMapEvent,
) -> Verdict {
    let mut unverifiable: Option<String> = None;
    macro_rules! mismatch {
        ($($t:tt)*) => { return Verdict::Mismatch(format!($($t)*)) };
    }
    let n = tm.column_types.len();
    if schema.columns.len() != n || tm.column_metas.len() != n {
        mismatch!(
            "{} columns in the binlog, {} in the schema",
            n,
            schema.columns.len()
        );
    }
    let md = tm.table_metadata.as_ref();
    for (i, c) in schema.columns.iter().enumerate() {
        let (code, meta) = (tm.column_types[i], tm.column_metas[i]);
        match expect(c) {
            Err(why) => {
                unverifiable.get_or_insert(why);
            }
            Ok(Expect::Exact(want, want_meta)) => {
                if code != want || meta != want_meta {
                    mismatch!(
                        "column {} ({}): binlog type {code}/{meta}, schema {want}/{want_meta}",
                        i + 1,
                        c.name
                    );
                }
            }
            Ok(Expect::Str { real, length }) => {
                if code != ColumnType::String as u8 {
                    mismatch!(
                        "column {} ({}): binlog type {code}",
                        i + 1,
                        c.name
                    );
                }
                match ColumnType::parse_string_column_meta(meta, code) {
                    Ok((r, l)) if r == real && l == length => {}
                    Ok((r, l)) => mismatch!(
                        "column {} ({}): binlog {r}/{l}, schema {real}/{length}",
                        i + 1,
                        c.name
                    ),
                    Err(_) => mismatch!("column {} meta unparseable", i + 1),
                }
            }
        }
        if let Some(&nullable) = tm.null_bits.get(i) {
            if nullable != c.nullable {
                mismatch!("column {} ({}): nullability", i + 1, c.name);
            }
        }
        let Some(cm) = md.and_then(|m| m.columns.get(i)) else {
            continue;
        };
        let b = base(c);
        if let Some(name) = &cm.column_name {
            if name != &c.name {
                mismatch!(
                    "column {}: binlog name {name}, schema {}",
                    i + 1,
                    c.name
                );
            }
        }
        if let Some(signed) = cm.is_signed {
            if signed == unsigned(c) {
                mismatch!("column {} ({}): signedness", i + 1, c.name);
            }
        }
        let values = match b.as_str() {
            "enum" => cm.enum_string_values.as_ref(),
            "set" => cm.set_string_values.as_ref(),
            _ => None,
        };
        if let Some(values) = values {
            match quoted_values(&c.column_type) {
                Some(v) if &v == values => {}
                Some(_) => {
                    mismatch!("column {} ({}): value list", i + 1, c.name)
                }
                None => {
                    unverifiable
                        .get_or_insert(format!("{}: value list", c.name));
                }
            }
        }
        let collation = if b == "enum" || b == "set" {
            cm.enum_and_set_charset_collation
        } else {
            cm.charset_collation
        };
        if let Some(id) = collation.filter(|_| is_character(&b)) {
            match c.collation_id {
                Some(own) if own == i64::from(id) => {}
                Some(_) => {
                    mismatch!("column {} ({}): collation", i + 1, c.name)
                }
                None => {
                    unverifiable.get_or_insert(format!(
                        "{}: collation not recorded",
                        c.name
                    ));
                }
            }
        }
        if let Some(visible) = cm.is_visible {
            let invisible = c
                .extra
                .as_deref()
                .is_some_and(|e| e.to_ascii_uppercase().contains("INVISIBLE"));
            if visible == invisible {
                mismatch!("column {} ({}): visibility", i + 1, c.name);
            }
        }
        if let (Some(g), Some(own)) = (cm.geometry_type, geometry_code(&b)) {
            if g != own {
                mismatch!("column {} ({}): geometry type", i + 1, c.name);
            }
        }
    }

    // Primary key (FULL): the columns in key order with their prefixes.
    if let Some(md) = md {
        let carried = !md.primary_key.is_empty()
            || md.columns.iter().any(|c| {
                c.is_simple_primary_key.is_some()
                    || c.primary_key_prefix.is_some()
            });
        if carried {
            let tm_pk: Vec<(usize, u32)> = md.primary_key.clone();
            let schema_pk: Option<Vec<(usize, u32)>> = schema
                .primary_key
                .iter()
                .map(|name| {
                    let i =
                        schema.columns.iter().position(|c| &c.name == name)?;
                    let prefix =
                        schema.columns[i].primary_key_prefix.unwrap_or(0);
                    Some((i, prefix as u32))
                })
                .collect();
            if schema_pk.as_ref() != Some(&tm_pk) {
                mismatch!(
                    "primary key {tm_pk:?} vs schema {:?}",
                    schema.primary_key
                );
            }
        }
    }

    match unverifiable {
        Some(why) => Verdict::Unverifiable(why),
        None => Verdict::Match,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_and_set_values_parse_with_escapes() {
        assert_eq!(
            quoted_values("enum('a','b''c','d\\\\e')"),
            Some(vec!["a".into(), "b'c".into(), "d\\e".into()])
        );
        assert_eq!(quoted_values("set('x')"), Some(vec!["x".into()]));
        assert_eq!(quoted_values("enum('open"), None);
    }

    fn col(name: &str, data_type: &str, column_type: &str) -> MySqlColumn {
        MySqlColumn::new(name, column_type, data_type, true, 1)
    }

    fn tm(types: &[(u8, u16)]) -> TableMapEvent {
        TableMapEvent {
            table_id: 1,
            database_name: "d".into(),
            table_name: "t".into(),
            column_types: types.iter().map(|t| t.0).collect(),
            column_metas: types.iter().map(|t| t.1).collect(),
            null_bits: vec![true; types.len()],
            table_metadata: None,
        }
    }

    #[test]
    fn exact_types_and_metadata_are_compared() {
        let schema = MySqlTableSchema::new(vec![
            col("a", "int", "int"),
            {
                let mut c = col("b", "decimal", "decimal(10,2)");
                c.numeric_precision = Some(10);
                c.numeric_scale = Some(2);
                c
            },
            col("c", "datetime", "datetime(3)"),
        ]);
        let ok = tm(&[(3, 0), (246, (2 << 8) | 10), (18, 3)]);
        assert_eq!(compare(&schema, &ok), Verdict::Match);
        // Another exact type in the same family, another scale, another fsp.
        for bad in [
            tm(&[(8, 0), (246, (2 << 8) | 10), (18, 3)]),
            tm(&[(3, 0), (246, (3 << 8) | 10), (18, 3)]),
            tm(&[(3, 0), (246, (2 << 8) | 10), (18, 6)]),
            tm(&[(3, 0), (246, (2 << 8) | 10)]),
        ] {
            assert!(matches!(compare(&schema, &bad), Verdict::Mismatch(_)));
        }
    }

    /// MariaDB UUID and INET6 are String(16) in the table map, INET4
    /// String(4) (live probe: meta 0xFE10 and 0xFE04).
    #[test]
    fn mariadb_binary_types_have_their_string_signature() {
        let schema = MySqlTableSchema::new(vec![
            col("u", "uuid", "uuid"),
            col("i6", "inet6", "inet6"),
            col("i4", "inet4", "inet4"),
        ]);
        let ok = tm(&[(254, 0xFE10), (254, 0xFE10), (254, 0xFE04)]);
        assert_eq!(compare(&schema, &ok), Verdict::Match);
        let short = tm(&[(254, 0xFE10), (254, 0xFE04), (254, 0xFE04)]);
        assert!(matches!(compare(&schema, &short), Verdict::Mismatch(_)));
    }

    #[test]
    fn a_length_the_schema_did_not_record_is_unverifiable_not_a_match() {
        let old =
            MySqlTableSchema::new(vec![col("s", "varchar", "varchar(10)")]);
        assert!(matches!(
            compare(&old, &tm(&[(15, 40)])),
            Verdict::Unverifiable(_)
        ));
        let mut c = col("s", "varchar", "varchar(10)");
        c.char_octet_length = Some(40);
        let new = MySqlTableSchema::new(vec![c]);
        assert_eq!(compare(&new, &tm(&[(15, 40)])), Verdict::Match);
        assert!(matches!(
            compare(&new, &tm(&[(15, 30)])),
            Verdict::Mismatch(_)
        ));
    }

    #[test]
    fn nullability_is_compared() {
        let mut c = col("a", "int", "int");
        c.nullable = false;
        let schema = MySqlTableSchema::new(vec![c]);
        assert!(matches!(
            compare(&schema, &tm(&[(3, 0)])),
            Verdict::Mismatch(_)
        ));
    }

    /// Live MySQL 8.4 (Docker): the TableMap a real server writes for every
    /// supported type matches the schema captured from its catalog exactly,
    /// with FULL and with MINIMAL row metadata.
    mod live {
        use super::*;
        use crate::mysql::mysql_schema_loader::{Live, fetch_table_schema_on};
        use crate::mysql::mysql_session::open_replication_session;
        use gate_ownership::GateOwned;
        use mysql_async::prelude::Queryable;
        use mysql_binlog_connector_rust::binlog_client::BinlogClient;
        use mysql_binlog_connector_rust::event::event_data::EventData;
        use std::time::Duration;
        use testcontainers::core::WaitFor;
        use testcontainers::runners::AsyncRunner;
        use testcontainers::{GenericImage, ImageExt};

        const TABLE: &str = "CREATE TABLE sig.t (
            id INT PRIMARY KEY,
            a TINYINT, b SMALLINT UNSIGNED, c MEDIUMINT, d BIGINT UNSIGNED,
            e FLOAT, f DOUBLE, g DECIMAL(10,2), h BIT(5), i DATE, j YEAR,
            k TIME(2), l DATETIME(3), m TIMESTAMP(6) NULL,
            n VARCHAR(10) CHARACTER SET utf8mb4, o VARBINARY(7),
            p CHAR(5) CHARACTER SET latin1, q BINARY(3),
            r ENUM('x','y''z'), s SET('a','b','c'),
            t1 TINYTEXT, t2 TEXT, t3 MEDIUMBLOB, t4 LONGTEXT, u JSON,
            v POINT, w GEOMETRY, x INT NOT NULL DEFAULT 0
        )";

        /// A composite key out of column order with a prefix, an invisible
        /// column, and mostly one charset with an exception.
        const KEYED: &str = "CREATE TABLE sig.k (
            a INT, b VARCHAR(20) CHARACTER SET utf8mb4, c BLOB,
            d VARCHAR(5) CHARACTER SET latin1, e INT INVISIBLE,
            f TEXT CHARACTER SET utf8mb4,
            PRIMARY KEY (b, a, c(10))
        )";

        async fn table_map(
            port: u16,
            uuid: &str,
            file: String,
            pos: u32,
            table: &str,
        ) -> TableMapEvent {
            let client = BinlogClient {
                url: format!(
                    "mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED"
                ),
                server_id: 4_100_001,
                binlog_filename: file,
                binlog_position: pos,
                timeout_secs: 30,
                ..Default::default()
            };
            let mut s = open_replication_session(&client, uuid, "test")
                .await
                .unwrap();
            loop {
                let (_, data) = s.read().await.unwrap();
                if let EventData::TableMap(tm) = data {
                    if tm.table_name == table {
                        return (*tm).clone();
                    }
                }
            }
        }

        #[tokio::test]
        #[ignore = "requires docker"]
        async fn a_real_table_map_matches_its_captured_schema() {
            let c = GenericImage::new("mysql", "8.4")
                .with_wait_for(WaitFor::message_on_stderr(
                    "ready for connections. Version: '8.4",
                ))
                .with_env_var("MYSQL_ROOT_PASSWORD", "pw")
                .with_cmd([
                    "--server-id=71",
                    "--log-bin=mysql-bin",
                    "--binlog-format=ROW",
                ])
                .gate_owned()
                .start()
                .await
                .unwrap();
            let port = c.get_host_port_ipv4(3306).await.unwrap();
            let dsn =
                format!("mysql://root:pw@127.0.0.1:{port}/?ssl-mode=DISABLED");
            let mut conn = loop {
                if let Ok(conn) = mysql_async::Conn::new(
                    crate::mysql::mysql_tls::opts(dsn.as_str()).unwrap(),
                )
                .await
                {
                    break conn;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            };
            let uuid: String = conn
                .query_first("SELECT @@GLOBAL.server_uuid")
                .await
                .unwrap()
                .unwrap();
            conn.query_drop("CREATE DATABASE sig").await.unwrap();
            conn.query_drop(TABLE).await.unwrap();
            conn.query_drop(KEYED).await.unwrap();
            for (mode, full) in [("FULL", true), ("MINIMAL", false)] {
                conn.query_drop(format!(
                    "SET GLOBAL binlog_row_metadata = {mode}"
                ))
                .await
                .unwrap();
                let row: mysql_async::Row = conn
                    .query_first("SHOW BINARY LOG STATUS")
                    .await
                    .unwrap()
                    .unwrap();
                let (file, pos): (String, u64) =
                    (row.get(0).unwrap(), row.get(1).unwrap());
                // A fresh session sees the new global value.
                let mut w = mysql_async::Conn::new(
                    crate::mysql::mysql_tls::opts(dsn.as_str()).unwrap(),
                )
                .await
                .unwrap();
                let id = if full { 1 } else { 2 };
                w.query_drop(format!("INSERT INTO sig.t (id) VALUES ({id})"))
                    .await
                    .unwrap();
                w.query_drop(format!(
                    "INSERT INTO sig.k (a, b, c) VALUES ({id}, 'k', 'blob')"
                ))
                .await
                .unwrap();
                let keyed =
                    table_map(port, &uuid, file.clone(), pos as u32, "k").await;
                let Live::Found(keyed_schema) =
                    fetch_table_schema_on(&mut conn, &uuid, "sig", "k")
                        .await
                        .unwrap()
                else {
                    panic!("same server");
                };
                assert_eq!(
                    compare(&keyed_schema, &keyed),
                    Verdict::Match,
                    "{mode}: {keyed:?}"
                );
                if full {
                    // The key order matters.
                    let mut swapped = keyed_schema.clone();
                    swapped.primary_key.swap(0, 1);
                    assert!(matches!(
                        compare(&swapped, &keyed),
                        Verdict::Mismatch(_)
                    ));
                }
                let tm = table_map(port, &uuid, file, pos as u32, "t").await;
                assert_eq!(is_full(&tm), full, "{mode}");
                let Live::Found(schema) =
                    fetch_table_schema_on(&mut conn, &uuid, "sig", "t")
                        .await
                        .unwrap()
                else {
                    panic!("same server");
                };
                assert_eq!(
                    compare(&schema, &tm),
                    Verdict::Match,
                    "{mode}: {tm:?}"
                );
                // A schema captured before byte lengths and collations were
                // recorded cannot verify the carried character columns.
                let mut old = schema.clone();
                for col in &mut old.columns {
                    col.char_octet_length = None;
                    col.collation_id = None;
                }
                assert!(
                    matches!(compare(&old, &tm), Verdict::Unverifiable(_)),
                    "{mode}"
                );
            }
        }
    }

    #[test]
    fn memo_digest_is_the_signature_digest_and_follows_every_field() {
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        let fresh = |t: &TableMapEvent| Signature::of(t).digest();
        let base = tm(&[(3, 0), (15, 40)]);
        let full = |name: &str| {
            let mut t = base.clone();
            t.table_metadata = Some(TableMetadata {
                default_charset: None,
                enum_and_set_default_charset: None,
                columns: vec![
                    ColumnMetadata {
                        column_name: Some("id".into()),
                        ..Default::default()
                    },
                    ColumnMetadata {
                        column_name: Some(name.into()),
                        ..Default::default()
                    },
                ],
                primary_key: vec![(0, 0)],
            });
            t
        };
        let mut types = base.clone();
        types.column_types[1] = 253;
        let mut metas = base.clone();
        metas.column_metas[1] = 80;
        let mut nulls = base.clone();
        nulls.null_bits[0] = false;
        let mut other_table = base.clone();
        other_table.table_name = "u".into();
        let mut memo = SignatureMemo::for_cache(
            super::super::mysql_selection::SELECTION_CACHE_BYTES,
        );
        // The same table id through every change and back: each digest is
        // the fresh one, a change is never answered from the memo.
        for t in [
            &base,
            &base,
            &types,
            &base,
            &metas,
            &base,
            &nulls,
            &base,
            &full("a"),
            &full("a"),
            &full("b"),
            &base,
            &other_table,
        ] {
            assert_eq!(memo.digest(t), fresh(t));
        }
        assert_ne!(fresh(&full("a")), fresh(&full("b")));
        assert_ne!(fresh(&base), fresh(&types));
    }

    /// A FULL TableMap of two named columns, every metadata field set.
    fn full_tm() -> TableMapEvent {
        use mysql_binlog_connector_rust::event::table_map::default_charset::DefaultCharset;
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        let column = |name: &str| ColumnMetadata {
            column_name: Some(name.into()),
            is_signed: Some(true),
            charset_collation: Some(45),
            enum_string_values: Some(vec!["x".into(), "y".into()]),
            set_string_values: Some(vec!["s".into()]),
            geometry_type: Some(1),
            is_simple_primary_key: Some(true),
            primary_key_prefix: Some(4),
            enum_and_set_charset_collation: Some(46),
            is_visible: Some(true),
        };
        let mut t = tm(&[(3, 0), (15, 40)]);
        t.table_metadata = Some(TableMetadata {
            default_charset: Some(DefaultCharset {
                default_charset_collation: 255,
                charset_collations: vec![(1, 45)],
            }),
            enum_and_set_default_charset: Some(DefaultCharset {
                default_charset_collation: 8,
                charset_collations: vec![(1, 46)],
            }),
            columns: vec![column("id"), column("name")],
            primary_key: vec![(0, 0)],
        });
        t
    }

    /// Each signature field changed alone, and pairs whose fields differ
    /// only in how values are split: through one memo and one table id,
    /// every digest is the fresh one (a change is never answered from the
    /// memo, and no two of these share a digest).
    #[test]
    fn the_memo_follows_every_signature_field() {
        type Change = fn(&mut TableMapEvent);
        fn meta(t: &mut TableMapEvent)
        -> &mut mysql_binlog_connector_rust::event::table_map::table_metadata::TableMetadata{
            t.table_metadata.as_mut().expect("full")
        }
        let changes: Vec<(&str, Change)> = vec![
            ("column type", |t| t.column_types[1] = 253),
            ("column meta", |t| t.column_metas[1] = 80),
            ("null bit", |t| t.null_bits[0] = false),
            ("no metadata", |t| t.table_metadata = None),
            ("column name", |t| {
                meta(t).columns[1].column_name = Some("nam".into())
            }),
            ("no column name", |t| meta(t).columns[1].column_name = None),
            ("empty column name", |t| {
                meta(t).columns[1].column_name = Some(String::new())
            }),
            ("signedness", |t| meta(t).columns[0].is_signed = Some(false)),
            ("no signedness", |t| meta(t).columns[0].is_signed = None),
            ("collation", |t| {
                meta(t).columns[1].charset_collation = Some(46)
            }),
            ("no collation", |t| {
                meta(t).columns[1].charset_collation = None
            }),
            ("enum value", |t| {
                meta(t).columns[1].enum_string_values =
                    Some(vec!["x".into(), "z".into()])
            }),
            ("enum split", |t| {
                meta(t).columns[1].enum_string_values = Some(vec!["xy".into()])
            }),
            ("no enum", |t| meta(t).columns[1].enum_string_values = None),
            ("empty enum", |t| {
                meta(t).columns[1].enum_string_values = Some(vec![])
            }),
            ("set value", |t| {
                meta(t).columns[1].set_string_values = Some(vec!["t".into()])
            }),
            ("no set", |t| meta(t).columns[1].set_string_values = None),
            ("geometry", |t| meta(t).columns[1].geometry_type = Some(2)),
            ("simple key", |t| {
                meta(t).columns[1].is_simple_primary_key = Some(false)
            }),
            ("key prefix", |t| {
                meta(t).columns[1].primary_key_prefix = Some(5)
            }),
            ("enum collation", |t| {
                meta(t).columns[1].enum_and_set_charset_collation = Some(47)
            }),
            ("visibility", |t| {
                meta(t).columns[1].is_visible = Some(false)
            }),
            ("default charset", |t| {
                meta(t)
                    .default_charset
                    .as_mut()
                    .expect("set")
                    .default_charset_collation = 33
            }),
            ("charset map", |t| {
                meta(t)
                    .default_charset
                    .as_mut()
                    .expect("set")
                    .charset_collations = vec![(0, 45)]
            }),
            ("no default charset", |t| meta(t).default_charset = None),
            ("enum default charset", |t| {
                meta(t)
                    .enum_and_set_default_charset
                    .as_mut()
                    .expect("set")
                    .default_charset_collation = 9
            }),
            ("no enum default charset", |t| {
                meta(t).enum_and_set_default_charset = None
            }),
            ("primary key", |t| meta(t).primary_key = vec![(1, 0)]),
            ("primary key prefix", |t| meta(t).primary_key = vec![(0, 3)]),
            ("no primary key", |t| meta(t).primary_key = vec![]),
            ("names split", |t| {
                meta(t).columns[0].column_name = Some("idn".into());
                meta(t).columns[1].column_name = Some("ame".into());
            }),
            ("a third column", |t| {
                t.column_types.push(3);
                t.column_metas.push(0);
                t.null_bits.push(true);
            }),
        ];
        let base = full_tm();
        let fresh = |t: &TableMapEvent| Signature::of(t).digest();
        let mut memo = SignatureMemo::for_cache(
            super::super::mysql_selection::SELECTION_CACHE_BYTES,
        );
        let mut seen = std::collections::HashMap::new();
        seen.insert(fresh(&base), "base");
        assert_eq!(memo.digest(&base), fresh(&base));
        for (what, change) in changes {
            let mut t = base.clone();
            change(&mut t);
            let d = fresh(&t);
            assert_eq!(memo.digest(&t), d, "{what}");
            assert_eq!(memo.digest(&t), d, "{what}, held");
            assert_eq!(memo.digest(&base), fresh(&base), "back from {what}");
            if let Some(other) = seen.insert(d, what) {
                panic!("{what} has the digest of {other}");
            }
        }
    }

    /// Equal encodings only from equal signatures, over many TableMaps
    /// built from values that a weaker framing would confuse: empty and
    /// control-byte strings, values that need a second LEB128 byte, empty
    /// and absent lists, and fields set or not.
    #[test]
    fn the_encoding_tells_every_signature_apart() {
        use mysql_binlog_connector_rust::event::table_map::default_charset::DefaultCharset;
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        use rand::rngs::StdRng;
        use rand::{Rng, SeedableRng};
        let mut rng = StdRng::seed_from_u64(7);
        let texts = ["", "\0", "\u{1}", "\u{1}\0", "a", "\0\0"];
        let ints = [0u32, 1, 127, 128, 300];
        let text =
            |r: &mut StdRng| texts[r.random_range(0..texts.len())].to_string();
        let int = |r: &mut StdRng| ints[r.random_range(0..ints.len())];
        let some = |r: &mut StdRng| r.random_bool(0.5);
        let list = |r: &mut StdRng| -> Option<Vec<String>> {
            some(r)
                .then(|| (0..r.random_range(0..3)).map(|_| text(r)).collect())
        };
        let mut seen: std::collections::HashMap<Vec<u8>, Signature> =
            Default::default();
        let mut buf = Vec::new();
        for _ in 0..40_000 {
            let r = &mut rng;
            let n = r.random_range(1..3);
            let mut t = tm(&vec![(15, 0); n]);
            for i in 0..n {
                t.column_types[i] = [3u8, 15, 253][r.random_range(0..3)];
                t.column_metas[i] = int(r) as u16;
                t.null_bits[i] = some(r);
            }
            if some(r) {
                let charset = |r: &mut StdRng| {
                    some(r).then(|| DefaultCharset {
                        default_charset_collation: int(r),
                        charset_collations: (0..r.random_range(0..2))
                            .map(|_| (int(r), int(r)))
                            .collect(),
                    })
                };
                t.table_metadata = Some(TableMetadata {
                    default_charset: charset(r),
                    enum_and_set_default_charset: charset(r),
                    columns: (0..r.random_range(0..3))
                        .map(|_| ColumnMetadata {
                            column_name: some(r).then(|| text(r)),
                            is_signed: some(r).then(|| some(r)),
                            charset_collation: some(r).then(|| int(r)),
                            enum_string_values: list(r),
                            set_string_values: list(r),
                            geometry_type: some(r).then(|| int(r)),
                            is_simple_primary_key: some(r).then(|| some(r)),
                            primary_key_prefix: some(r).then(|| int(r)),
                            enum_and_set_charset_collation: some(r)
                                .then(|| int(r)),
                            is_visible: some(r).then(|| some(r)),
                        })
                        .collect(),
                    primary_key: (0..r.random_range(0..2))
                        .map(|_| (int(r) as usize, int(r)))
                        .collect(),
                });
            }
            encode(&t, &mut buf);
            let sig = Signature::of(&t);
            if let Some(other) = seen.insert(buf.clone(), sig.clone()) {
                assert_eq!(other, sig, "two signatures share an encoding");
            }
        }
    }

    /// Pairs of columns that a framing without string lengths or list
    /// counts would encode alike (found by search): their encodings differ.
    #[test]
    fn lengths_and_counts_keep_columns_apart() {
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        let with = |c: ColumnMetadata| {
            let mut t = tm(&[(15, 40)]);
            t.table_metadata = Some(TableMetadata {
                default_charset: None,
                enum_and_set_default_charset: None,
                columns: vec![c],
                primary_key: vec![],
            });
            t
        };
        let pairs = [
            // Without a string length: "\u{1}" then no signedness reads as
            // "" then signed false.
            (
                ColumnMetadata {
                    column_name: Some("\u{1}".into()),
                    ..Default::default()
                },
                ColumnMetadata {
                    column_name: Some(String::new()),
                    is_signed: Some(false),
                    ..Default::default()
                },
            ),
            // Without a list count: an empty ENUM list, no SET and geometry
            // 0 reads as one empty value, an empty SET and no geometry.
            (
                ColumnMetadata {
                    enum_string_values: Some(vec![]),
                    geometry_type: Some(0),
                    ..Default::default()
                },
                ColumnMetadata {
                    enum_string_values: Some(vec![String::new()]),
                    set_string_values: Some(vec![]),
                    ..Default::default()
                },
            ),
        ];
        for (a, b) in pairs {
            let (a, b) = (with(a), with(b));
            let (mut ea, mut eb) = (Vec::new(), Vec::new());
            encode(&a, &mut ea);
            encode(&b, &mut eb);
            assert_ne!(ea, eb, "{a:?} and {b:?}");
            assert_ne!(Signature::of(&a), Signature::of(&b));
        }
    }

    /// The memo is keyed by the signature, not the table: copies of one
    /// definition under any table id (MySQL assigns a new one when it
    /// reopens a table) or name share one entry, answered from the memo.
    #[test]
    fn tables_of_one_definition_share_one_entry() {
        let base = full_tm();
        let mut memo = SignatureMemo::for_cache(
            super::super::mysql_selection::SELECTION_CACHE_BYTES,
        );
        let want = Signature::of(&base).digest();
        assert_eq!(memo.digest(&base), want);
        let held = memo.held();
        for id in 2..1000u64 {
            let mut t = base.clone();
            t.table_id = id;
            t.database_name = format!("cust_{id:05}");
            t.table_name = format!("t{}", id % 7);
            assert_eq!(memo.digest(&t), want);
        }
        assert_eq!(memo.by_signature.len(), 1);
        assert_eq!(memo.held(), held);
        let mut other = base.clone();
        other.column_types[0] = 8;
        assert_eq!(memo.digest(&other), Signature::of(&other).digest());
        assert_eq!(memo.by_signature.len(), 2);
    }

    /// The memo's budget is a share of the selection cache's bound, so it
    /// is sized with the timelines it serves.
    #[test]
    fn the_memo_budget_follows_the_cache_bound() {
        for bound in [64 * 1024 * 1024, 256 * 1024 * 1024, 1 << 30] {
            assert_eq!(SignatureMemo::for_cache(bound).budget, bound / 8);
        }
    }

    /// FULL signatures of 20 named columns, as in the fleet's tables:
    /// 40,000 distinct ones stay within the memo of the default cache bound.
    #[test]
    fn the_default_memo_holds_a_large_active_set() {
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        let table = |id: u64| {
            let mut t = tm(&[(15, 256); 20]);
            t.table_id = id;
            t.table_metadata = Some(TableMetadata {
                default_charset: None,
                enum_and_set_default_charset: None,
                columns: (0..20)
                    .map(|c| ColumnMetadata {
                        column_name: Some(format!("c{c:02}_{id}")),
                        is_signed: Some(true),
                        charset_collation: Some(255),
                        ..Default::default()
                    })
                    .collect(),
                primary_key: vec![(0, 0)],
            });
            t
        };
        let mut memo = SignatureMemo::for_cache(
            super::super::mysql_selection::SELECTION_CACHE_BYTES,
        );
        for id in 0..40_000u64 {
            memo.digest(&table(id));
        }
        assert_eq!(
            memo.by_signature.len(),
            40_000,
            "held {} bytes",
            memo.held()
        );
    }

    /// Wide distinct signatures: what the memo holds never passes its
    /// budget, its count covers each signature's names, the newest stay,
    /// and one too large to keep is still answered.
    #[test]
    fn the_memo_holds_within_its_budget() {
        use mysql_binlog_connector_rust::event::table_map::table_metadata::{
            ColumnMetadata, TableMetadata,
        };
        let wide = |id: u64, name_len: usize, columns: usize| {
            let mut t = tm(&vec![(15, 40); columns]);
            t.table_id = id;
            t.table_metadata = Some(TableMetadata {
                default_charset: None,
                enum_and_set_default_charset: None,
                columns: (0..columns)
                    .map(|c| ColumnMetadata {
                        column_name: Some(format!("{id}.{c:0name_len$}")),
                        ..Default::default()
                    })
                    .collect(),
                primary_key: vec![(0, 0)],
            });
            t
        };
        let budget = 1024 * 1024;
        let mut memo = SignatureMemo::within(budget);
        let one = wide(0, 100, 40);
        memo.digest(&one);
        // 40 names of 100 bytes are counted.
        assert!(memo.held() >= 4000, "{}", memo.held());
        for id in 1..2000u64 {
            let t = wide(id, 100, 40);
            assert_eq!(memo.digest(&t), Signature::of(&t).digest());
            assert!(memo.held() <= budget, "{} > {budget}", memo.held());
        }
        let held = |memo: &SignatureMemo, t: &TableMapEvent| {
            let mut e = Vec::new();
            encode(t, &mut e);
            memo.by_signature.contains(e.as_slice())
        };
        assert!(held(&memo, &wide(1999, 100, 40)));
        assert!(!held(&memo, &wide(1, 100, 40)));
        let huge = wide(5000, 1000, budget as usize / 16 / 1000 + 1);
        assert_eq!(memo.digest(&huge), Signature::of(&huge).digest());
        assert!(!held(&memo, &huge));
    }
}
