//! Protobuf schemas of the Schema Registry `protobuf` encoding, generated
//! from the Avro envelope schemas.
//!
//! The Avro envelope schema (DDL-derived, inferred or the DDL record) stays
//! the one source of type policy: its records become messages, its fields
//! become fields, and the values conversion writes in the Avro schema's order
//! are written as Protobuf by [`super::proto_out::ProtoOut`], which follows
//! the [`Wire`] tree built here.
//!
//! - One file per schema; its first message is the envelope (message index
//!   `[0]` of the wire format). Records become top-level messages under
//!   their simple names, qualified (`a_b_Name`) when a simple name is taken.
//! - Types: every Avro `int` and `long` is `int64` (a column widened from
//!   INT to BIGINT keeps its field number; a varint costs no byte more);
//!   `float` and `double` are `double`; `bytes` and `fixed` are `bytes`;
//!   `uuid`, `date`, `time-*` and `local-timestamp-*` are ISO-8601
//!   `string`s; `timestamp-millis` and `timestamp-micros` (UTC instants) are
//!   `google.protobuf.Timestamp`; a `string` field whose source type is
//!   `bigint unsigned` is `uint64` (exact). `["null", T]` is `optional T` (a
//!   message field has presence without a label); an array, a map or a
//!   nullable array item or map value is wrapped in a message so that null
//!   stays apart from empty. A union of more than one non-null branch is a
//!   `oneof` (an array item or map value of several types: a wrapper with a
//!   `oneof value`). A field whose only type is null (an inferred field seen
//!   null only) has no Protobuf field.
//! - Field numbers (decision 2a of docs/specs/protobuf-design.md): a field
//!   keeps the number its name had with the same type in the subject's
//!   latest registered schema of the same package. A dropped field's number
//!   and name are `reserved`. A name that comes back gets its old number
//!   from an older version (newest first) when that number is free and the
//!   type is the same. A field that became a `oneof` (an inferred field
//!   that gained a type) gives its number to the member of its type. Any
//!   other field takes the next number after every number used or reserved.
//!   The first version numbers fields in order. Wrapper messages are
//!   numbered the same way, so a wrapped value whose type changes takes a
//!   new number.
//!
//! [`parse`] reads back only what [`ProtoFile::render`] writes (whitespace,
//! comments and options aside): a subject whose latest schema is anything
//! else fails closed.

use std::collections::{BTreeSet, HashMap};
use std::fmt::Write as _;
use std::sync::Arc;

use apache_avro::Schema as AvroSchema;
use apache_avro::schema::{RecordField, RecordSchema};

use super::EncodingError;
use super::avro_plan::SOURCE_TYPE_ATTR;

/// Field numbers Protobuf reserves for itself.
const IMPLEMENTATION_RESERVED: std::ops::RangeInclusive<u32> = 19000..=19999;
/// The largest field number.
const MAX_FIELD_NUMBER: u32 = (1 << 29) - 1;
/// The import of the timestamp message (a registry built-in).
const TIMESTAMP_IMPORT: &str = "google/protobuf/timestamp.proto";
const TIMESTAMP_TYPE: &str = "google.protobuf.Timestamp";

fn err(msg: impl std::fmt::Display) -> EncodingError {
    EncodingError::Avro(format!("protobuf schema: {msg}"))
}

// =============================================================================
// The wire tree ProtoOut follows
// =============================================================================

/// A Protobuf scalar type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Scalar {
    Bool,
    Int64,
    /// Written from the decimal text of an Avro `string`.
    Uint64,
    Double,
    String,
    Bytes,
    /// `google.protobuf.Timestamp`, from an Avro `timestamp-*` value.
    Timestamp,
}

impl Scalar {
    fn type_name(self) -> &'static str {
        match self {
            Scalar::Bool => "bool",
            Scalar::Int64 => "int64",
            Scalar::Uint64 => "uint64",
            Scalar::Double => "double",
            Scalar::String => "string",
            Scalar::Bytes => "bytes",
            Scalar::Timestamp => TIMESTAMP_TYPE,
        }
    }
}

/// Where a value converted to the Avro schema goes in the Protobuf
/// message: the Avro schema's shape, with Protobuf types and numbers.
#[derive(Debug)]
pub(super) enum Wire {
    /// The null branch of a union: nothing is written.
    Null,
    Scalar(Scalar),
    /// An Avro enum: the Protobuf value number of each symbol index.
    Enum(Arc<[u32]>),
    Message(Arc<MessageWire>),
    /// Per Avro branch, the field number and wire of its value (`None` for
    /// the null branch: the field is absent).
    Union(Box<[Option<(u32, Wire)>]>),
    /// Repeated items, each written under the field's number.
    Array(Box<Wire>),
    /// Map entries (`key = 1`, `value = 2`) under the field's number.
    Map(Box<Wire>),
    /// A message whose one field (its number, 0 for a `oneof`) holds the
    /// value: a nullable item or value, an item or value of several types,
    /// an array or map that may be null, or a nested array or map.
    Wrapped(u32, Box<Wire>),
}

/// A message: its fields in the Avro record's order, each with its number
/// (0 for a `oneof`, whose branches carry their own).
#[derive(Debug)]
pub(super) struct MessageWire {
    pub(super) fields: Box<[(u32, Wire)]>,
}

// =============================================================================
// The file model (rendered, registered, parsed back)
// =============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Label {
    None,
    Optional,
    Repeated,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Field {
    pub(super) name: String,
    pub(super) number: u32,
    pub(super) label: Label,
    /// The type as written: `int64`, a message name, `map<string, T>`.
    pub(super) ty: String,
}

impl Field {
    /// What must match for a field to keep its number: the type, and
    /// whether it is repeated (`optional` changes no wire format).
    fn signature(&self) -> (bool, &str) {
        (self.label == Label::Repeated, self.ty.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Item {
    Field(Field),
    Oneof { name: String, fields: Vec<Field> },
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct Message {
    pub(super) name: String,
    pub(super) items: Vec<Item>,
    pub(super) reserved_numbers: BTreeSet<u32>,
    pub(super) reserved_names: BTreeSet<String>,
}

impl Message {
    fn fields(&self) -> impl Iterator<Item = &Field> {
        self.items.iter().flat_map(|i| match i {
            Item::Field(f) => std::slice::from_ref(f).iter(),
            Item::Oneof { fields, .. } => fields.iter(),
        })
    }

    fn field(&self, name: &str) -> Option<&Field> {
        self.fields().find(|f| f.name == name)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct EnumDef {
    pub(super) name: String,
    /// Value names (`<Enum>_<symbol>`) by number.
    pub(super) values: Vec<(String, u32)>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(super) struct ProtoFile {
    pub(super) package: String,
    pub(super) imports: BTreeSet<String>,
    /// The envelope first.
    pub(super) messages: Vec<Message>,
    pub(super) enums: Vec<EnumDef>,
}

impl ProtoFile {
    fn message(&self, name: &str) -> Option<&Message> {
        self.messages.iter().find(|m| m.name == name)
    }

    /// The file's text, as registered.
    pub(super) fn render(&self) -> String {
        let mut s = String::with_capacity(1024);
        s.push_str("syntax = \"proto3\";\n");
        if !self.package.is_empty() {
            let _ = write!(s, "\npackage {};\n", self.package);
        }
        if !self.imports.is_empty() {
            s.push('\n');
            for i in &self.imports {
                let _ = writeln!(s, "import \"{i}\";");
            }
        }
        for m in &self.messages {
            let _ = write!(s, "\nmessage {} {{\n", m.name);
            if !m.reserved_numbers.is_empty() {
                let list: Vec<String> =
                    m.reserved_numbers.iter().map(u32::to_string).collect();
                let _ = writeln!(s, "  reserved {};", list.join(", "));
            }
            if !m.reserved_names.is_empty() {
                let list: Vec<String> = m
                    .reserved_names
                    .iter()
                    .map(|n| format!("\"{n}\""))
                    .collect();
                let _ = writeln!(s, "  reserved {};", list.join(", "));
            }
            for item in &m.items {
                match item {
                    Item::Field(f) => render_field(&mut s, f, "  "),
                    Item::Oneof { name, fields } => {
                        let _ = writeln!(s, "  oneof {name} {{");
                        for f in fields {
                            render_field(&mut s, f, "    ");
                        }
                        s.push_str("  }\n");
                    }
                }
            }
            s.push_str("}\n");
        }
        for e in &self.enums {
            let _ = write!(s, "\nenum {} {{\n", e.name);
            for (v, n) in &e.values {
                let _ = writeln!(s, "  {v} = {n};");
            }
            s.push_str("}\n");
        }
        s
    }
}

fn render_field(s: &mut String, f: &Field, indent: &str) {
    let label = match f.label {
        Label::None => "",
        Label::Optional => "optional ",
        Label::Repeated => "repeated ",
    };
    let _ = writeln!(s, "{indent}{label}{} {} = {};", f.ty, f.name, f.number);
}

// =============================================================================
// Generation
// =============================================================================

/// A generated schema: its file and the wire tree of its envelope.
pub(super) struct Generated {
    pub(super) file: ProtoFile,
    pub(super) wire: Arc<MessageWire>,
    /// A field could not take its number from the latest version alone:
    /// generate again with the subject's older versions (newest first).
    pub(super) needs_history: bool,
}

/// The Protobuf schema of `schema` (an Avro record), numbered after
/// `prior`: the subject's registered schemas, newest first (only those of
/// the same package count).
pub(super) fn generate(
    schema: &AvroSchema,
    prior: &[ProtoFile],
) -> Result<Generated, EncodingError> {
    let AvroSchema::Record(root) = schema else {
        return Err(err("the envelope schema is not a record"));
    };
    let package = root
        .name
        .namespace
        .clone()
        .filter(|n| !n.is_empty())
        .unwrap_or_else(|| "deltaforge".to_string());
    let given = prior.len();
    let prior: Vec<&ProtoFile> =
        prior.iter().filter(|f| f.package == package).collect();
    // A subject several tables share (`topic_name`): the latest version may
    // be another table's. Numbers then come from this table's own earlier
    // versions, so ask for the history (never numbered afresh).
    let other_table_latest = given > 0 && prior.is_empty();
    let mut g = Generator {
        prior,
        file: ProtoFile {
            package,
            ..Default::default()
        },
        named: HashMap::new(),
        names: BTreeSet::new(),
        needs_history: other_table_latest,
    };
    let wire = g.record(root)?;
    Ok(Generated {
        file: g.file,
        wire,
        needs_history: g.needs_history,
    })
}

/// An enum's values (name, number) and the number of each symbol index.
type EnumNumbering = (Vec<(String, u32)>, Arc<[u32]>);

/// A named Avro type already generated.
#[derive(Clone)]
enum Named {
    /// A message, or `None` while its fields are being generated.
    Message(String, Option<Arc<MessageWire>>),
    Enum(String, Arc<[u32]>),
    Fixed,
}

struct Generator<'p> {
    prior: Vec<&'p ProtoFile>,
    file: ProtoFile,
    /// By Avro full name.
    named: HashMap<String, Named>,
    /// Message and enum names taken.
    names: BTreeSet<String>,
    needs_history: bool,
}

/// One Avro field's Protobuf form before numbering.
enum Shape {
    Single {
        name: String,
        label: Label,
        ty: String,
        wire: Wire,
        /// Within a nullable union: (branch count, value branch index).
        optional_in: Option<(usize, usize)>,
    },
    Oneof {
        name: String,
        /// Per Avro branch: None for null, else (member name, type, wire).
        branches: Vec<Option<(String, Label, String, Wire)>>,
    },
    /// A field whose only type is null (an inferred field seen null only):
    /// no Protobuf field, nothing written.
    Absent,
}

impl Generator<'_> {
    /// The values of enum `name` with Avro `symbols`, and the value number
    /// of each symbol index. A symbol keeps its number in the subject's
    /// registered versions (newest first); a new symbol takes the next
    /// number after every number used. Values of earlier versions stay (no
    /// record of this version uses them), so every stored value decodes to
    /// the symbol it was written as. The first version numbers symbols in
    /// order (0 first, as Protobuf needs).
    fn enum_values(
        &self,
        name: &str,
        symbols: &[String],
    ) -> Result<EnumNumbering, EncodingError> {
        let mut known: Vec<(String, u32)> = Vec::new();
        for def in self
            .prior
            .iter()
            .filter_map(|f| f.enums.iter().find(|d| d.name == name))
        {
            for (v, n) in &def.values {
                if !known.iter().any(|(kv, kn)| kv == v || kn == n) {
                    known.push((v.clone(), *n));
                }
            }
        }
        let mut next = known.iter().map(|(_, n)| *n + 1).max().unwrap_or(0);
        let mut values = known.clone();
        let mut numbers = Vec::with_capacity(symbols.len());
        for s in symbols {
            let v = format!("{name}_{s}");
            let n = match known.iter().find(|(kv, _)| *kv == v) {
                Some((_, n)) => *n,
                None => {
                    let n = next;
                    next = next.checked_add(1).ok_or_else(|| {
                        err(format!("enum {name}: no number"))
                    })?;
                    values.push((v, n));
                    n
                }
            };
            numbers.push(n);
        }
        values.sort_by_key(|(_, n)| *n);
        if values.first().map(|(_, n)| *n) != Some(0) {
            return Err(err(format!(
                "enum {name} has no value 0 in its registered versions"
            )));
        }
        Ok((values, numbers.into()))
    }

    /// A name for a message or enum of Avro name `simple` in `namespace`.
    fn take_name(&mut self, simple: &str, namespace: Option<&str>) -> String {
        let mut name = simple.to_string();
        if self.names.contains(&name) {
            name = match namespace {
                Some(ns) if !ns.is_empty() => {
                    format!("{}_{simple}", ns.replace('.', "_"))
                }
                _ => format!("{simple}_"),
            };
            while self.names.contains(&name) {
                name.push('_');
            }
        }
        self.names.insert(name.clone());
        name
    }

    fn record(
        &mut self,
        r: &RecordSchema,
    ) -> Result<Arc<MessageWire>, EncodingError> {
        let full = r.name.fullname(None);
        if self.named.contains_key(&full) {
            return Err(err(format!("{full} is defined twice")));
        }
        let name = self.take_name(&r.name.name, r.name.namespace.as_deref());
        self.named
            .insert(full.clone(), Named::Message(name.clone(), None));
        // The message's place: before the messages its fields define.
        let index = self.file.messages.len();
        self.file.messages.push(Message {
            name: name.clone(),
            ..Default::default()
        });
        let mut shapes = Vec::with_capacity(r.fields.len());
        for f in &r.fields {
            shapes.push(self.field_shape(&name, f)?);
        }
        let (message, wire) = self.number(&name, shapes)?;
        self.file.messages[index] = message;
        let wire = Arc::new(wire);
        self.named
            .insert(full, Named::Message(name, Some(Arc::clone(&wire))));
        Ok(wire)
    }

    fn field_shape(
        &mut self,
        message: &str,
        f: &RecordField,
    ) -> Result<Shape, EncodingError> {
        let source = f
            .custom_attributes
            .get(SOURCE_TYPE_ATTR)
            .and_then(|v| v.as_str());
        if matches!(f.schema, AvroSchema::Null) {
            return Ok(Shape::Absent);
        }
        if let AvroSchema::Union(u) = &f.schema {
            let variants = u.variants();
            let nulls: Vec<usize> = variants
                .iter()
                .enumerate()
                .filter(|(_, v)| matches!(v, AvroSchema::Null))
                .map(|(i, _)| i)
                .collect();
            let values: Vec<usize> =
                (0..variants.len()).filter(|i| !nulls.contains(i)).collect();
            if values.len() == 1 {
                let ctx = format!("{message}_{}", f.name);
                let (label, ty, wire) =
                    self.boxed_type(&variants[values[0]], &ctx, source)?;
                let label = match (label, &wire) {
                    (Label::None, Wire::Message(_) | Wire::Wrapped(..)) => {
                        Label::None
                    }
                    (Label::None, _) => Label::Optional,
                    (l, _) => l,
                };
                return Ok(Shape::Single {
                    name: f.name.clone(),
                    label,
                    ty,
                    wire,
                    optional_in: Some((variants.len(), values[0])),
                });
            }
            let mut branches = Vec::with_capacity(variants.len());
            for v in variants {
                if matches!(v, AvroSchema::Null) {
                    branches.push(None);
                    continue;
                }
                let member = format!("{}_{}", f.name, branch_name(v));
                // The field's own context, as without the oneof: an array
                // or map keeps its wrapper (and its number) when the field
                // widens into a oneof.
                let ctx = format!("{message}_{}", f.name);
                let (label, ty, wire) = self.boxed_type(v, &ctx, source)?;
                branches.push(Some((member, label, ty, wire)));
            }
            return Ok(Shape::Oneof {
                name: f.name.clone(),
                branches,
            });
        }
        let ctx = format!("{message}_{}", f.name);
        let (label, ty, wire) = self.plain_type(&f.schema, &ctx, source)?;
        Ok(Shape::Single {
            name: f.name.clone(),
            label,
            ty,
            wire,
            optional_in: None,
        })
    }

    /// A value that may be absent (a union branch): an array or map is
    /// wrapped, so that null (no field) stays apart from empty.
    fn boxed_type(
        &mut self,
        schema: &AvroSchema,
        ctx: &str,
        source: Option<&str>,
    ) -> Result<(Label, String, Wire), EncodingError> {
        // Items that were only ever null (an inferred `[]` or `[null]`):
        // an empty wrapper message per item, so the count stays and a
        // later item type adds the wrapper's `value` field.
        if matches!(schema, AvroSchema::Null) {
            let name = self.take_name(ctx, None);
            let (message, _) = self.number(&name, Vec::new())?;
            self.file.messages.push(message);
            return Ok((
                Label::None,
                name,
                Wire::Wrapped(0, Box::new(Wire::Null)),
            ));
        }
        let (label, ty, wire) = self.plain_type(schema, ctx, source)?;
        if label == Label::Repeated || matches!(wire, Wire::Map(_)) {
            return self.wrapper(ctx, value_shape(label, ty, wire, None));
        }
        Ok((label, ty, wire))
    }

    /// A message `ctx` whose one field `value` (or `oneof value`) holds the
    /// value, numbered as any message's fields: a changed type takes a new
    /// number.
    fn wrapper(
        &mut self,
        ctx: &str,
        shape: Shape,
    ) -> Result<(Label, String, Wire), EncodingError> {
        let name = self.take_name(ctx, None);
        let (message, wire) = self.number(&name, vec![shape])?;
        self.file.messages.push(message);
        let (number, wire) = wire
            .fields
            .into_vec()
            .pop()
            .expect("a wrapper has one field");
        Ok((Label::None, name, Wire::Wrapped(number, Box::new(wire))))
    }

    /// The type of a field, array item or map value (not a union).
    fn plain_type(
        &mut self,
        schema: &AvroSchema,
        ctx: &str,
        source: Option<&str>,
    ) -> Result<(Label, String, Wire), EncodingError> {
        let scalar = |s: Scalar| {
            (Label::None, s.type_name().to_string(), Wire::Scalar(s))
        };
        Ok(match schema {
            AvroSchema::Boolean => scalar(Scalar::Bool),
            AvroSchema::Int | AvroSchema::Long => scalar(Scalar::Int64),
            AvroSchema::Float | AvroSchema::Double => scalar(Scalar::Double),
            AvroSchema::Bytes | AvroSchema::Fixed(_) => {
                if let AvroSchema::Fixed(f) = schema {
                    self.named.insert(f.name.fullname(None), Named::Fixed);
                }
                scalar(Scalar::Bytes)
            }
            AvroSchema::String => {
                if source.is_some_and(is_unsigned_bigint) {
                    scalar(Scalar::Uint64)
                } else {
                    scalar(Scalar::String)
                }
            }
            AvroSchema::Uuid
            | AvroSchema::Date
            | AvroSchema::TimeMillis
            | AvroSchema::TimeMicros
            | AvroSchema::LocalTimestampMillis
            | AvroSchema::LocalTimestampMicros => scalar(Scalar::String),
            // A PostgreSQL `timestamptz` holds the years 4713 BC to 294276
            // AD, beyond a `google.protobuf.Timestamp` (0001 to 9999): its
            // exact ISO-8601 instant text, as dates and local timestamps.
            AvroSchema::TimestampMillis | AvroSchema::TimestampMicros
                if source.is_some_and(is_pg_timestamptz) =>
            {
                scalar(Scalar::String)
            }
            AvroSchema::TimestampMillis | AvroSchema::TimestampMicros => {
                self.file.imports.insert(TIMESTAMP_IMPORT.to_string());
                scalar(Scalar::Timestamp)
            }
            AvroSchema::Enum(e) => {
                let full = e.name.fullname(None);
                let name =
                    self.take_name(&e.name.name, e.name.namespace.as_deref());
                let (values, numbers) = self.enum_values(&name, &e.symbols)?;
                self.file.enums.push(EnumDef {
                    values,
                    name: name.clone(),
                });
                self.named
                    .insert(full, Named::Enum(name.clone(), numbers.clone()));
                (Label::None, name, Wire::Enum(numbers))
            }
            AvroSchema::Record(r) => {
                let wire = self.record(r)?;
                let Some(Named::Message(name, _)) =
                    self.named.get(&r.name.fullname(None)).cloned()
                else {
                    unreachable!("the record was just generated")
                };
                (Label::None, name, Wire::Message(wire))
            }
            AvroSchema::Ref { name } => {
                match self.named.get(&name.fullname(None)).cloned() {
                    Some(Named::Message(n, Some(w))) => {
                        (Label::None, n, Wire::Message(w))
                    }
                    Some(Named::Message(_, None)) => {
                        return Err(err(format!(
                            "{} refers to itself",
                            name.fullname(None)
                        )));
                    }
                    Some(Named::Enum(n, numbers)) => {
                        (Label::None, n, Wire::Enum(numbers))
                    }
                    Some(Named::Fixed) => scalar(Scalar::Bytes),
                    None => {
                        return Err(err(format!(
                            "{} is not defined",
                            name.fullname(None)
                        )));
                    }
                }
            }
            AvroSchema::Array(a) => {
                let (label, ty, wire) =
                    self.item_type(&a.items, &format!("{ctx}Item"), None)?;
                debug_assert_eq!(label, Label::None);
                (Label::Repeated, ty, Wire::Array(Box::new(wire)))
            }
            AvroSchema::Map(m) => {
                let (label, ty, wire) =
                    self.item_type(&m.types, &format!("{ctx}Value"), None)?;
                debug_assert_eq!(label, Label::None);
                (
                    Label::None,
                    format!("map<string, {ty}>"),
                    Wire::Map(Box::new(wire)),
                )
            }
            AvroSchema::Null => {
                return Err(err("a field of type null has no Protobuf form"));
            }
            AvroSchema::Union(_) => {
                return Err(err("a union directly inside a union"));
            }
            other => {
                return Err(err(format!(
                    "the Avro type {} has no Protobuf form",
                    kind_name(other)
                )));
            }
        })
    }

    /// An array item or map value: a nullable one, an array or a map is
    /// wrapped (Protobuf has no null, repeated repeated or map of maps).
    fn item_type(
        &mut self,
        schema: &AvroSchema,
        ctx: &str,
        source: Option<&str>,
    ) -> Result<(Label, String, Wire), EncodingError> {
        if let AvroSchema::Union(u) = schema {
            let variants = u.variants();
            let values: Vec<usize> = (0..variants.len())
                .filter(|&i| !matches!(variants[i], AvroSchema::Null))
                .collect();
            let inner = format!("{ctx}Inner");
            if values.len() == 1 {
                let (label, ty, wire) =
                    self.boxed_type(&variants[values[0]], &inner, source)?;
                let label = match (label, &wire) {
                    (Label::None, Wire::Message(_) | Wire::Wrapped(..)) => {
                        Label::None
                    }
                    (Label::None, _) => Label::Optional,
                    (l, _) => l,
                };
                let shape = value_shape(
                    label,
                    ty,
                    wire,
                    Some((variants.len(), values[0])),
                );
                return self.wrapper(ctx, shape);
            }
            // Several types (an inferred array of mixed items): a `oneof`.
            let mut branches = Vec::with_capacity(variants.len());
            for v in variants {
                if matches!(v, AvroSchema::Null) {
                    branches.push(None);
                    continue;
                }
                let member = format!("value_{}", branch_name(v));
                let (label, ty, wire) = self.boxed_type(v, &inner, source)?;
                branches.push(Some((member, label, ty, wire)));
            }
            let shape = Shape::Oneof {
                name: "value".into(),
                branches,
            };
            return self.wrapper(ctx, shape);
        }
        // Items that were only ever null (an inferred `[]` or `[null]`):
        // an empty wrapper message per item, so the count stays and a
        // later item type adds the wrapper's `value` field.
        if matches!(schema, AvroSchema::Null) {
            let name = self.take_name(ctx, None);
            let (message, _) = self.number(&name, Vec::new())?;
            self.file.messages.push(message);
            return Ok((
                Label::None,
                name,
                Wire::Wrapped(0, Box::new(Wire::Null)),
            ));
        }
        let (label, ty, wire) = self.plain_type(schema, ctx, source)?;
        if label == Label::Repeated || matches!(wire, Wire::Map(_)) {
            return self.wrapper(ctx, value_shape(label, ty, wire, None));
        }
        Ok((label, ty, wire))
    }

    /// Number the fields of message `name` (see the module docs) and build
    /// its wire.
    fn number(
        &mut self,
        name: &str,
        shapes: Vec<Shape>,
    ) -> Result<(Message, MessageWire), EncodingError> {
        // Every field and oneof member, in order: (name, repeated, type,
        // its oneof).
        let mut wanted: Vec<(String, bool, String, Option<&str>)> = Vec::new();
        for s in &shapes {
            match s {
                Shape::Single {
                    name, label, ty, ..
                } => {
                    wanted.push((
                        name.clone(),
                        *label == Label::Repeated,
                        ty.clone(),
                        None,
                    ));
                }
                Shape::Oneof { name, branches } => {
                    for (m, l, t, _) in branches.iter().flatten() {
                        wanted.push((
                            m.clone(),
                            *l == Label::Repeated,
                            t.clone(),
                            Some(name.as_str()),
                        ));
                    }
                }
                Shape::Absent => {}
            }
        }
        let mut names: BTreeSet<&str> =
            wanted.iter().map(|w| w.0.as_str()).collect();
        if names.len() != wanted.len() {
            return Err(err(format!(
                "message {name} has two fields of one name"
            )));
        }
        // A oneof's name is taken too (never reserved).
        names.extend(wanted.iter().filter_map(|w| w.3));
        let versions: Vec<&Message> =
            self.prior.iter().filter_map(|f| f.message(name)).collect();
        let latest = self.prior.first().and_then(|f| f.message(name));
        let mut numbers: HashMap<String, u32> = HashMap::new();
        let mut used: BTreeSet<u32> = BTreeSet::new();
        let mut reserved_numbers = BTreeSet::new();
        let mut reserved_names = BTreeSet::new();
        if let Some(latest) = latest {
            let latest_numbers: BTreeSet<u32> =
                latest.fields().map(|f| f.number).collect();
            // 1. The latest version's number for the same name and type.
            for (n, rep, ty, _) in &wanted {
                if let Some(f) = latest.field(n)
                    && f.signature() == (*rep, ty.as_str())
                    && used.insert(f.number)
                {
                    numbers.insert(n.clone(), f.number);
                }
            }
            // 1b. A field that widened into a oneof (an inferred field that
            // gained a type): the member of its type keeps its number.
            for (n, rep, ty, oneof) in &wanted {
                let Some(oneof) = oneof else { continue };
                if numbers.contains_key(n) {
                    continue;
                }
                let plain = latest.items.iter().find_map(|i| match i {
                    Item::Field(f) if f.name == *oneof => Some(f),
                    _ => None,
                });
                if let Some(f) = plain
                    && f.signature() == (*rep, ty.as_str())
                    && used.insert(f.number)
                {
                    numbers.insert(n.clone(), f.number);
                }
            }
            // 2. A name that comes back: its number in an older version,
            // when free (never a number of the latest version's fields).
            for (n, rep, ty, _) in &wanted {
                if numbers.contains_key(n) {
                    continue;
                }
                // A dropped name, or one whose type changed, may return to
                // a number of an older version: ask for the history.
                let returns = latest.reserved_names.contains(n)
                    || latest.field(n).is_some();
                if returns && self.prior.len() == 1 {
                    self.needs_history = true;
                }
                let older = versions.iter().skip(1).find_map(|m| {
                    m.field(n).filter(|f| f.signature() == (*rep, ty.as_str()))
                });
                if let Some(f) = older
                    && !latest_numbers.contains(&f.number)
                    && used.insert(f.number)
                {
                    numbers.insert(n.clone(), f.number);
                }
            }
            // 3. Any other field: after every number used or reserved.
            let mut next = versions
                .iter()
                .flat_map(|m| {
                    m.fields()
                        .map(|f| f.number)
                        .chain(m.reserved_numbers.iter().copied())
                })
                .chain(used.iter().copied())
                .max()
                .unwrap_or(0);
            for (n, ..) in &wanted {
                if !numbers.contains_key(n) {
                    next = next_number(next)?;
                    used.insert(next);
                    numbers.insert(n.clone(), next);
                }
            }
            reserved_numbers = latest
                .reserved_numbers
                .iter()
                .copied()
                .chain(latest_numbers.iter().copied())
                .filter(|n| !used.contains(n))
                .collect();
            reserved_names = latest
                .reserved_names
                .iter()
                .cloned()
                .chain(latest.fields().map(|f| f.name.clone()))
                .filter(|n| !names.contains(n.as_str()))
                .collect();
        } else {
            let mut next = 0;
            for (n, ..) in &wanted {
                next = next_number(next)?;
                numbers.insert(n.clone(), next);
            }
        }
        let mut items = Vec::with_capacity(shapes.len());
        let mut fields = Vec::with_capacity(shapes.len());
        for s in shapes {
            match s {
                Shape::Single {
                    name,
                    label,
                    ty,
                    wire,
                    optional_in,
                } => {
                    let number = numbers[&name];
                    let wire = match optional_in {
                        None => wire,
                        Some((count, value)) => {
                            let mut branches: Vec<Option<(u32, Wire)>> =
                                (0..count).map(|_| None).collect();
                            branches[value] = Some((number, wire));
                            Wire::Union(branches.into_boxed_slice())
                        }
                    };
                    items.push(Item::Field(Field {
                        name,
                        number,
                        label,
                        ty,
                    }));
                    fields.push((number, wire));
                }
                Shape::Oneof { name, branches } => {
                    let mut members = Vec::new();
                    let mut wires = Vec::with_capacity(branches.len());
                    for b in branches {
                        match b {
                            None => wires.push(None),
                            Some((m, label, ty, wire)) => {
                                let number = numbers[&m];
                                members.push(Field {
                                    name: m,
                                    number,
                                    label,
                                    ty,
                                });
                                wires.push(Some((number, wire)));
                            }
                        }
                    }
                    items.push(Item::Oneof {
                        name,
                        fields: members,
                    });
                    fields.push((0, Wire::Union(wires.into_boxed_slice())));
                }
                Shape::Absent => fields.push((0, Wire::Null)),
            }
        }
        Ok((
            Message {
                name: name.to_string(),
                items,
                reserved_numbers,
                reserved_names,
            },
            MessageWire {
                fields: fields.into_boxed_slice(),
            },
        ))
    }
}

/// The one field `value` of a wrapper message.
fn value_shape(
    label: Label,
    ty: String,
    wire: Wire,
    optional_in: Option<(usize, usize)>,
) -> Shape {
    Shape::Single {
        name: "value".into(),
        label,
        ty,
        wire,
        optional_in,
    }
}

/// The number after `n`, past Protobuf's own range.
fn next_number(n: u32) -> Result<u32, EncodingError> {
    let mut next = n + 1;
    if IMPLEMENTATION_RESERVED.contains(&next) {
        next = *IMPLEMENTATION_RESERVED.end() + 1;
    }
    if next > MAX_FIELD_NUMBER {
        return Err(err("no field number left"));
    }
    Ok(next)
}

/// MySQL `BIGINT UNSIGNED` (`bigint unsigned`, `bigint(20) unsigned`).
/// Whether a column's source type is a PostgreSQL `timestamptz`.
fn is_pg_timestamptz(source: &str) -> bool {
    source.starts_with("timestamptz") || source.contains("with time zone")
}

fn is_unsigned_bigint(source: &str) -> bool {
    source.starts_with("bigint") && source.contains("unsigned")
}

/// A oneof member's suffix for an Avro branch type.
fn branch_name(schema: &AvroSchema) -> String {
    match schema {
        AvroSchema::Record(r) => r.name.name.clone(),
        AvroSchema::Enum(e) => e.name.name.clone(),
        AvroSchema::Fixed(f) => f.name.name.clone(),
        AvroSchema::Ref { name } => name.name.clone(),
        other => kind_name(other).replace('-', "_"),
    }
}

fn kind_name(schema: &AvroSchema) -> &'static str {
    match schema {
        AvroSchema::Null => "null",
        AvroSchema::Boolean => "boolean",
        AvroSchema::Int => "int",
        AvroSchema::Long => "long",
        AvroSchema::Float => "float",
        AvroSchema::Double => "double",
        AvroSchema::Bytes => "bytes",
        AvroSchema::String => "string",
        AvroSchema::Array(_) => "array",
        AvroSchema::Map(_) => "map",
        AvroSchema::Union(_) => "union",
        AvroSchema::Record(_) => "record",
        AvroSchema::Enum(_) => "enum",
        AvroSchema::Fixed(_) => "fixed",
        AvroSchema::Decimal(_) => "decimal",
        AvroSchema::BigDecimal => "big-decimal",
        AvroSchema::Uuid => "uuid",
        AvroSchema::Date => "date",
        AvroSchema::TimeMillis => "time-millis",
        AvroSchema::TimeMicros => "time-micros",
        AvroSchema::TimestampMillis => "timestamp-millis",
        AvroSchema::TimestampMicros => "timestamp-micros",
        AvroSchema::TimestampNanos => "timestamp-nanos",
        AvroSchema::LocalTimestampMillis => "local-timestamp-millis",
        AvroSchema::LocalTimestampMicros => "local-timestamp-micros",
        AvroSchema::LocalTimestampNanos => "local-timestamp-nanos",
        AvroSchema::Duration => "duration",
        AvroSchema::Ref { .. } => "named type",
    }
}

// =============================================================================
// Parsing (what `render` writes)
// =============================================================================

/// Read a registered schema back. Only the subset [`ProtoFile::render`]
/// writes is accepted (comments, whitespace, `option` statements and field
/// options aside): anything else fails, so numbers are never taken from a
/// schema this module did not write.
pub(super) fn parse(text: &str) -> Result<ProtoFile, EncodingError> {
    let tokens = tokenize(text)?;
    let mut p = Parser { t: &tokens, i: 0 };
    let mut file = ProtoFile::default();
    while let Some(tok) = p.peek() {
        match tok {
            "syntax" => {
                p.next();
                p.expect("=")?;
                let v = p.string()?;
                if v != "proto3" {
                    return Err(err(format!("syntax {v:?} is not proto3")));
                }
                p.expect(";")?;
            }
            "package" => {
                p.next();
                file.package = p.ident()?.to_string();
                p.expect(";")?;
            }
            "import" => {
                p.next();
                file.imports.insert(p.string()?);
                p.expect(";")?;
            }
            "option" => p.skip_statement()?,
            "message" => {
                p.next();
                file.messages.push(p.message()?);
            }
            "enum" => {
                p.next();
                file.enums.push(p.enumeration()?);
            }
            other => {
                return Err(err(format!(
                    "unexpected {other:?} at the top level"
                )));
            }
        }
    }
    Ok(file)
}

fn tokenize(text: &str) -> Result<Vec<String>, EncodingError> {
    let mut out = Vec::new();
    let b = text.as_bytes();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'/' && b.get(i + 1) == Some(&b'/') {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if c == b'/' && b.get(i + 1) == Some(&b'*') {
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                i += 1;
            }
            i += 2;
        } else if c == b'"' || c == b'\'' {
            let start = i;
            i += 1;
            while i < b.len() && b[i] != c {
                if b[i] == b'\\' {
                    i += 1;
                }
                i += 1;
            }
            if i >= b.len() {
                return Err(err("an unterminated string"));
            }
            i += 1;
            out.push(text[start..i].to_string());
        } else if c.is_ascii_alphanumeric() || c == b'_' || c == b'.' {
            let start = i;
            while i < b.len()
                && (b[i].is_ascii_alphanumeric()
                    || b[i] == b'_'
                    || b[i] == b'.')
            {
                i += 1;
            }
            out.push(text[start..i].to_string());
        } else {
            out.push((c as char).to_string());
            i += 1;
        }
    }
    Ok(out)
}

struct Parser<'t> {
    t: &'t [String],
    i: usize,
}

impl<'t> Parser<'t> {
    fn peek(&self) -> Option<&'t str> {
        self.t.get(self.i).map(String::as_str)
    }

    fn next(&mut self) -> Option<&'t str> {
        let t = self.peek();
        self.i += 1;
        t
    }

    fn expect(&mut self, want: &str) -> Result<(), EncodingError> {
        match self.next() {
            Some(t) if t == want => Ok(()),
            other => Err(err(format!("expected {want:?}, found {other:?}"))),
        }
    }

    fn ident(&mut self) -> Result<&'t str, EncodingError> {
        match self.next() {
            Some(t)
                if t.bytes().next().is_some_and(|c| {
                    c.is_ascii_alphabetic() || c == b'_' || c == b'.'
                }) =>
            {
                Ok(t)
            }
            other => Err(err(format!("expected a name, found {other:?}"))),
        }
    }

    fn number(&mut self) -> Result<u32, EncodingError> {
        let t = self.next().unwrap_or_default();
        t.parse::<u32>()
            .map_err(|_| err(format!("expected a number, found {t:?}")))
    }

    fn string(&mut self) -> Result<String, EncodingError> {
        match self.next() {
            Some(t)
                if t.len() >= 2
                    && (t.starts_with('"') || t.starts_with('\'')) =>
            {
                Ok(t[1..t.len() - 1].to_string())
            }
            other => Err(err(format!("expected a string, found {other:?}"))),
        }
    }

    fn skip_statement(&mut self) -> Result<(), EncodingError> {
        while let Some(t) = self.next() {
            if t == ";" {
                return Ok(());
            }
        }
        Err(err("an unterminated statement"))
    }

    /// `[...]` field options, skipped.
    fn skip_options(&mut self) -> Result<(), EncodingError> {
        if self.peek() == Some("[") {
            while let Some(t) = self.next() {
                if t == "]" {
                    return Ok(());
                }
            }
            return Err(err("unterminated field options"));
        }
        Ok(())
    }

    fn message(&mut self) -> Result<Message, EncodingError> {
        let mut m = Message {
            name: self.ident()?.to_string(),
            ..Default::default()
        };
        self.expect("{")?;
        loop {
            match self.peek() {
                Some("}") => {
                    self.next();
                    return Ok(m);
                }
                Some("reserved") => {
                    self.next();
                    loop {
                        if self.peek().is_some_and(|t| {
                            t.starts_with('"') || t.starts_with('\'')
                        }) {
                            m.reserved_names.insert(self.string()?);
                        } else {
                            let from = self.number()?;
                            if self.peek() == Some("to") {
                                return Err(err(
                                    "reserved ranges are not written by DeltaForge",
                                ));
                            }
                            m.reserved_numbers.insert(from);
                        }
                        match self.next() {
                            Some(",") => continue,
                            Some(";") => break,
                            other => {
                                return Err(err(format!(
                                    "expected , or ; found {other:?}"
                                )));
                            }
                        }
                    }
                }
                Some("option") => self.skip_statement()?,
                Some("oneof") => {
                    self.next();
                    let name = self.ident()?.to_string();
                    self.expect("{")?;
                    let mut fields = Vec::new();
                    while self.peek() != Some("}") {
                        if self.peek() == Some("option") {
                            self.skip_statement()?;
                            continue;
                        }
                        fields.push(self.field()?);
                    }
                    self.next();
                    m.items.push(Item::Oneof { name, fields });
                }
                Some(_) => {
                    let f = self.field()?;
                    m.items.push(Item::Field(f));
                }
                None => return Err(err("an unterminated message")),
            }
        }
    }

    fn field(&mut self) -> Result<Field, EncodingError> {
        let label = match self.peek() {
            Some("optional") => {
                self.next();
                Label::Optional
            }
            Some("repeated") => {
                self.next();
                Label::Repeated
            }
            Some("message" | "enum" | "extend" | "group" | "required") => {
                return Err(err("a construct DeltaForge does not write"));
            }
            _ => Label::None,
        };
        let ty = if self.peek() == Some("map") {
            self.next();
            self.expect("<")?;
            let k = self.ident()?;
            self.expect(",")?;
            let v = self.ident()?;
            self.expect(">")?;
            format!("map<{k}, {v}>")
        } else {
            self.ident()?.trim_start_matches('.').to_string()
        };
        let name = self.ident()?.to_string();
        self.expect("=")?;
        let number = self.number()?;
        self.skip_options()?;
        self.expect(";")?;
        Ok(Field {
            name,
            number,
            label,
            ty,
        })
    }

    fn enumeration(&mut self) -> Result<EnumDef, EncodingError> {
        let name = self.ident()?.to_string();
        self.expect("{")?;
        let mut values = Vec::new();
        loop {
            match self.peek() {
                Some("}") => {
                    self.next();
                    return Ok(EnumDef { name, values });
                }
                Some("option" | "reserved") => self.skip_statement()?,
                Some(_) => {
                    let v = self.ident()?.to_string();
                    self.expect("=")?;
                    let n = self.number()?;
                    self.skip_options()?;
                    self.expect(";")?;
                    values.push((v, n));
                }
                None => return Err(err("an unterminated enum")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn avro(fields: serde_json::Value) -> AvroSchema {
        AvroSchema::parse(&serde_json::json!({
            "type": "record",
            "name": "Envelope",
            "namespace": "deltaforge.cdc.mysql.shop.orders",
            "fields": [
                {"name": "after", "type": ["null", {
                    "type": "record",
                    "name": "AfterValue",
                    "namespace": "deltaforge.mysql.shop.orders.after",
                    "fields": fields
                }], "default": null},
                {"name": "op", "type": "string"},
                {"name": "ts_ms", "type": "long"}
            ]
        }))
        .unwrap()
    }

    fn numbers(file: &ProtoFile, message: &str) -> Vec<(String, u32)> {
        file.message(message)
            .unwrap()
            .fields()
            .map(|f| (f.name.clone(), f.number))
            .collect()
    }

    fn g(schema: &AvroSchema, prior: &[ProtoFile]) -> Generated {
        generate(schema, prior).unwrap()
    }

    #[test]
    fn the_first_version_numbers_in_order_and_maps_the_types() {
        let s = avro(serde_json::json!([
            {"name": "id", "type": "int"},
            {"name": "big", "type": ["null", "string"], "deltaforge.source_type": "bigint(20) unsigned"},
            {"name": "price", "type": ["null", "double"]},
            {"name": "at", "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}]},
            {"name": "day", "type": ["null", {"type": "int", "logicalType": "date"}]},
            {"name": "tags", "type": ["null", {"type": "array", "items": "string"}]}
        ]));
        let out = g(&s, &[]);
        let text = out.file.render();
        assert!(text.starts_with("syntax = \"proto3\";\n\npackage deltaforge.cdc.mysql.shop.orders;\n\nimport \"google/protobuf/timestamp.proto\";\n\nmessage Envelope {\n"), "{text}");
        assert!(text.contains("  AfterValue after = 1;\n"), "{text}");
        assert!(text.contains("  int64 id = 1;\n"), "{text}");
        assert!(text.contains("  optional uint64 big = 2;\n"), "{text}");
        assert!(text.contains("  optional double price = 3;\n"), "{text}");
        assert!(
            text.contains("  optional google.protobuf.Timestamp at = 4;\n"),
            "{text}"
        );
        assert!(text.contains("  optional string day = 5;\n"), "{text}");
        // A nullable array is wrapped: null (absent) stays apart from empty.
        assert!(text.contains("  AfterValue_tags tags = 6;\n"), "{text}");
        assert!(
            text.contains(
                "message AfterValue_tags {\n  repeated string value = 1;\n}"
            ),
            "{text}"
        );
        assert_eq!(out.file.messages[0].name, "Envelope");
        assert!(!out.needs_history);
        assert_eq!(parse(&text).unwrap(), out.file, "parsed back");
    }

    #[test]
    fn a_column_keeps_its_number_across_versions_and_a_dropped_one_is_reserved()
    {
        let v1 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "b", "type": "string"},
                {"name": "c", "type": "long"}
            ])),
            &[],
        )
        .file;
        // b dropped, d added, c widened from int (same int64).
        let v2 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "c", "type": "int"},
                {"name": "d", "type": "string"}
            ])),
            std::slice::from_ref(&v1),
        )
        .file;
        assert_eq!(
            numbers(&v2, "AfterValue"),
            [("a".into(), 1), ("c".into(), 3), ("d".into(), 4)]
        );
        let m = v2.message("AfterValue").unwrap();
        assert_eq!(m.reserved_numbers, BTreeSet::from([2]));
        assert_eq!(m.reserved_names, BTreeSet::from(["b".to_string()]));
        let text = v2.render();
        assert!(
            text.contains("  reserved 2;\n  reserved \"b\";\n"),
            "{text}"
        );
        assert_eq!(parse(&text).unwrap(), v2);
    }

    #[test]
    fn a_returning_column_asks_for_history_and_takes_its_old_number() {
        let v1 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "b", "type": "string"}
            ])),
            &[],
        )
        .file;
        let v2 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"}
            ])),
            std::slice::from_ref(&v1),
        )
        .file;
        let back = avro(serde_json::json!([
            {"name": "a", "type": "long"},
            {"name": "b", "type": "string"}
        ]));
        // From the latest alone: b is reserved there, so history is asked.
        let first = g(&back, std::slice::from_ref(&v2));
        assert!(first.needs_history);
        let v3 = g(&back, &[v2.clone(), v1.clone()]);
        assert!(!v3.needs_history);
        assert_eq!(
            numbers(&v3.file, "AfterValue"),
            [("a".into(), 1), ("b".into(), 2)]
        );
        let m = v3.file.message("AfterValue").unwrap();
        assert!(m.reserved_numbers.is_empty() && m.reserved_names.is_empty());
        assert_eq!(v3.file, v1, "the same schema as the first version");
    }

    #[test]
    fn a_changed_type_takes_a_new_number_and_reserves_the_old() {
        let v1 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "b", "type": "string"}
            ])),
            &[],
        )
        .file;
        let v2 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "b", "type": "bytes"}
            ])),
            std::slice::from_ref(&v1),
        );
        assert!(
            v2.needs_history,
            "a name with another type may return to an older one"
        );
        let v2 = g(
            &avro(serde_json::json!([
                {"name": "a", "type": "long"},
                {"name": "b", "type": "bytes"}
            ])),
            &[v1.clone(), v1.clone()],
        )
        .file;
        assert_eq!(
            numbers(&v2, "AfterValue"),
            [("a".into(), 1), ("b".into(), 3)]
        );
        let m = v2.message("AfterValue").unwrap();
        assert_eq!(m.reserved_numbers, BTreeSet::from([2]));
        assert!(m.reserved_names.is_empty(), "b is still a field");
    }

    /// An enum value keeps its number across versions: a symbol added
    /// before another takes a new number, and a dropped one stays, so a
    /// record written with an earlier schema decodes to the symbol it was
    /// written as.
    #[test]
    fn enum_values_keep_their_numbers_across_versions() {
        let status = |symbols: serde_json::Value| {
            avro(serde_json::json!([
                {"name": "st", "type": {"type": "enum", "name": "Status", "symbols": symbols}}
            ]))
        };
        let values = |f: &ProtoFile| f.enums[0].values.clone();
        let v1 = g(&status(serde_json::json!(["paid", "shipped"])), &[]).file;
        assert_eq!(
            values(&v1),
            [("Status_paid".into(), 0), ("Status_shipped".into(), 1)]
        );
        let v2 = g(
            &status(serde_json::json!(["pending", "paid", "shipped"])),
            std::slice::from_ref(&v1),
        )
        .file;
        assert_eq!(
            values(&v2),
            [
                ("Status_paid".into(), 0),
                ("Status_shipped".into(), 1),
                ("Status_pending".into(), 2)
            ]
        );
        let text = v2.render();
        assert_eq!(parse(&text).unwrap(), v2);
        let v3 = g(
            &status(serde_json::json!(["paid"])),
            std::slice::from_ref(&v2),
        )
        .file;
        assert_eq!(values(&v3), values(&v2), "a dropped symbol stays");
    }

    /// On a subject tables share, the latest version can be another
    /// table's: the generator asks for the history, and with it keeps this
    /// table's enum values and field numbers.
    #[test]
    fn another_tables_latest_version_asks_for_history() {
        let orders = |symbols: serde_json::Value, extra: bool| {
            let mut fields = vec![
                serde_json::json!({"name": "st", "type": {"type": "enum", "name": "Status", "symbols": symbols}}),
            ];
            if extra {
                fields.insert(
                    0,
                    serde_json::json!({"name": "note", "type": "string"}),
                );
            }
            avro(serde_json::Value::Array(fields))
        };
        let v1 = g(&orders(serde_json::json!(["paid"]), false), &[]).file;
        let users = ProtoFile {
            package: "deltaforge.cdc.mysql.shop.users".into(),
            ..Default::default()
        };
        let next = orders(serde_json::json!(["pending", "paid"]), true);
        assert!(g(&next, std::slice::from_ref(&users)).needs_history);
        let v2 = g(&next, &[users, v1.clone()]).file;
        assert_eq!(
            v2.enums[0].values,
            [("Status_paid".into(), 0), ("Status_pending".into(), 1)]
        );
        assert_eq!(
            numbers(&v2, "AfterValue"),
            [("note".into(), 2), ("st".into(), 1)]
        );
        // A subject with no version, or this table's latest: no history.
        assert!(!g(&next, &[]).needs_history);
        assert!(!g(&next, std::slice::from_ref(&v1)).needs_history);
    }

    /// Array items seen only as null (an inferred `[]` or `[null, null]`)
    /// have a Protobuf form: an empty wrapper message per item.
    #[test]
    fn null_only_array_items_have_a_protobuf_form() {
        let schema = avro(serde_json::json!([
            {"name": "tags", "type": ["null", {"type": "array", "items": "null"}], "default": null}
        ]));
        let file = g(&schema, &[]).file;
        let text = file.render();
        assert_eq!(parse(&text).unwrap(), file);
    }

    #[test]
    fn another_package_never_supplies_numbers() {
        let other = ProtoFile {
            package: "deltaforge.cdc.mysql.shop.customers".into(),
            messages: vec![Message {
                name: "AfterValue".into(),
                items: vec![Item::Field(Field {
                    name: "a".into(),
                    number: 9,
                    label: Label::None,
                    ty: "int64".into(),
                })],
                ..Default::default()
            }],
            ..Default::default()
        };
        let v = g(
            &avro(serde_json::json!([{"name": "a", "type": "long"}])),
            &[other],
        )
        .file;
        assert_eq!(numbers(&v, "AfterValue"), [("a".into(), 1)]);
    }

    #[test]
    fn a_union_of_several_types_is_a_oneof() {
        let v = g(
            &avro(serde_json::json!([
                {"name": "x", "type": ["null", "long", "string"]}
            ])),
            &[],
        )
        .file;
        let text = v.render();
        assert!(text.contains("  oneof x {\n    int64 x_long = 1;\n    string x_string = 2;\n  }\n"), "{text}");
        assert_eq!(parse(&text).unwrap(), v);
    }

    #[test]
    fn a_schema_not_written_by_deltaforge_is_refused() {
        for text in [
            "syntax = \"proto2\"; message A { optional int32 a = 1; }",
            "syntax = \"proto3\"; message A { message B { } }",
            "syntax = \"proto3\"; message A { reserved 1 to 5; }",
            "syntax = \"proto3\"; service S { }",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
        let ok = "// generated\nsyntax = \"proto3\";\noption java_package = \"x\";\nmessage A { int64 a = 1 [deprecated = true]; }";
        assert_eq!(
            parse(ok).unwrap().messages[0]
                .fields()
                .next()
                .unwrap()
                .number,
            1
        );
    }

    #[test]
    fn numbers_skip_the_range_protobuf_reserves() {
        assert_eq!(next_number(18_998).unwrap(), 18_999);
        assert_eq!(next_number(18_999).unwrap(), 20_000);
        assert!(next_number(MAX_FIELD_NUMBER).is_err());
    }
}
