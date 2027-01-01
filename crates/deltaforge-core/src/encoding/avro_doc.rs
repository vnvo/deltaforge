//! Typed JSON: a JSON column with a promoted document schema is written as
//! the union `["null", <its record>, "string"]` (schema sensing design 5.3).
//! A document that fits is the record; one that does not is the `string`
//! branch with its original text, counted, never changed. Protobuf follows
//! (its schemas are generated from these Avro schemas: a `oneof`).

use std::sync::Arc;

use serde_json::{Value, json};

use super::super::avro_plan::{Out, Plan};
use super::{Cx, EncodingError};
use crate::doc_schema::{DocKind, DocSchema, PromotedDoc, is_field_name};

/// Misfits written as their text (design 5.3 policy `string`).
const METRIC_UNFIT: &str = "deltaforge_sensing_documents_unfit_total";

/// The envelope schema `schema_json` with each of `docs`' columns typed, or
/// `None` when none of them is a `string` JSON column of the schema (or its
/// document has no typed form): the plain schema is used.
pub(super) fn with_documents(
    schema_json: &str,
    docs: &[(String, Arc<PromotedDoc>)],
) -> Result<Option<String>, EncodingError> {
    if docs.is_empty() {
        return Ok(None);
    }
    let mut envelope: Value = serde_json::from_str(schema_json)
        .map_err(|e| EncodingError::Avro(format!("envelope schema: {e}")))?;
    let mut changed = false;
    let Some(fields) = envelope["fields"].as_array_mut() else {
        return Ok(None);
    };
    for image in fields
        .iter_mut()
        .filter(|f| matches!(f["name"].as_str(), Some("before" | "after")))
    {
        let image_name = image["name"].as_str().unwrap_or("").to_string();
        // `["null", <Value record>]`
        let Some(record) = image["type"].as_array_mut().and_then(|u| {
            u.iter_mut().find(|t| t["type"].as_str() == Some("record"))
        }) else {
            continue;
        };
        // A column's records take their own namespace under the row
        // image's: no two columns (or row images) share a record name.
        let image_ns = record["namespace"]
            .as_str()
            .map(str::to_string)
            .unwrap_or(image_name);
        let Some(columns) = record["fields"].as_array_mut() else {
            continue;
        };
        for column in columns {
            let Some(name) = column["name"].as_str().map(str::to_string) else {
                continue;
            };
            let Some((_, doc)) = docs.iter().find(|(c, _)| *c == name) else {
                continue;
            };
            let nullable_string = column["type"] == json!(["null", "string"]);
            if !(column["type"] == json!("string") || nullable_string) {
                continue;
            }
            if !is_field_name(&name) {
                continue;
            }
            let ns = format!("{image_ns}.{name}");
            let Some(typed) = typed(&doc.schema, &ns) else {
                continue;
            };
            column["type"] = json!(["null", typed, "string"]);
            column["default"] = Value::Null;
            changed = true;
        }
    }
    if !changed {
        return Ok(None);
    }
    serde_json::to_string(&envelope)
        .map(Some)
        .map_err(|e| EncodingError::Avro(format!("typed schema: {e}")))
}

/// The typed (non-string) Avro form of a document, or `None` when it is a
/// string anyway (a string, `json`, or an object whose field names are not
/// Avro names).
fn typed(doc: &DocSchema, ns: &str) -> Option<Value> {
    let mut next = 0;
    match base(doc, ns, &mut next) {
        Value::String(s) if s == "string" => None,
        t => Some(t),
    }
}

/// The Avro type of `doc` without its nullability. Its records are
/// `Doc`, `Doc_1`, `Doc_2`, ... in field order, in namespace `ns` (the
/// column's): a name never depends on field names, so two records never
/// share one.
fn base(doc: &DocSchema, ns: &str, next: &mut u32) -> Value {
    match &doc.kind {
        DocKind::Object { fields }
            if fields.keys().all(|f| is_field_name(f)) =>
        {
            let own = match *next {
                0 => "Doc".to_string(),
                n => format!("Doc_{n}"),
            };
            *next += 1;
            let fields: Vec<Value> = fields
                .iter()
                .map(|(f, fd)| {
                    let t = base(&fd.schema, ns, next);
                    if fd.required && !fd.schema.nullable {
                        json!({"name": f, "type": t})
                    } else {
                        json!({"name": f, "type": ["null", t], "default": null})
                    }
                })
                .collect();
            json!({"type": "record", "name": own, "namespace": ns, "fields": fields})
        }
        DocKind::Array { items } => {
            let t = base(items, ns, next);
            let t = if items.nullable {
                json!(["null", t])
            } else {
                t
            };
            json!({"type": "array", "items": t})
        }
        DocKind::Boolean => json!("boolean"),
        DocKind::Integer => json!("long"),
        DocKind::Number => json!("double"),
        DocKind::Object { .. } | DocKind::String | DocKind::Json => {
            json!("string")
        }
    }
}

/// A JSON column's text as the record branch of its typed union: parsed and
/// checked against the column's promoted document first, so a misfit falls
/// to the union's `string` branch.
pub(super) fn convert_document<O: Out>(
    text: &str,
    plan: &Plan,
    cx: &Cx<'_>,
    out: &mut O,
) -> Result<(), EncodingError> {
    let refuse = |reason: &'static str| {
        EncodingError::Conversion(super::super::ConversionFailure {
            column: cx.path(),
            source_type: "json".into(),
            target_type: "Avro typed document".into(),
            reason,
        })
    };
    let Some(doc) = cx.doc() else {
        return Err(refuse("a column without a promoted document"));
    };
    let unfit = |reason| {
        metrics::counter!(METRIC_UNFIT).increment(1);
        refuse(reason)
    };
    // A number the parsed value does not hold exactly (an integer past 64
    // bits, a decimal past double precision) would be written rounded, and
    // two different documents would give the same output: such a document
    // keeps its exact text.
    if has_inexact_number(text) {
        return Err(unfit("a number beyond 64-bit precision"));
    }
    // serde_json's `float_roundtrip` (workspace feature) parses each
    // decimal to the same double as the check above.
    let value: Value =
        serde_json::from_str(text).map_err(|_| unfit("not valid JSON"))?;
    if doc.schema.check(&value).is_err() {
        return Err(unfit("the document does not fit its promoted schema"));
    }
    convert_json(&value, &doc.schema, plan, cx, out)
}

/// Whether JSON `text` holds a number literal that its parsed value does
/// not hold exactly: an integer literal (no fraction or exponent) outside
/// the 64-bit signed and unsigned ranges, or any other literal whose double
/// is not the same decimal value (`0.1` and `1e2` are exact; a twentieth
/// significant digit, `1e400` and `1e-400` are not).
fn has_inexact_number(text: &str) -> bool {
    let b = text.as_bytes();
    let (mut i, mut in_string) = (0, false);
    while i < b.len() {
        let c = b[i];
        if in_string {
            match c {
                b'\\' => i += 1,
                b'"' => in_string = false,
                _ => {}
            }
            i += 1;
            continue;
        }
        if c == b'"' {
            in_string = true;
            i += 1;
            continue;
        }
        if c == b'-' || c.is_ascii_digit() {
            let start = i;
            i += 1;
            while i < b.len()
                && (b[i].is_ascii_digit()
                    || matches!(b[i], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
                i += 1;
            }
            let token = &text[start..i];
            let exact = if token.contains(['.', 'e', 'E']) {
                exact_decimal(token)
            } else {
                token.parse::<i64>().is_ok() || token.parse::<u64>().is_ok()
            };
            if !exact {
                return true;
            }
            continue;
        }
        i += 1;
    }
    false
}

/// Whether decimal literal `token` parses to a finite double of the same
/// decimal value (the double's shortest form names the same number).
fn exact_decimal(token: &str) -> bool {
    match token.parse::<f64>() {
        Ok(x) if x.is_finite() => {
            decimal_value(token) == decimal_value(&format!("{x:e}"))
        }
        _ => false,
    }
}

/// The value of a decimal literal as (negative, significant digits,
/// exponent) with the digits stripped of leading and trailing zeros, so
/// equal values give equal triples (every zero is `(false, "", 0)`).
/// `None` for text that is not a decimal literal.
fn decimal_value(token: &str) -> Option<(bool, String, i64)> {
    let (negative, rest) = match token.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, token),
    };
    let (mantissa, exp) = match rest.find(['e', 'E']) {
        Some(at) => (&rest[..at], rest[at + 1..].parse::<i64>().ok()?),
        None => (rest, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    if int.is_empty() && frac.is_empty() {
        return None;
    }
    if !int.bytes().chain(frac.bytes()).all(|c| c.is_ascii_digit()) {
        return None;
    }
    let all = format!("{int}{frac}");
    let lead = all.len() - all.trim_start_matches('0').len();
    let digits = all.trim_matches('0');
    if digits.is_empty() {
        return Some((false, String::new(), 0));
    }
    // value = 0.<digits> x 10^point
    let point = exp
        .checked_add(int.len() as i64)?
        .checked_sub(lead as i64)?;
    Some((negative, digits.to_string(), point))
}

/// A checked JSON value as `plan`, the typed form of `doc`: walked
/// together, so a `json` node is always its JSON text (a string keeps its
/// quotes: `"1"` and `1` differ).
fn convert_json<O: Out>(
    v: &Value,
    doc: &DocSchema,
    plan: &Plan,
    cx: &Cx<'_>,
    out: &mut O,
) -> Result<(), EncodingError> {
    let mismatch = || {
        EncodingError::Conversion(super::super::ConversionFailure {
            column: cx.path(),
            source_type: "json".into(),
            target_type: format!("Avro {}", plan.kind()),
            reason: "the document value does not fit its typed field",
        })
    };
    match plan {
        Plan::Ref(inner) => return convert_json(v, doc, inner, cx, out),
        // An optional or nullable field: null, or its type.
        Plan::Union(variants) => {
            let null = variants.iter().position(|p| matches!(p, Plan::Null));
            let (i, p) = match v {
                Value::Null => (null.ok_or_else(mismatch)?, &Plan::Null),
                _ => variants
                    .iter()
                    .enumerate()
                    .find(|(_, p)| !matches!(p, Plan::Null))
                    .ok_or_else(mismatch)?,
            };
            out.union_branch(i as u32);
            if matches!(p, Plan::Null) {
                out.null();
                return Ok(());
            }
            return convert_json(v, doc, p, cx, out);
        }
        _ => {}
    }
    match (&doc.kind, plan, v) {
        (DocKind::Boolean, Plan::Boolean, Value::Bool(b)) => out.boolean(*b),
        (DocKind::Integer, Plan::Long, Value::Number(n)) => {
            out.long(n.as_i64().ok_or_else(mismatch)?)
        }
        (DocKind::Number, Plan::Double, Value::Number(n)) => {
            out.double(n.as_f64().ok_or_else(mismatch)?)
        }
        (DocKind::String, Plan::String, Value::String(s)) => out.string(s),
        // JSON text: a `json` node, or an object whose field names are not
        // Avro names.
        (DocKind::Json | DocKind::Object { .. }, Plan::String, v) => {
            out.string(&v.to_string())
        }
        (DocKind::Array { items }, Plan::Array(item), Value::Array(values)) => {
            let icx = cx.item();
            out.array_begin(values.len());
            for value in values {
                convert_json(value, items, item, &icx, out)?;
            }
            out.array_end();
        }
        (DocKind::Object { fields }, Plan::Record(r), Value::Object(map)) => {
            out.record_begin(r.fields.len());
            for f in r.fields.iter() {
                let fd = fields.get(f.name.as_ref()).ok_or_else(mismatch)?;
                let fcx = cx.field(&f.name, None);
                out.field(&f.name);
                convert_json(
                    map.get(f.name.as_ref()).unwrap_or(&Value::Null),
                    &fd.schema,
                    &f.plan,
                    &fcx,
                    out,
                )?;
            }
            out.record_end();
        }
        _ => return Err(mismatch()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(v: Value) -> Arc<PromotedDoc> {
        let schema: DocSchema = serde_json::from_value(v).unwrap();
        Arc::new(PromotedDoc {
            sequence: 1,
            fingerprint: schema.fingerprint(),
            schema,
        })
    }

    fn envelope(column_type: Value) -> String {
        json!({"type": "record", "name": "Envelope", "fields": [
            {"name": "before", "type": ["null", {"type": "record", "name": "BeforeValue",
                "namespace": "n.before",
                "fields": [{"name": "id", "type": "long"}, {"name": "attrs", "type": column_type.clone()}]}]},
            {"name": "after", "type": ["null", {"type": "record", "name": "AfterValue",
                "namespace": "n.after",
                "fields": [{"name": "id", "type": "long"}, {"name": "attrs", "type": column_type}]}]},
            {"name": "op", "type": "string"}
        ]})
        .to_string()
    }

    /// A JSON column with a promoted object becomes the union of null, its
    /// record and its text, in both row images; other columns are as they
    /// were.
    #[test]
    fn a_promoted_column_becomes_a_typed_union() {
        let d = doc(json!({"type": "object", "fields": {
            "size": {"type": "integer", "required": true},
            "tags": {"type": "array", "items": {"type": "string"}},
            "note": {"type": "string", "nullable": true}
        }}));
        let typed = with_documents(
            &envelope(json!(["null", "string"])),
            &[("attrs".into(), d)],
        )
        .unwrap()
        .expect("typed");
        let v: Value = serde_json::from_str(&typed).unwrap();
        for image in [0, 1] {
            let cols = &v["fields"][image]["type"][1]["fields"];
            assert_eq!(cols[0]["type"], "long");
            let t = &cols[1]["type"];
            assert_eq!(t[0], "null");
            assert_eq!(t[1]["name"], "Doc");
            assert!(t[1]["namespace"].as_str().unwrap().ends_with(".attrs"));
            assert_eq!(t[2], "string");
            let f = &t[1]["fields"];
            assert_eq!(f[0]["name"], "note");
            assert_eq!(f[0]["type"], json!(["null", "string"]));
            assert_eq!(f[1]["name"], "size");
            assert_eq!(f[1]["type"], "long");
        }
        apache_avro::Schema::parse_str(&typed).expect("a valid Avro schema");
    }

    /// Nested records are numbered, never named after field paths: `a_b`
    /// and `a.b` cannot give one name twice.
    #[test]
    fn nested_record_names_never_collide() {
        let d = doc(json!({"type": "object", "fields": {
            "a": {"type": "object", "fields": {"b": {"type": "object", "fields": {
                "x": {"type": "integer"}}}}},
            "a_b": {"type": "object", "fields": {"y": {"type": "integer"}}}
        }}));
        let typed = with_documents(
            &envelope(json!(["null", "string"])),
            &[("attrs".into(), d)],
        )
        .unwrap()
        .expect("typed");
        apache_avro::Schema::parse_str(&typed).expect("unique record names");
        assert!(typed.contains("\"Doc_3\""), "{typed}");
    }

    /// serde_json parses a decimal to the same double as `str::parse`, so
    /// the exactness check judges the value that is written.
    #[test]
    fn the_json_parser_rounds_as_the_check_does() {
        for t in [
            "0.10000000000000003",
            "0.10000000000000005",
            "0.12345678901234567891",
            "2.2250738585072011e-308",
            "4.9406564584124654e-324",
            "1.7976931348623157e308",
            "9007199254740993.0",
            "123456789012345678901234567890.5",
        ] {
            let via_json: f64 = serde_json::from_str(t).unwrap();
            assert_eq!(
                via_json.to_bits(),
                t.parse::<f64>().unwrap().to_bits(),
                "{t}"
            );
        }
    }

    /// An integer literal past 64 bits and a decimal its double does not
    /// name exactly count; numbers inside strings do not.
    #[test]
    fn inexact_numbers_are_found_outside_strings_only() {
        assert!(has_inexact_number(r#"{"a": 18446744073709551616}"#));
        assert!(has_inexact_number(r#"[-9223372036854775809]"#));
        assert!(!has_inexact_number(r#"{"a": 18446744073709551615}"#));
        assert!(!has_inexact_number(r#"[-9223372036854775808]"#));
        assert!(!has_inexact_number(r#"{"a": "18446744073709551616"}"#));
        assert!(!has_inexact_number(r#"{"a": "0.12345678901234567891"}"#));
        assert!(!has_inexact_number(r#"{"a\"1": 2}"#));
        // Decimals: exact when the double is the same decimal value.
        for exact in [
            "0.1",
            "1.5",
            "-2.25",
            "1e2",
            "1E+2",
            "100.000",
            "0.0",
            "-0.0",
            "0e10",
            "5e-324",
            "1.7976931348623157e308",
            "9007199254740992.0",
            "0.30000000000000004",
            "1.0e-7",
            "0.10000000000000003",
            "0.10000000000000005",
        ] {
            assert!(!has_inexact_number(exact), "{exact}");
        }
        for inexact in [
            "0.12345678901234567891",
            "0.12345678901234567892",
            "9007199254740993.0",
            "9007199254740993e0",
            "1e400",
            "-1e400",
            "1e-400",
            "2e-324",
            "0.1000000000000000000001",
            "1.7976931348623159e308",
        ] {
            assert!(has_inexact_number(inexact), "{inexact}");
            assert!(has_inexact_number(&format!("{{\"a\": [{inexact}]}}")));
        }
    }

    /// Two columns whose names differ by a suffix never share a record
    /// name: each column's records have their own namespace.
    #[test]
    fn two_columns_never_share_a_record_name() {
        let nested = || {
            doc(json!({"type": "object", "fields": {
                "o": {"type": "object", "fields": {"x": {"type": "integer"}}}}}))
        };
        let plain = json!({"type": "record", "name": "Envelope", "fields": [
            {"name": "after", "type": ["null", {"type": "record", "name": "AfterValue",
                "namespace": "n.after", "fields": [
                    {"name": "attrs", "type": ["null", "string"]},
                    {"name": "attrs_1", "type": ["null", "string"]}]}]}]})
        .to_string();
        let typed = with_documents(
            &plain,
            &[("attrs".into(), nested()), ("attrs_1".into(), nested())],
        )
        .unwrap()
        .unwrap();
        apache_avro::Schema::parse_str(&typed).expect("unique names");
    }

    /// No typed form (a string, `json`, field names that are not Avro
    /// names) or a column that is not a string keeps the plain schema.
    #[test]
    fn what_has_no_typed_form_stays_as_it_was() {
        let plain = envelope(json!(["null", "string"]));
        for d in [
            json!({"type": "json"}),
            json!({"type": "string"}),
            json!({"type": "object", "fields": {"first-name": {"type": "string"}}}),
        ] {
            assert_eq!(
                with_documents(&plain, &[("attrs".into(), doc(d))]).unwrap(),
                None
            );
        }
        let obj =
            doc(json!({"type": "object", "fields": {"a": {"type": "string"}}}));
        assert_eq!(
            with_documents(&envelope(json!("long")), &[("attrs".into(), obj)])
                .unwrap(),
            None
        );
    }
}
