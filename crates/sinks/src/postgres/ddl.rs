//! Target tables: the name from the template, creation from the source
//! table, and the check of an existing table against the source version.
//!
//! A table the sink created carries an ownership marker (its comment,
//! `deltaforge:<pipeline>/<sink>`). An existing table without the marker is
//! taken only when it is empty (then the marker is set); one with another
//! marker, or with rows, is refused: the sink never writes into a table that
//! something else owns.

use deltaforge_core::SourceInfo;

use super::apply::{TableDef, quote_ident};

/// The target schema and table of a source table, from the template
/// (`${db}`, `${schema}`, `${table}`). `${schema}` is the source schema of a
/// PostgreSQL source and the database of a MySQL source.
pub(crate) fn target_name(
    template: &str,
    source: &SourceInfo,
) -> Result<(String, String), String> {
    let schema = source.schema.clone().unwrap_or_else(|| source.db.clone());
    let name = template
        .replace("${db}", &source.db)
        .replace("${schema}", &schema)
        .replace("${table}", &source.table);
    let (s, t) = match name.split_once('.') {
        Some((s, t)) => (s.to_string(), t.to_string()),
        None => ("public".to_string(), name),
    };
    for part in [&s, &t] {
        if part.is_empty() || part.len() > 63 {
            return Err(format!(
                "the target name {s}.{t} (from table template {template:?}) \
                 needs parts of 1 to 63 bytes"
            ));
        }
    }
    Ok((s, t))
}

/// The key table of a resync of target table `schema.name`, quoted:
/// `<name>__df_resync`, or a digest name when that is longer than 63 bytes.
pub(crate) fn resync_table(schema: &str, name: &str) -> String {
    let full = format!("{name}__df_resync");
    let table = if full.len() <= 63 {
        full
    } else {
        use sha2::{Digest, Sha256};
        let digest = hex::encode(&Sha256::digest(name.as_bytes())[..8]);
        format!("df_resync_{digest}")
    };
    format!("{}.{}", quote_ident(schema), quote_ident(&table))
}

/// Whether `comment` is the resync key table marker of the sink with
/// ownership marker `marker`.
pub(crate) fn is_resync_marker(comment: Option<&str>, marker: &str) -> bool {
    comment == Some(resync_marker(marker).as_str())
}

/// The comment of a resync key table of the sink with ownership marker
/// `marker`: its own prefix, so it is never an ownership marker of any
/// sink (a sink named `a resync` does not own sink `a`'s key tables).
pub(crate) fn resync_marker(marker: &str) -> String {
    let ids = marker.strip_prefix(MARKER_PREFIX).unwrap_or(marker);
    format!("deltaforge-resync:{ids}")
}

const MARKER_PREFIX: &str = "deltaforge:";

/// An id in a marker: `%` and `/` escaped, so a marker reads back as one
/// `(pipeline, sink)` only (`p/q` + `s` is not `p` + `q/s`). An id
/// without them is written as it is.
fn marker_id(id: &str) -> String {
    id.replace('%', "%25").replace('/', "%2F")
}

/// The ownership marker of `(pipeline, sink)`.
pub(crate) fn marker(pipeline: &str, sink: &str) -> String {
    format!("{MARKER_PREFIX}{}/{}", marker_id(pipeline), marker_id(sink))
}

/// `'text'` with quotes doubled (standard_conforming_strings is on by
/// default since PostgreSQL 9.1; the sink sets it for its session).
pub(crate) fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `CREATE SCHEMA IF NOT EXISTS`, `CREATE TABLE` and the marker comment.
pub(crate) fn create_table_sql(
    def: &TableDef,
    schema: &str,
    marker: &str,
) -> String {
    let cols: Vec<String> = def
        .columns
        .iter()
        .map(|(n, t)| format!("{} {t}", quote_ident(n)))
        .collect();
    let key: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
    let key = if key.is_empty() {
        String::new() // a keyless table (`keyless_full_row`)
    } else {
        format!(", PRIMARY KEY ({})", key.join(", "))
    };
    format!(
        "CREATE SCHEMA IF NOT EXISTS {}; CREATE TABLE {} ({}{key}); \
         COMMENT ON TABLE {} IS {}",
        quote_ident(schema),
        def.target,
        cols.join(", "),
        def.target,
        quote_literal(marker)
    )
}

/// An existing target table as the catalog shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Existing {
    /// Column name and type (`format_type` text), in table order.
    pub columns: Vec<(String, String)>,
    pub key: Vec<String>,
    pub comment: Option<String>,
}

/// The catalog query of one table: columns with types, the primary key and
/// the comment.
pub(crate) const EXISTING_SQL: &str = "\
    SELECT a.attname, format_type(a.atttypid, a.atttypmod), \
           coalesce(a.attnum = ANY (i.indkey), false), \
           obj_description(c.oid, 'pg_class') \
    FROM pg_class c \
    JOIN pg_namespace n ON n.oid = c.relnamespace \
    JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped \
    LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisprimary \
    WHERE n.nspname = $1 AND c.relname = $2 AND c.relkind IN ('r', 'p') \
    ORDER BY a.attnum";

/// Why an existing table cannot take the source version as it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Mismatch {
    /// Another owner's marker, or rows without a marker.
    NotOwned { comment: Option<String> },
    /// The columns or key differ: the schema change to apply (Part C) or
    /// to refuse.
    Differs {
        missing: Vec<String>,
        extra: Vec<String>,
        retyped: Vec<(String, String, String)>,
        key_changed: bool,
    },
    /// A schema change the sink does not apply (or that failed).
    Refused {
        class: &'static str,
        columns: Vec<String>,
        message: String,
    },
}

/// Normalizes a type name for comparison (`format_type` writes, for
/// example, `timestamp(3) with time zone` for `timestamptz(3)`).
pub(crate) fn normal_type(t: &str) -> String {
    let mut t = t.trim().to_ascii_lowercase();
    let mut dims = String::new();
    while let Some(stripped) = t.strip_suffix("[]") {
        dims.push_str("[]");
        t = stripped.trim_end().to_string();
    }
    // `name(args) rest` -> base `name rest`, args `(args)`.
    let (base, args) = match (t.find('('), t.find(')')) {
        (Some(i), Some(e)) if e > i => (
            format!("{}{}", &t[..i], &t[e + 1..]),
            t[i..=e].replace(' ', ""),
        ),
        _ => (t.clone(), String::new()),
    };
    let base = match base
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .as_str()
    {
        "timestamptz" | "timestamp with time zone" => "timestamptz".to_string(),
        "timestamp" | "timestamp without time zone" => "timestamp".to_string(),
        "time" | "time without time zone" => "time".to_string(),
        "timetz" | "time with time zone" => "timetz".to_string(),
        "int2" => "smallint".to_string(),
        "int4" | "int" => "integer".to_string(),
        "int8" => "bigint".to_string(),
        "float4" => "real".to_string(),
        "float8" => "double precision".to_string(),
        "bool" => "boolean".to_string(),
        "varbit" => "bit varying".to_string(),
        other => other.to_string(),
    };
    format!("{base}{args}{dims}")
}

/// Compares an existing table with `def` and its owner marker.
pub(crate) fn compare(
    def: &TableDef,
    existing: &Existing,
    marker: &str,
    has_rows: bool,
) -> Result<(), Mismatch> {
    match existing.comment.as_deref() {
        Some(c) if c == marker => {}
        None if !has_rows => {}
        other => {
            return Err(Mismatch::NotOwned {
                comment: other.map(str::to_string),
            });
        }
    }
    let have: std::collections::HashMap<&str, &str> = existing
        .columns
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    let want: std::collections::HashMap<&str, &str> = def
        .columns
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    let missing: Vec<String> = def
        .columns
        .iter()
        .filter(|(n, _)| !have.contains_key(n.as_str()))
        .map(|(n, _)| n.clone())
        .collect();
    let extra: Vec<String> = existing
        .columns
        .iter()
        .filter(|(n, _)| !want.contains_key(n.as_str()))
        .map(|(n, _)| n.clone())
        .collect();
    let retyped: Vec<(String, String, String)> = def
        .columns
        .iter()
        .filter_map(|(n, t)| {
            let h = have.get(n.as_str())?;
            (normal_type(h) != normal_type(t))
                .then(|| (n.clone(), h.to_string(), t.clone()))
        })
        .collect();
    let mut k1 = existing.key.clone();
    let mut k2 = def.key.clone();
    k1.sort();
    k2.sort();
    let key_changed = k1 != k2;
    if missing.is_empty()
        && extra.is_empty()
        && retyped.is_empty()
        && !key_changed
    {
        Ok(())
    } else {
        Err(Mismatch::Differs {
            missing,
            extra,
            retyped,
            key_changed,
        })
    }
}

/// The precision of a temporal type name (`timestamp(3)`), 6 without one.
fn time_precision(t: &str) -> Option<u32> {
    let n = normal_type(t);
    let base = n.split('(').next().unwrap_or("");
    if !matches!(base, "timestamp" | "timestamptz" | "time" | "timetz") {
        return None;
    }
    Some(
        n.split_once('(')
            .and_then(|(_, r)| r.trim_end_matches(')').parse().ok())
            .unwrap_or(6),
    )
}

/// Whether every value of type `old` converts to `new` without a change
/// (a widening): integers to wider integers or `numeric`, `real` to
/// `double precision`, more fractional digits of a time type, a longer bit
/// string, and exact text forms (integers, `numeric`, `uuid`, `date`,
/// `boolean`) to `text`.
pub(crate) fn widens(old: &str, new: &str) -> bool {
    let (o, n) = (normal_type(old), normal_type(new));
    if o == n {
        return true;
    }
    let rank = |t: &str| match t {
        "smallint" => Some(1),
        "integer" => Some(2),
        "bigint" => Some(3),
        "numeric(20,0)" => Some(4),
        "numeric" => Some(5),
        _ => None,
    };
    if let (Some(a), Some(b)) = (rank(&o), rank(&n)) {
        return a < b;
    }
    if o == "real" && n == "double precision" {
        return true;
    }
    if n == "text"
        && (rank(&o).is_some()
            || o.starts_with("numeric")
            || matches!(o.as_str(), "uuid" | "date" | "boolean"))
    {
        return true;
    }
    if let (Some(a), Some(b)) = (time_precision(&o), time_precision(&n)) {
        let base = |t: &str| t.split('(').next().unwrap_or("").to_string();
        return base(&o) == base(&n) && a <= b;
    }
    let bits = |t: &str| {
        t.strip_prefix("bit varying(")
            .and_then(|r| r.trim_end_matches(')').parse::<u32>().ok())
    };
    if let (Some(a), Some(b)) = (bits(&o), bits(&n)) {
        return a <= b;
    }
    false
}

/// A source default the target can give existing rows exactly: none (the
/// rows are NULL at the source too), `NULL`, or a constant literal (a
/// number, a quoted string, `true`/`false`), as text.
pub(crate) fn constant_default(
    default: Option<&str>,
) -> Option<Option<String>> {
    let Some(d) = default.map(str::trim) else {
        return Some(None);
    };
    // A PostgreSQL default carries a cast: `'abc'::text`, `5::bigint`.
    let d = match d.find("::") {
        Some(i) if !d[..i].contains('(') => &d[..i],
        _ => d,
    };
    let d = d.trim().trim_start_matches('(').trim_end_matches(')');
    if d.eq_ignore_ascii_case("null") {
        return Some(None);
    }
    if d.eq_ignore_ascii_case("true") || d.eq_ignore_ascii_case("false") {
        return Some(Some(d.to_ascii_lowercase()));
    }
    if d.parse::<f64>().is_ok()
        && d.chars().all(|c| c.is_ascii_digit() || "+-.eE".contains(c))
    {
        return Some(Some(d.to_string()));
    }
    if d.len() >= 2 && d.starts_with('\'') && d.ends_with('\'') {
        let inner = &d[1..d.len() - 1];
        // A doubled quote is one quote; a lone quote means an expression.
        if inner.replace("''", "").contains('\'') {
            return None;
        }
        return Some(Some(inner.replace("''", "'")));
    }
    None
}

/// A schema change the sink does not apply, with what the operator does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Refused {
    /// `possible_rename`, `unknown_default` or `type_change_not_exact`.
    pub class: &'static str,
    /// The columns of the change.
    pub columns: Vec<String>,
    pub change: String,
    pub action: String,
}

/// A key change of a table whose key types are fixed
/// ([`TableDef::fixed_key_types`]: a MongoDB collection) that has rows: a
/// shard key refine or reshard adds or removes a key column, and the sink
/// cannot know the rows' values of the new key.
pub(crate) fn key_change_refused(
    def: &TableDef,
    has_rows: bool,
    key_changed: bool,
) -> Option<Refused> {
    if !(def.fixed_key_types && has_rows && key_changed) {
        return None;
    }
    Some(Refused {
        class: "key_changed",
        columns: def.key.clone(),
        change: format!(
            "the key columns changed to {:?} (a shard key refine or reshard) \
             on a target table that has rows",
            def.key
        ),
        action:
            "resync the collection (a table job with resync) into an empty \
                 or new target table, then resume"
                .into(),
    })
}

/// A type change of a key column of a table whose key types are fixed
/// ([`TableDef::fixed_key_types`]), refused even when it widens.
pub(crate) fn key_type_refused(
    def: &TableDef,
    retyped: &[(String, String, String)],
) -> Option<Refused> {
    if !def.fixed_key_types {
        return None;
    }
    let (col, old, new) =
        retyped.iter().find(|(c, _, _)| def.key.contains(c))?;
    Some(Refused {
        class: "key_type_changed",
        columns: vec![col.clone()],
        change: format!(
            "key column {col} changed from {old} to {new}: the source has keys \
             of another type, and in the target they could merge with existing \
             keys"
        ),
        action: "make every key of the collection one type at the source, or \
                 send the collection to a new target table (start under a new \
                 sink or table name), then resync"
            .into(),
    })
}

/// The statements that change `existing` into `def`, or why that cannot be
/// exact. `defaults` are the source's default expressions of the columns.
pub(crate) fn plan_changes(
    def: &TableDef,
    existing: &Existing,
    has_rows: bool,
    defaults: &std::collections::BTreeMap<String, Option<String>>,
    key_constraint: Option<&str>,
) -> Result<Vec<String>, Refused> {
    let Err(Mismatch::Differs {
        missing,
        extra,
        retyped,
        key_changed,
    }) = compare_shape(def, existing)
    else {
        return Ok(Vec::new());
    };
    if let Some(r) = key_change_refused(def, has_rows, key_changed) {
        return Err(r);
    }
    if has_rows && !missing.is_empty() && !extra.is_empty() {
        return Err(Refused {
            class: "possible_rename",
            columns: extra.iter().chain(&missing).cloned().collect(),
            change: format!(
                "columns {extra:?} disappeared and {missing:?} appeared in one \
                 schema version (it can be a rename)"
            ),
            action: "rename or change the target columns to match the source \
                     (for example ALTER TABLE ... RENAME COLUMN), then resume"
                .into(),
        });
    }
    let mut out = Vec::new();
    for col in &extra {
        out.push(format!(
            "ALTER TABLE {} DROP COLUMN {}",
            def.target,
            quote_ident(col)
        ));
    }
    for col in &missing {
        let ty = &def
            .columns
            .iter()
            .find(|(n, _)| n == col)
            .expect("in def")
            .1;
        // A column without default information has an unknown default
        // (never taken as "none").
        let known = defaults.get(col);
        let default = known.and_then(|d| d.as_deref());
        let constant = if known.is_some() {
            constant_default(default)
        } else {
            None
        };
        match (has_rows, constant) {
            (false, _) | (true, Some(None)) => out.push(format!(
                "ALTER TABLE {} ADD COLUMN {} {ty}",
                def.target,
                quote_ident(col)
            )),
            (true, Some(Some(v))) => {
                // Existing rows get the constant; new rows get their values.
                out.push(format!(
                    "ALTER TABLE {} ADD COLUMN {} {ty} DEFAULT {}::text::{ty}",
                    def.target,
                    quote_ident(col),
                    quote_literal(&v)
                ));
                out.push(format!(
                    "ALTER TABLE {} ALTER COLUMN {} DROP DEFAULT",
                    def.target,
                    quote_ident(col)
                ));
            }
            (true, None) => {
                return Err(Refused {
                    class: "unknown_default",
                    columns: vec![col.clone()],
                    change: format!(
                        "column {col} was added with the default {}, whose \
                         value in the existing rows is not known",
                        match known {
                            Some(d) =>
                                format!("{:?}", d.as_deref().unwrap_or("NULL")),
                            None => "the sink could not read".to_string(),
                        }
                    ),
                    action: format!(
                        "add column {col} to the target table with the values \
                         the source rows have, then resume"
                    ),
                });
            }
        }
    }
    if let Some(r) = key_type_refused(def, &retyped) {
        return Err(r);
    }
    for (col, old, new) in &retyped {
        if !widens(old, new) {
            return Err(Refused {
                class: "type_change_not_exact",
                columns: vec![col.clone()],
                change: format!(
                    "column {col} changed from {old} to {new}, which can change \
                     values"
                ),
                action: format!(
                    "change column {col} in the target to {new} with the \
                     conversion the source used, then resume"
                ),
            });
        }
        out.push(format!(
            "ALTER TABLE {} ALTER COLUMN {} TYPE {new} USING {}::{new}",
            def.target,
            quote_ident(col),
            quote_ident(col)
        ));
    }
    if key_changed {
        if let Some(name) = key_constraint {
            out.push(format!(
                "ALTER TABLE {} DROP CONSTRAINT {}",
                def.target,
                quote_ident(name)
            ));
        }
        let key: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
        out.push(format!(
            "ALTER TABLE {} ADD PRIMARY KEY ({})",
            def.target,
            key.join(", ")
        ));
    }
    Ok(out)
}

/// The column and key comparison only (the marker is checked elsewhere).
fn compare_shape(def: &TableDef, existing: &Existing) -> Result<(), Mismatch> {
    let mut e = existing.clone();
    e.comment = Some(String::new());
    compare(def, &e, "", true)
}

/// The name of a table's primary key constraint.
pub(crate) const KEY_CONSTRAINT_SQL: &str = "\
    SELECT con.conname FROM pg_constraint con \
    JOIN pg_class c ON c.oid = con.conrelid \
    JOIN pg_namespace n ON n.oid = c.relnamespace \
    WHERE n.nspname = $1 AND c.relname = $2 AND con.contype = 'p'";

#[cfg(test)]
mod tests {
    use super::*;

    /// Markers are one-to-one with `(pipeline, sink)` and a resync key
    /// table's marker is never an ownership marker.
    #[test]
    fn markers_never_collide() {
        assert_eq!(marker("p", "a"), "deltaforge:p/a");
        assert_ne!(marker("p/q", "s"), marker("p", "q/s"));
        assert_ne!(marker("p", "a/b"), marker("p", "a%2Fb"));
        assert_ne!(marker("p", "a resync"), resync_marker(&marker("p", "a")));
        assert_eq!(resync_marker(&marker("p", "a")), "deltaforge-resync:p/a");
        for (pl, sk) in
            [("p", "a"), ("p", "a resync"), ("x/y", "z"), ("%", "/")]
        {
            let r = resync_marker(&marker(pl, sk));
            assert!(!r.starts_with(MARKER_PREFIX), "{r}");
            assert!(is_resync_marker(Some(&r), &marker(pl, sk)));
            assert!(!is_resync_marker(Some(&marker(pl, sk)), &marker(pl, sk)));
        }
    }

    fn src(db: &str, schema: Option<&str>, table: &str) -> SourceInfo {
        SourceInfo {
            version: "1".into(),
            connector: "postgres".into(),
            name: "p".into(),
            ts_ms: 0,
            db: db.into(),
            schema: schema.map(str::to_string),
            table: table.into(),
            snapshot: None,
            position: Default::default(),
        }
    }

    #[test]
    fn the_template_names_the_target_table() {
        assert_eq!(
            target_name("${schema}.${table}", &src("shop", Some("sales"), "o"))
                .unwrap(),
            ("sales".into(), "o".into())
        );
        // A MySQL source has no schema: `${schema}` is its database.
        assert_eq!(
            target_name("${schema}.${table}", &src("shop", None, "o")).unwrap(),
            ("shop".into(), "o".into())
        );
        assert_eq!(
            target_name("mirror.${db}_${table}", &src("shop", None, "o"))
                .unwrap(),
            ("mirror".into(), "shop_o".into())
        );
        assert!(
            target_name("${table}", &src("d", None, &"x".repeat(64))).is_err()
        );
    }

    fn def() -> TableDef {
        TableDef {
            target: "\"s\".\"t\"".into(),
            columns: vec![
                ("id".into(), "bigint".into()),
                ("at".into(), "timestamptz(3)".into()),
            ],
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        }
    }

    fn existing(comment: Option<&str>) -> Existing {
        Existing {
            columns: vec![
                ("id".into(), "bigint".into()),
                ("at".into(), "timestamp(3) with time zone".into()),
            ],
            key: vec!["id".into()],
            comment: comment.map(str::to_string),
        }
    }

    #[test]
    fn a_table_the_sink_owns_matches_its_source_version() {
        let m = marker("p", "s");
        assert_eq!(compare(&def(), &existing(Some(&m)), &m, true), Ok(()));
        // An empty table without a marker is taken.
        assert_eq!(compare(&def(), &existing(None), &m, false), Ok(()));
    }

    #[test]
    fn a_table_of_another_owner_or_with_rows_is_refused() {
        let m = marker("p", "s");
        assert!(matches!(
            compare(&def(), &existing(None), &m, true),
            Err(Mismatch::NotOwned { .. })
        ));
        assert!(matches!(
            compare(&def(), &existing(Some("deltaforge:q/s")), &m, false),
            Err(Mismatch::NotOwned { .. })
        ));
    }

    #[test]
    fn a_changed_column_is_reported_by_kind() {
        let m = marker("p", "s");
        let mut e = existing(Some(&m));
        e.columns[1] = ("old".into(), "text".into());
        let Err(Mismatch::Differs {
            missing,
            extra,
            retyped,
            key_changed,
        }) = compare(&def(), &e, &m, true)
        else {
            panic!("expected a difference");
        };
        assert_eq!(missing, vec!["at".to_string()]);
        assert_eq!(extra, vec!["old".to_string()]);
        assert!(retyped.is_empty());
        assert!(!key_changed);
    }

    #[test]
    fn type_names_compare_by_meaning() {
        assert_eq!(
            normal_type("timestamp(6) with time zone"),
            normal_type("timestamptz(6)")
        );
        assert_eq!(normal_type("int8"), normal_type("bigint"));
        assert_eq!(normal_type("integer[]"), normal_type("int4[]"));
        assert_ne!(normal_type("numeric(20,0)"), normal_type("numeric"));
    }

    fn src_def(cols: &[(&str, &str)], key: &[&str]) -> TableDef {
        TableDef {
            target: "\"s\".\"t\"".into(),
            columns: cols
                .iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect(),
            key: key.iter().map(|k| k.to_string()).collect(),
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        }
    }

    fn table(cols: &[(&str, &str)], key: &[&str]) -> Existing {
        Existing {
            columns: cols
                .iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect(),
            key: key.iter().map(|k| k.to_string()).collect(),
            comment: Some("deltaforge:p/s".into()),
        }
    }

    fn no_defaults() -> std::collections::BTreeMap<String, Option<String>> {
        Default::default()
    }

    #[test]
    fn a_key_change_of_a_fixed_key_table_with_rows_is_refused() {
        // A reshard from (region, _id) to (_id): a key column goes away.
        let mut def =
            src_def(&[("_id", "bigint"), ("document", "jsonb")], &["_id"]);
        def.fixed_key_types = true;
        let e = table(
            &[
                ("region", "bigint"),
                ("_id", "bigint"),
                ("document", "jsonb"),
            ],
            &["region", "_id"],
        );
        let r = plan_changes(&def, &e, true, &no_defaults(), Some("t_pkey"))
            .unwrap_err();
        assert_eq!(r.class, "key_changed");
        assert!(r.action.contains("resync"), "{}", r.action);
        // An empty target takes the new key.
        assert!(
            plan_changes(&def, &e, false, &no_defaults(), Some("t_pkey"))
                .is_ok()
        );
    }

    #[test]
    fn a_key_type_change_of_a_fixed_key_table_is_refused() {
        // A MongoDB collection: integer keys, then a string key. Text holds
        // every integer, but integer 5 and string "5" would become one row.
        let mut def =
            src_def(&[("_id", "text"), ("document", "jsonb")], &["_id"]);
        def.fixed_key_types = true;
        let e = table(&[("_id", "bigint"), ("document", "jsonb")], &["_id"]);
        let r = plan_changes(&def, &e, true, &no_defaults(), None).unwrap_err();
        assert_eq!(r.class, "key_type_changed");
        assert_eq!(r.columns, ["_id"]);
        // Other sources keep the widening.
        def.fixed_key_types = false;
        assert!(plan_changes(&def, &e, true, &no_defaults(), None).is_ok());
    }

    #[test]
    fn an_added_column_without_default_or_with_a_constant_is_applied() {
        let def = src_def(&[("id", "bigint"), ("n", "integer")], &["id"]);
        let e = table(&[("id", "bigint")], &["id"]);
        let mut none = no_defaults();
        none.insert("n".into(), None);
        let plan = plan_changes(&def, &e, true, &none, None).unwrap();
        assert_eq!(
            plan,
            vec!["ALTER TABLE \"s\".\"t\" ADD COLUMN \"n\" integer"]
        );
        // No default information at all is unknown, never "no default".
        assert!(plan_changes(&def, &e, true, &no_defaults(), None).is_err());
        let mut d = no_defaults();
        d.insert("n".into(), Some("5".into()));
        let plan = plan_changes(&def, &e, true, &d, None).unwrap();
        assert_eq!(plan.len(), 2);
        assert!(
            plan[0].ends_with("DEFAULT '5'::text::integer"),
            "{}",
            plan[0]
        );
        assert!(plan[1].ends_with("DROP DEFAULT"), "{}", plan[1]);
    }

    #[test]
    fn an_added_column_with_an_unknown_default_on_rows_is_refused() {
        let def = src_def(&[("id", "bigint"), ("at", "timestamptz")], &["id"]);
        let e = table(&[("id", "bigint")], &["id"]);
        let mut d = no_defaults();
        d.insert("at".into(), Some("CURRENT_TIMESTAMP".into()));
        let err = plan_changes(&def, &e, true, &d, None).unwrap_err();
        assert!(err.change.contains("not known"), "{err:?}");
        // An empty table takes it.
        assert!(plan_changes(&def, &e, false, &d, None).is_ok());
    }

    #[test]
    fn a_drop_and_an_add_together_on_rows_may_be_a_rename() {
        let def = src_def(&[("id", "bigint"), ("new", "text")], &["id"]);
        let e = table(&[("id", "bigint"), ("old", "text")], &["id"]);
        let err =
            plan_changes(&def, &e, true, &no_defaults(), None).unwrap_err();
        assert!(err.change.contains("rename"), "{err:?}");
        let plan = plan_changes(&def, &e, false, &no_defaults(), None).unwrap();
        assert_eq!(plan.len(), 2);
    }

    #[test]
    fn only_widening_type_changes_are_applied() {
        let def = src_def(&[("id", "bigint"), ("v", "bigint")], &["id"]);
        let e = table(&[("id", "bigint"), ("v", "integer")], &["id"]);
        let plan = plan_changes(&def, &e, true, &no_defaults(), None).unwrap();
        assert_eq!(
            plan,
            vec![
                "ALTER TABLE \"s\".\"t\" ALTER COLUMN \"v\" TYPE bigint USING \"v\"::bigint"
            ]
        );
        let narrow = src_def(&[("id", "bigint"), ("v", "smallint")], &["id"]);
        assert!(plan_changes(&narrow, &e, true, &no_defaults(), None).is_err());
        assert!(widens("timestamp(3) without time zone", "timestamp(6)"));
        assert!(!widens("timestamp(6)", "timestamp(3)"));
        assert!(widens("integer", "text"));
        assert!(!widens("double precision", "text"));
        assert!(widens("bit varying(3)", "bit varying(8)"));
    }

    #[test]
    fn a_key_change_replaces_the_primary_key() {
        let def = src_def(&[("id", "bigint"), ("k", "text")], &["id", "k"]);
        let e = table(&[("id", "bigint"), ("k", "text")], &["id"]);
        let plan = plan_changes(&def, &e, true, &no_defaults(), Some("t_pkey"))
            .unwrap();
        assert_eq!(
            plan,
            vec![
                "ALTER TABLE \"s\".\"t\" DROP CONSTRAINT \"t_pkey\"",
                "ALTER TABLE \"s\".\"t\" ADD PRIMARY KEY (\"id\", \"k\")",
            ]
        );
    }

    #[test]
    fn source_defaults_are_constants_or_unknown() {
        assert_eq!(constant_default(None), Some(None));
        assert_eq!(constant_default(Some("NULL")), Some(None));
        assert_eq!(constant_default(Some("42")), Some(Some("42".into())));
        assert_eq!(
            constant_default(Some("'it''s'::text")),
            Some(Some("it's".into()))
        );
        assert_eq!(constant_default(Some("now()")), None);
        assert_eq!(constant_default(Some("CURRENT_TIMESTAMP")), None);
        assert_eq!(constant_default(Some("nextval('s'::regclass)")), None);
    }
}
