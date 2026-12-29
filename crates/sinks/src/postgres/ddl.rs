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

/// The ownership marker of `(pipeline, sink)`.
pub(crate) fn marker(pipeline: &str, sink: &str) -> String {
    format!("deltaforge:{pipeline}/{sink}")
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
    format!(
        "CREATE SCHEMA IF NOT EXISTS {}; CREATE TABLE {} ({}, PRIMARY KEY ({})); \
         COMMENT ON TABLE {} IS {}",
        quote_ident(schema),
        def.target,
        cols.join(", "),
        key.join(", "),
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
