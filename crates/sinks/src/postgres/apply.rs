//! A batch as ordered statements.
//!
//! Each event becomes one or two steps (an update that changes the key is
//! a delete of the old key and an upsert of the new row). Consecutive steps
//! of one table, one kind and one column set, with no key twice, form a run;
//! each run is one multi-row statement; runs execute in source order. So the
//! target passes only through states the source had: nothing is merged or
//! skipped, and a secondary unique key or a foreign key sees the source's
//! order.

use std::collections::HashSet;

use deltaforge_core::canonical::{CanonicalRow, CanonicalValue};

use super::types::{Unmappable, ValueOpts, value_text_with};

/// A value of a column the target cannot hold.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ValueRefused {
    pub table: String,
    pub column: String,
    pub target_type: String,
    pub why: String,
}

impl std::fmt::Display for ValueRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} column {} ({}): {}",
            self.table, self.column, self.target_type, self.why
        )
    }
}

pub(crate) fn refused(
    def: &TableDef,
    column: &str,
    why: Unmappable,
) -> ValueRefused {
    let target_type = def
        .columns
        .iter()
        .find(|(n, _)| n == column)
        .map(|(_, t)| t.clone())
        .unwrap_or_default();
    ValueRefused {
        table: def.target.clone(),
        column: column.to_string(),
        target_type,
        why: why.0,
    }
}

/// The most parameters one statement takes (PostgreSQL allows 65,535).
pub(crate) const MAX_PARAMS: usize = 32_767;

/// A target table as the sink writes it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TableDef {
    /// `"schema"."table"`, quoted.
    pub target: String,
    /// Column name and target type, in source order.
    pub columns: Vec<(String, String)>,
    /// Primary key column names (a subset of `columns`); empty for a
    /// keyless table taken with `full_row`.
    pub key: Vec<String>,
    /// A keyless table (sink option `keyless_full_row`): an update or
    /// delete changes one row whose old values all match.
    pub full_row: bool,
    /// The source's default expression of each column (from its catalog),
    /// for a column added to a table that has rows.
    pub defaults: std::collections::BTreeMap<String, Option<String>>,
    /// The key column types may not change (a MongoDB collection: a key
    /// value's type is part of its identity, so a widened key column would
    /// merge different keys).
    pub fixed_key_types: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    /// Insert, or update every column of an existing row.
    Upsert,
    /// Insert into a keyless table.
    Insert,
    /// Change one row of a keyless table whose old values all match `old`.
    RowUpdate,
    /// Delete one row of a keyless table whose values all match.
    RowDelete,
    /// Update the present columns of an existing row (the row has
    /// unchanged values); the row must exist.
    Update,
    Delete,
    Truncate,
}

/// One step: a change of one row (or a whole table for `Truncate`).
#[derive(Debug, Clone)]
pub(crate) struct Step<'a> {
    pub table: usize,
    pub kind: Kind,
    /// The row: the after image (upsert, update) or the before image
    /// (delete); none for truncate.
    pub row: Option<&'a CanonicalRow>,
    /// The old row of a keyless update (`RowUpdate`).
    pub old: Option<&'a CanonicalRow>,
}

/// A statement: SQL text and its text parameters (`None` = NULL).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Statement {
    pub sql: String,
    pub params: Vec<Option<String>>,
    /// For `Update`: the rows the statement must change.
    pub expect_rows: Option<u64>,
}

/// A PostgreSQL identifier, always double-quoted.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn key_text(
    def: &TableDef,
    row: &CanonicalRow,
) -> Result<Vec<Option<String>>, ValueRefused> {
    def.key
        .iter()
        .map(|k| match row.get(k) {
            Some(CanonicalValue::Unchanged) | None => Err(refused(
                def,
                k,
                Unmappable(
                    "the key column has no value in the row image".into(),
                ),
            )),
            // A key value is never changed, also not by the value options.
            Some(v) => value_text_with(v, ValueOpts::default())
                .map_err(|e| refused(def, k, e)),
        })
        .collect()
}

/// The columns a step writes.
pub(crate) fn column_set(def: &TableDef, step: &Step<'_>) -> Vec<usize> {
    let Some(row) = step.row else {
        return Vec::new();
    };
    match step.kind {
        Kind::Update | Kind::RowUpdate => (0..def.columns.len())
            .filter(|&i| {
                !matches!(
                    row.get(&def.columns[i].0),
                    Some(CanonicalValue::Unchanged) | None
                )
            })
            .collect(),
        Kind::Delete => def
            .key
            .iter()
            .filter_map(|k| def.columns.iter().position(|(c, _)| c == k))
            .collect(),
        _ => (0..def.columns.len()).collect(),
    }
}

/// The steps cut into runs (ranges of `steps`), in order.
pub(crate) fn runs(
    defs: &[TableDef],
    steps: &[Step<'_>],
) -> Result<Vec<std::ops::Range<usize>>, ValueRefused> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut keys: HashSet<Vec<Option<String>>> = HashSet::new();
    let mut cols: Vec<usize> = Vec::new();
    for (i, step) in steps.iter().enumerate() {
        let def = &defs[step.table];
        let this_cols = column_set(def, step);
        let key = match step.row {
            Some(row) if !def.full_row => Some(key_text(def, row)?),
            _ => None,
        };
        let params = (i - start + 1) * this_cols.len().max(1);
        let joins = i > start && {
            let prev = &steps[start];
            prev.table == step.table
                && prev.kind == step.kind
                && !matches!(
                    step.kind,
                    Kind::Truncate | Kind::RowUpdate | Kind::RowDelete
                )
                && cols == this_cols
                && key.as_ref().is_none_or(|k| !keys.contains(k))
                && params <= MAX_PARAMS
        };
        if i > start && !joins {
            out.push(start..i);
            start = i;
            keys.clear();
        }
        cols = this_cols;
        if let Some(k) = key {
            keys.insert(k);
        }
    }
    if start < steps.len() {
        out.push(start..steps.len());
    }
    Ok(out)
}

/// The statement of one change of a keyless table: the one row whose
/// values all match the old row (`IS NOT DISTINCT FROM`, so NULLs match)
/// is updated or deleted; the statement must change exactly one row.
/// Identical rows are interchangeable, so changing any one of them is
/// exact.
fn row_statement(
    def: &TableDef,
    step: &Step<'_>,
    opts: ValueOpts,
) -> Result<Statement, ValueRefused> {
    let mut params: Vec<Option<String>> = Vec::new();
    let push = |params: &mut Vec<Option<String>>,
                row: &CanonicalRow,
                col: &str,
                ty: &str,
                opts: ValueOpts|
     -> Result<String, ValueRefused> {
        let v = row.get(col).unwrap_or(&CanonicalValue::Null);
        params
            .push(value_text_with(v, opts).map_err(|e| refused(def, col, e))?);
        Ok(param(params.len(), ty))
    };
    let (set, old) = match step.kind {
        Kind::RowUpdate => (step.row, step.old),
        _ => (None, step.row),
    };
    let old = old.expect("a keyless change has its old row");
    let mut assignments = Vec::new();
    if let Some(new) = set {
        for &c in &column_set(def, step) {
            let (name, ty) = &def.columns[c];
            let slot = push(&mut params, new, name, ty, opts)?;
            assignments.push(format!("{}={slot}", quote_ident(name)));
        }
    }
    let mut matches = Vec::new();
    for (name, ty) in &def.columns {
        // The old row is matched as the source sent it.
        let slot = push(&mut params, old, name, ty, ValueOpts::default())?;
        matches
            .push(format!("{} IS NOT DISTINCT FROM {slot}", quote_ident(name)));
    }
    let one = format!(
        "ctid = (SELECT ctid FROM {} WHERE {} LIMIT 1)",
        def.target,
        matches.join(" AND ")
    );
    let sql = match set {
        Some(_) => format!(
            "UPDATE {} SET {} WHERE {one}",
            def.target,
            assignments.join(",")
        ),
        None => format!("DELETE FROM {} WHERE {one}", def.target),
    };
    Ok(Statement {
        sql,
        params,
        expect_rows: Some(1),
    })
}

/// `INSERT INTO <keys> (<key>) VALUES ... ON CONFLICT DO NOTHING` of the
/// keys of `rows` (a resync's key table).
pub(crate) fn key_insert(
    def: &TableDef,
    keys: &str,
    rows: &[&CanonicalRow],
) -> Result<Statement, ValueRefused> {
    let types: Vec<&str> = def
        .key
        .iter()
        .map(|k| {
            def.columns
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, t)| t.as_str())
                .unwrap_or("text")
        })
        .collect();
    let mut params = Vec::new();
    let mut tuples = Vec::with_capacity(rows.len());
    for row in rows {
        let mut slots = Vec::with_capacity(def.key.len());
        for (v, ty) in key_text(def, row)?.into_iter().zip(&types) {
            params.push(v);
            slots.push(param(params.len(), ty));
        }
        tuples.push(format!("({})", slots.join(",")));
    }
    let cols: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
    Ok(Statement {
        sql: format!(
            "INSERT INTO {keys} ({}) VALUES {} ON CONFLICT DO NOTHING",
            cols.join(","),
            tuples.join(",")
        ),
        params,
        expect_rows: None,
    })
}

/// `$n::text::type`
fn param(n: usize, pg_type: &str) -> String {
    format!("${n}::text::{pg_type}")
}

/// The statement of one run.
pub(crate) fn statement(
    def: &TableDef,
    steps: &[Step<'_>],
    opts: ValueOpts,
) -> Result<Statement, ValueRefused> {
    let first = &steps[0];
    if matches!(first.kind, Kind::RowUpdate | Kind::RowDelete) {
        return row_statement(def, first, opts);
    }
    let cols = column_set(def, first);
    let mut params: Vec<Option<String>> = Vec::new();
    let mut rows = Vec::with_capacity(steps.len());
    for step in steps {
        let Some(row) = step.row else { break };
        let mut slots = Vec::with_capacity(cols.len());
        for &c in &cols {
            let (name, ty) = &def.columns[c];
            let v = row.get(name).unwrap_or(&CanonicalValue::Null);
            let opts = if def.key.contains(name) {
                ValueOpts::default()
            } else {
                opts
            };
            params.push(
                value_text_with(v, opts).map_err(|e| refused(def, name, e))?,
            );
            slots.push(param(params.len(), ty));
        }
        rows.push(format!("({})", slots.join(",")));
    }
    let names = |idx: &[usize]| {
        idx.iter()
            .map(|&c| quote_ident(&def.columns[c].0))
            .collect::<Vec<_>>()
            .join(",")
    };
    let key_cols = def
        .key
        .iter()
        .map(|k| quote_ident(k))
        .collect::<Vec<_>>()
        .join(",");
    let sql = match first.kind {
        Kind::Truncate => format!("TRUNCATE TABLE {}", def.target),
        Kind::Insert => format!(
            "INSERT INTO {} ({}) VALUES {}",
            def.target,
            names(&cols),
            rows.join(",")
        ),
        Kind::RowUpdate | Kind::RowDelete => unreachable!("one row statement"),
        Kind::Upsert => {
            let set: Vec<String> = cols
                .iter()
                .map(|&c| &def.columns[c].0)
                .filter(|n| !def.key.contains(n))
                .map(|n| format!("{0}=EXCLUDED.{0}", quote_ident(n)))
                .collect();
            let action = if set.is_empty() {
                "DO NOTHING".to_string()
            } else {
                format!("DO UPDATE SET {}", set.join(","))
            };
            format!(
                "INSERT INTO {} ({}) VALUES {} ON CONFLICT ({key_cols}) {action}",
                def.target,
                names(&cols),
                rows.join(",")
            )
        }
        Kind::Update => {
            let set: Vec<String> = cols
                .iter()
                .map(|&c| &def.columns[c].0)
                .filter(|n| !def.key.contains(n))
                .map(|n| format!("{0}=v.{0}", quote_ident(n)))
                .collect();
            let on: Vec<String> = def
                .key
                .iter()
                .map(|k| format!("t.{0}=v.{0}", quote_ident(k)))
                .collect();
            if set.is_empty() {
                // Only the key is present: the row must exist, nothing
                // changes.
                format!(
                    "SELECT 1 FROM {} t JOIN (VALUES {}) v ({}) ON {}",
                    def.target,
                    rows.join(","),
                    names(&cols),
                    on.join(" AND ")
                )
            } else {
                format!(
                    "UPDATE {} t SET {} FROM (VALUES {}) v ({}) WHERE {}",
                    def.target,
                    set.join(","),
                    rows.join(","),
                    names(&cols),
                    on.join(" AND ")
                )
            }
        }
        Kind::Delete => format!(
            "DELETE FROM {} WHERE ({key_cols}) IN (VALUES {})",
            def.target,
            rows.join(",")
        ),
    };
    Ok(Statement {
        sql,
        params,
        expect_rows: (first.kind == Kind::Update).then_some(steps.len() as u64),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::fixture;

    fn def(name: &str) -> TableDef {
        TableDef {
            target: format!("\"public\".\"{name}\""),
            columns: vec![
                ("id".into(), "bigint".into()),
                ("email".into(), "text".into()),
            ],
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        }
    }

    fn row(id: i64, email: &str) -> CanonicalRow {
        fixture::row(serde_json::json!({ "id": id, "email": email }))
    }

    fn up<'a>(table: usize, r: &'a CanonicalRow) -> Step<'a> {
        Step {
            table,
            kind: Kind::Upsert,
            row: Some(r),
            old: None,
        }
    }

    #[test]
    fn rows_of_one_table_form_one_run() {
        let (a, b, c) = (row(1, "a"), row(2, "b"), row(3, "c"));
        let defs = [def("t")];
        let steps = [up(0, &a), up(0, &b), up(0, &c)];
        assert_eq!(runs(&defs, &steps).unwrap(), vec![0..3]);
    }

    #[test]
    fn a_repeated_key_a_new_kind_or_a_new_table_cuts_the_run() {
        let (a1, b, a2) = (row(1, "x"), row(2, "y"), row(1, "z"));
        let defs = [def("t"), def("u")];
        // The second change of key 1 starts a new run (source order).
        let steps = [up(0, &a1), up(0, &b), up(0, &a2)];
        assert_eq!(runs(&defs, &steps).unwrap(), vec![0..2, 2..3]);
        let del = Step {
            table: 0,
            kind: Kind::Delete,
            row: Some(&b),
            old: None,
        };
        let steps = [up(0, &a1), del.clone(), up(0, &a2)];
        assert_eq!(runs(&defs, &steps).unwrap(), vec![0..1, 1..2, 2..3]);
        let steps = [up(0, &a1), up(1, &b)];
        assert_eq!(runs(&defs, &steps).unwrap(), vec![0..1, 1..2]);
    }

    /// A unique email moves from row 1 to row 2 in one transaction: the
    /// two changes stay in source order in separate statements.
    #[test]
    fn a_moved_unique_value_keeps_the_source_order() {
        let (free, take) = (row(1, "other"), row(2, "shared"));
        let defs = [def("t")];
        let steps = [up(0, &free), up(0, &take)];
        let r = runs(&defs, &steps).unwrap();
        assert_eq!(r, vec![0..2]);
        let s = statement(&defs[0], &steps[r[0].clone()], ValueOpts::default())
            .unwrap();
        // One statement holds both rows in source order.
        assert_eq!(
            s.params,
            vec![
                Some("1".into()),
                Some("other".into()),
                Some("2".into()),
                Some("shared".into())
            ]
        );
    }

    #[test]
    fn an_upsert_statement_casts_every_parameter() {
        let a = row(7, "q");
        let s =
            statement(&def("t"), &[up(0, &a)], ValueOpts::default()).unwrap();
        assert_eq!(
            s.sql,
            "INSERT INTO \"public\".\"t\" (\"id\",\"email\") VALUES \
             ($1::text::bigint,$2::text::text) ON CONFLICT (\"id\") DO \
             UPDATE SET \"email\"=EXCLUDED.\"email\""
        );
        assert_eq!(s.expect_rows, None);
    }

    #[test]
    fn an_unchanged_value_is_left_out_and_the_row_must_exist() {
        let mut r = row(7, "q");
        r.set("email", CanonicalValue::Unchanged);
        let step = Step {
            table: 0,
            kind: Kind::Update,
            row: Some(&r),
            old: None,
        };
        let s = statement(&def("t"), &[step], ValueOpts::default()).unwrap();
        assert!(s.sql.starts_with("SELECT 1 FROM"), "{}", s.sql);
        assert_eq!(s.params, vec![Some("7".into())]);
        assert_eq!(s.expect_rows, Some(1));
    }

    #[test]
    fn a_delete_matches_the_key() {
        let a = row(7, "q");
        let step = Step {
            table: 0,
            kind: Kind::Delete,
            row: Some(&a),
            old: None,
        };
        let s = statement(&def("t"), &[step], ValueOpts::default()).unwrap();
        assert_eq!(
            s.sql,
            "DELETE FROM \"public\".\"t\" WHERE (\"id\") IN (VALUES \
             ($1::text::bigint))"
        );
    }

    #[test]
    fn identifiers_are_quoted() {
        assert_eq!(quote_ident("we\"ird"), "\"we\"\"ird\"");
    }
}
