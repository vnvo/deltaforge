//! Statements of a batch run for a MySQL or MariaDB target, with protocol
//! values as parameters (`?`). The runs come from
//! [`crate::postgres::apply::runs`] (the same order rules).

use deltaforge_core::canonical::{
    CanonicalRow, CanonicalValue, DbValue, Decimal,
};
use mysql_async::Value;

use super::types::{decimal_fits, value};
use crate::postgres::apply::{
    Kind, Step, TableDef, ValueRefused, column_set, refused,
};

/// The server's dialect of the upsert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Flavor {
    /// MySQL 8.0.19+: `INSERT ... AS new ON DUPLICATE KEY UPDATE c = new.c`.
    Mysql,
    /// MariaDB: `... ON DUPLICATE KEY UPDATE c = VALUES(c)`.
    Mariadb,
}

/// A statement: SQL text and its parameters.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Statement {
    pub sql: String,
    pub params: Vec<Value>,
    /// The rows the statement must change (found, not only changed: the
    /// connection counts found rows).
    pub expect_rows: Option<u64>,
}

/// A MySQL identifier, always backtick-quoted.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

fn val(
    def: &TableDef,
    row: &CanonicalRow,
    col: &str,
) -> Result<Value, ValueRefused> {
    let v = row.get(col).unwrap_or(&CanonicalValue::Null);
    if let CanonicalValue::Db(DbValue::Decimal(Decimal::Finite(text))) = v
        && let Some((_, ty)) = def.columns.iter().find(|(n, _)| n == col)
    {
        decimal_fits(text, ty).map_err(|e| refused(def, col, e))?;
    }
    value(v).map_err(|e| refused(def, col, e))
}

/// The most parameters of one statement.
const MAX_PARAMS: usize = 65_535;

/// The statements that record the keys of `rows` (rows of `def`) in the
/// resync key table `keys`. A key recorded before stays (no `IGNORE`: a
/// value that does not fit is an error, never a warning).
pub(crate) fn key_inserts(
    def: &TableDef,
    keys: &str,
    rows: &[&CanonicalRow],
) -> Result<Vec<Statement>, ValueRefused> {
    let per = (MAX_PARAMS / def.key.len().max(1)).max(1);
    let cols: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
    let mut out = Vec::new();
    for chunk in rows.chunks(per) {
        let mut params = Vec::with_capacity(chunk.len() * def.key.len());
        for row in chunk {
            for k in &def.key {
                params.push(val(def, row, k)?);
            }
        }
        let tuple = format!("({})", vec!["?"; def.key.len()].join(","));
        out.push(Statement {
            sql: format!(
                "INSERT INTO {keys} ({}) VALUES {} ON DUPLICATE KEY UPDATE {k} = {k}",
                cols.join(","),
                vec![tuple; chunk.len()].join(","),
                k = cols[0],
            ),
            params,
            expect_rows: None,
        });
    }
    Ok(out)
}

/// The statements of one run (one, except an update that leaves values
/// out: one per row).
pub(crate) fn statements(
    def: &TableDef,
    steps: &[Step<'_>],
    flavor: Flavor,
) -> Result<Vec<Statement>, ValueRefused> {
    let first = &steps[0];
    let names = |idx: &[usize]| {
        idx.iter()
            .map(|&c| quote_ident(&def.columns[c].0))
            .collect::<Vec<_>>()
            .join(",")
    };
    let key_where = |params: &mut Vec<Value>,
                     row: &CanonicalRow|
     -> Result<String, ValueRefused> {
        let mut parts = Vec::new();
        for k in &def.key {
            params.push(val(def, row, k)?);
            parts.push(format!("{} = ?", quote_ident(k)));
        }
        Ok(parts.join(" AND "))
    };
    Ok(match first.kind {
        Kind::Truncate => vec![Statement {
            // TRUNCATE commits by itself; DELETE stays in the transaction.
            sql: format!("DELETE FROM {}", def.target),
            params: Vec::new(),
            expect_rows: None,
        }],
        Kind::Upsert | Kind::Insert => {
            let cols = column_set(def, first);
            let mut params = Vec::new();
            let mut tuples = Vec::with_capacity(steps.len());
            for step in steps {
                let row = step.row.expect("an insert has its row");
                for &c in &cols {
                    params.push(val(def, row, &def.columns[c].0)?);
                }
                tuples.push(format!("({})", vec!["?"; cols.len()].join(",")));
            }
            let mut sql = format!(
                "INSERT INTO {} ({}) VALUES {}",
                def.target,
                names(&cols),
                tuples.join(",")
            );
            if first.kind == Kind::Upsert {
                let set: Vec<String> = cols
                    .iter()
                    .map(|&c| &def.columns[c].0)
                    .filter(|n| !def.key.contains(n))
                    .map(|n| {
                        let q = quote_ident(n);
                        match flavor {
                            Flavor::Mysql => format!("{q} = new.{q}"),
                            Flavor::Mariadb => format!("{q} = VALUES({q})"),
                        }
                    })
                    .collect();
                // A table of key columns only: a no-op update (the new key
                // equals the stored one). Qualified: with `AS new` a bare
                // column name is ambiguous.
                let set = if set.is_empty() {
                    let q = quote_ident(&def.key[0]);
                    vec![match flavor {
                        Flavor::Mysql => format!("{q} = new.{q}"),
                        Flavor::Mariadb => format!("{q} = VALUES({q})"),
                    }]
                } else {
                    set
                };
                if flavor == Flavor::Mysql {
                    sql.push_str(" AS new");
                }
                sql.push_str(" ON DUPLICATE KEY UPDATE ");
                sql.push_str(&set.join(", "));
            }
            vec![Statement {
                sql,
                params,
                expect_rows: None,
            }]
        }
        Kind::Update => {
            let mut out = Vec::with_capacity(steps.len());
            for step in steps {
                let row = step.row.expect("an update has its row");
                let cols = column_set(def, step);
                let mut params = Vec::new();
                let set: Vec<String> = cols
                    .iter()
                    .map(|&c| &def.columns[c].0)
                    .filter(|n| !def.key.contains(n))
                    .map(|n| format!("{} = ?", quote_ident(n)))
                    .collect();
                for &c in &cols {
                    let n = &def.columns[c].0;
                    if !def.key.contains(n) {
                        params.push(val(def, row, n)?);
                    }
                }
                let wh = key_where(&mut params, row)?;
                let sql = if set.is_empty() {
                    format!("SELECT 1 FROM {} WHERE {wh}", def.target)
                } else {
                    format!(
                        "UPDATE {} SET {} WHERE {wh}",
                        def.target,
                        set.join(", ")
                    )
                };
                out.push(Statement {
                    sql,
                    params,
                    expect_rows: Some(1),
                });
            }
            out
        }
        Kind::Delete => {
            let mut params = Vec::new();
            let mut tuples = Vec::with_capacity(steps.len());
            for step in steps {
                let row = step.row.expect("a delete has its row");
                for k in &def.key {
                    params.push(val(def, row, k)?);
                }
                tuples
                    .push(format!("({})", vec!["?"; def.key.len()].join(",")));
            }
            let keys: Vec<String> =
                def.key.iter().map(|k| quote_ident(k)).collect();
            vec![Statement {
                sql: format!(
                    "DELETE FROM {} WHERE ({}) IN ({})",
                    def.target,
                    keys.join(","),
                    tuples.join(",")
                ),
                params,
                expect_rows: None,
            }]
        }
        Kind::RowUpdate | Kind::RowDelete => {
            let (set_row, old) = match first.kind {
                Kind::RowUpdate => (first.row, first.old.expect("an old row")),
                _ => (None, first.row.expect("a row")),
            };
            let mut params = Vec::new();
            let mut set = Vec::new();
            if let Some(new) = set_row {
                for &c in &column_set(def, first) {
                    let n = &def.columns[c].0;
                    params.push(val(def, new, n)?);
                    set.push(format!("{} = ?", quote_ident(n)));
                }
            }
            let mut matches = Vec::new();
            for (n, _) in &def.columns {
                params.push(val(def, old, n)?);
                matches.push(format!("{} <=> ?", quote_ident(n)));
            }
            let sql = match set_row {
                Some(_) => format!(
                    "UPDATE {} SET {} WHERE {} LIMIT 1",
                    def.target,
                    set.join(", "),
                    matches.join(" AND ")
                ),
                None => format!(
                    "DELETE FROM {} WHERE {} LIMIT 1",
                    def.target,
                    matches.join(" AND ")
                ),
            };
            vec![Statement {
                sql,
                params,
                expect_rows: Some(1),
            }]
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::canonical::fixture;

    fn def() -> TableDef {
        TableDef {
            target: "`shop`.`t`".into(),
            columns: vec![
                ("id".into(), "BIGINT".into()),
                ("email".into(), "LONGTEXT".into()),
            ],
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        }
    }

    fn step(kind: Kind, row: &CanonicalRow) -> Step<'_> {
        Step {
            table: 0,
            kind,
            row: Some(row),
            old: None,
        }
    }

    /// Two keys that differ only after the 30th fraction digit are not
    /// written into DECIMAL(65,30) (MySQL would round them into one row):
    /// the statement, the key insert and a delete's match are refused.
    #[test]
    fn keys_the_column_would_round_are_refused() {
        let d = TableDef {
            columns: vec![
                ("id".into(), "DECIMAL(65,30)".into()),
                ("email".into(), "LONGTEXT".into()),
            ],
            ..def()
        };
        let key = |tail: &str| {
            CanonicalRow::new(vec![
                (
                    "id".into(),
                    CanonicalValue::Db(DbValue::Decimal(Decimal::Finite(
                        format!("0.{}{tail}", "0".repeat(30)),
                    ))),
                ),
                ("email".into(), CanonicalValue::Null),
            ])
            .unwrap()
        };
        let (a, b) = (key("1"), key("2"));
        assert!(
            statements(&d, &[step(Kind::Upsert, &a)], Flavor::Mysql).is_err()
        );
        assert!(key_inserts(&d, "`k`", &[&a, &b]).is_err());
        assert!(
            statements(&d, &[step(Kind::Delete, &b)], Flavor::Mysql).is_err()
        );
        let fits = key("");
        assert!(
            statements(&d, &[step(Kind::Upsert, &fits)], Flavor::Mysql).is_ok()
        );
    }

    #[test]
    fn a_key_only_table_upserts_without_an_ambiguous_column() {
        let mut d = def();
        d.columns.retain(|(n, _)| n == "id");
        let r = fixture::row(serde_json::json!({"id": 1}));
        let sql = |f| {
            statements(&d, &[step(Kind::Upsert, &r)], f).unwrap()[0]
                .sql
                .clone()
        };
        assert!(
            sql(Flavor::Mysql)
                .ends_with("AS new ON DUPLICATE KEY UPDATE `id` = new.`id`"),
            "{}",
            sql(Flavor::Mysql)
        );
        assert!(
            sql(Flavor::Mariadb)
                .ends_with("ON DUPLICATE KEY UPDATE `id` = VALUES(`id`)")
        );
    }

    #[test]
    fn the_upsert_follows_the_flavor() {
        let r = fixture::row(serde_json::json!({"id": 1, "email": "a"}));
        let s = &statements(&def(), &[step(Kind::Upsert, &r)], Flavor::Mysql)
            .unwrap()[0];
        assert_eq!(
            s.sql,
            "INSERT INTO `shop`.`t` (`id`,`email`) VALUES (?,?) AS new ON DUPLICATE KEY UPDATE `email` = new.`email`"
        );
        let s = &statements(&def(), &[step(Kind::Upsert, &r)], Flavor::Mariadb)
            .unwrap()[0];
        assert!(
            s.sql
                .ends_with("ON DUPLICATE KEY UPDATE `email` = VALUES(`email`)"),
            "{}",
            s.sql
        );
        assert_eq!(s.params, vec![Value::Int(1), Value::Bytes(b"a".to_vec())]);
    }

    #[test]
    fn a_delete_matches_keys_and_a_truncate_stays_transactional() {
        let r = fixture::row(serde_json::json!({"id": 1, "email": "a"}));
        let s = &statements(&def(), &[step(Kind::Delete, &r)], Flavor::Mysql)
            .unwrap()[0];
        assert_eq!(s.sql, "DELETE FROM `shop`.`t` WHERE (`id`) IN ((?))");
        let t = Step {
            table: 0,
            kind: Kind::Truncate,
            row: None,
            old: None,
        };
        let s = &statements(&def(), &[t], Flavor::Mysql).unwrap()[0];
        assert_eq!(s.sql, "DELETE FROM `shop`.`t`");
    }

    #[test]
    fn a_keyless_change_matches_one_whole_row() {
        let old = fixture::row(serde_json::json!({"id": 1, "email": null}));
        let s =
            &statements(&def(), &[step(Kind::RowDelete, &old)], Flavor::Mysql)
                .unwrap()[0];
        assert_eq!(
            s.sql,
            "DELETE FROM `shop`.`t` WHERE `id` <=> ? AND `email` <=> ? LIMIT 1"
        );
        assert_eq!(s.expect_rows, Some(1));
    }

    #[test]
    fn identifiers_are_quoted() {
        assert_eq!(quote_ident("we`ird"), "`we``ird`");
    }
}
