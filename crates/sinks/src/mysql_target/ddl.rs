//! Target tables on MySQL and MariaDB: creation (outside the batch
//! transaction: DDL commits by itself), the catalog, and the comparison of
//! an existing table with the source version.

use super::sql::quote_ident;
use crate::postgres::apply::TableDef;
use crate::postgres::ddl::{Existing, Mismatch};

/// `'text'` with quotes and backslashes escaped.
pub(crate) fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// The statements that create `def` (its database first), with the marker
/// as the table comment.
pub(crate) fn create_table_sql(
    def: &TableDef,
    database: &str,
    marker: &str,
) -> Vec<String> {
    let cols: Vec<String> = def
        .columns
        .iter()
        .map(|(n, t)| format!("{} {t}", quote_ident(n)))
        .collect();
    let key = if def.key.is_empty() {
        String::new()
    } else {
        let k: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
        format!(", PRIMARY KEY ({})", k.join(", "))
    };
    vec![
        format!("CREATE DATABASE IF NOT EXISTS {}", quote_ident(database)),
        format!(
            "CREATE TABLE {} ({}{key}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT={}",
            def.target,
            cols.join(", "),
            quote_literal(marker)
        ),
    ]
}

/// The columns (name, `COLUMN_TYPE`, in the key) of one table.
pub(crate) const COLUMNS_SQL: &str = "SELECT COLUMN_NAME, COLUMN_TYPE, COLUMN_KEY = 'PRI' \
     FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
     ORDER BY ORDINAL_POSITION";

/// The comment of one table.
pub(crate) const COMMENT_SQL: &str = "SELECT TABLE_COMMENT FROM information_schema.TABLES \
     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

/// A type name for comparison: lower case, without the display width of an
/// integer type (`int(11)` and `int` are one type; `tinyint(1)` stays),
/// `integer` as `int`.
pub(crate) fn normal_type(t: &str) -> String {
    let t = t.trim().to_ascii_lowercase().replace("integer", "int");
    for base in ["bigint", "mediumint", "smallint", "tinyint", "int"] {
        if let Some(rest) = t.strip_prefix(base)
            && let Some(rest) = rest.strip_prefix('(')
            && let Some((width, tail)) = rest.split_once(')')
            && width.chars().all(|c| c.is_ascii_digit())
            && !(base == "tinyint" && width == "1")
        {
            return format!("{base}{tail}").trim().to_string();
        }
    }
    t.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Compares an existing table with `def` and its owner marker (an empty
/// comment counts as none).
pub(crate) fn compare(
    def: &TableDef,
    existing: &Existing,
    marker: &str,
    has_rows: bool,
) -> Result<(), Mismatch> {
    let comment = existing.comment.as_deref().filter(|c| !c.is_empty());
    match comment {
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

    #[test]
    fn integer_display_widths_do_not_count() {
        assert_eq!(
            normal_type("bigint(20) unsigned"),
            normal_type("BIGINT UNSIGNED")
        );
        assert_eq!(normal_type("int(11)"), "int");
        assert_eq!(normal_type("tinyint(1)"), "tinyint(1)");
        assert_ne!(normal_type("decimal(10,2)"), normal_type("decimal(65,30)"));
    }

    #[test]
    fn a_table_is_created_with_its_marker() {
        let def = TableDef {
            target: "`shop`.`t`".into(),
            columns: vec![("id".into(), "BIGINT".into())],
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
        };
        let sql = create_table_sql(&def, "shop", "deltaforge:p/s");
        assert_eq!(sql[0], "CREATE DATABASE IF NOT EXISTS `shop`");
        assert_eq!(
            sql[1],
            "CREATE TABLE `shop`.`t` (`id` BIGINT, PRIMARY KEY (`id`)) ENGINE=InnoDB \
             DEFAULT CHARSET=utf8mb4 COMMENT='deltaforge:p/s'"
        );
    }
}
