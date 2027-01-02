//! Target tables on MySQL and MariaDB: creation (outside the batch
//! transaction: DDL commits by itself), the catalog, and the comparison of
//! an existing table with the source version.

use super::sql::{Flavor, quote_ident};
use crate::postgres::apply::TableDef;
use crate::postgres::ddl::{Existing, Mismatch};

/// `'text'` with quotes and backslashes escaped.
pub(crate) fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))
}

/// The collation of the tables the sink creates: binary and without
/// padding, so text keys compare as the source's values do (`A` and `a`,
/// `a` and `a `, are different keys).
pub(crate) fn exact_collation_of(flavor: Flavor) -> &'static str {
    match flavor {
        Flavor::Mysql => "utf8mb4_0900_bin",
        Flavor::Mariadb => "utf8mb4_nopad_bin",
    }
}

/// Whether collation `c` compares text exactly (binary, no padding): any
/// other merges source keys that differ in case, accents or trailing
/// spaces.
pub(crate) fn is_exact_collation(c: &str) -> bool {
    let c = c.to_ascii_lowercase();
    c == "binary" || c.ends_with("_0900_bin") || c.ends_with("_nopad_bin")
}

/// The columns with a collation (text columns) of one table, and their
/// collations.
pub(crate) const COLLATIONS_SQL: &str = "SELECT COLUMN_NAME, COLLATION_NAME \
     FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
     AND COLLATION_NAME IS NOT NULL";

/// The default collation of one table (what `ADD COLUMN` and `MODIFY`
/// without `COLLATE` give a text column).
pub(crate) const TABLE_COLLATION_SQL: &str = "SELECT TABLE_COLLATION FROM \
     information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?";

/// Whether MySQL column type `ty` holds text (it has a collation).
pub(crate) fn is_text_type(ty: &str) -> bool {
    let t = ty.trim().to_ascii_lowercase();
    [
        "char",
        "varchar",
        "tinytext",
        "text",
        "mediumtext",
        "longtext",
        "enum",
        "set",
    ]
    .iter()
    .any(|b| {
        t.strip_prefix(b)
            .is_some_and(|r| r.is_empty() || r.starts_with(['(', ' ']))
    })
}

/// Why the key of table version `def` would compare text inexactly on the
/// existing table: a text key column (in `def`, so also one that becomes
/// part of the key, is added or is retyped) whose existing collation, or
/// the table's default collation (which an added or retyped column gets),
/// is not exact. `columns` are the existing text columns and collations.
pub(crate) fn key_collation_problem(
    def: &TableDef,
    columns: &[(String, String)],
    table_collation: Option<&str>,
) -> Option<(String, String)> {
    let text_keys: Vec<&String> = def
        .key
        .iter()
        .filter(|k| {
            def.columns.iter().any(|(n, t)| n == *k && is_text_type(t))
                || columns.iter().any(|(n, _)| n == *k)
        })
        .collect();
    for k in &text_keys {
        if let Some((_, c)) = columns.iter().find(|(n, _)| n == *k)
            && !is_exact_collation(c)
        {
            return Some(((*k).clone(), c.clone()));
        }
    }
    match table_collation {
        Some(c) if !text_keys.is_empty() && !is_exact_collation(c) => {
            Some(("(table default)".into(), c.to_string()))
        }
        _ => None,
    }
}

/// The statements that create `def` (its database first), with the marker
/// as the table comment and the exact collation of `flavor`.
pub(crate) fn create_table_sql(
    def: &TableDef,
    database: &str,
    marker: &str,
    flavor: Flavor,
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
            "CREATE TABLE {} ({}{key}) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={} COMMENT={}",
            def.target,
            cols.join(", "),
            exact_collation_of(flavor),
            quote_literal(marker)
        ),
    ]
}

/// The key table of a resync of target table `database.name`: its
/// database and name (`<name>__df_resync`, or a digest name when that is
/// longer than MySQL's 64 characters).
pub(crate) fn resync_table(database: &str, name: &str) -> (String, String) {
    let full = format!("{name}__df_resync");
    let table = if full.chars().count() <= 64 {
        full
    } else {
        use sha2::{Digest, Sha256};
        let digest = hex::encode(&Sha256::digest(name.as_bytes())[..8]);
        format!("df_resync_{digest}")
    };
    (database.to_string(), table)
}

/// The statement that creates the key table `keys` of a resync of `def`
/// (the target's key columns and types), when it is missing.
pub(crate) fn create_key_table_sql(
    def: &TableDef,
    keys: &str,
    marker: &str,
    flavor: Flavor,
) -> String {
    let cols: Vec<String> = def
        .key
        .iter()
        .map(|k| {
            let ty = def
                .columns
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, t)| t.as_str())
                .unwrap_or("text");
            format!("{} {ty} NOT NULL", quote_ident(k))
        })
        .collect();
    let key: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
    format!(
        "CREATE TABLE IF NOT EXISTS {keys} ({}, PRIMARY KEY ({})) \
         ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE={} COMMENT={}",
        cols.join(", "),
        key.join(", "),
        exact_collation_of(flavor),
        quote_literal(&crate::postgres::ddl::resync_marker(marker))
    )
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
    // Lowercase and collapse spaces outside quotes only: an ENUM or SET
    // label is case- and space-exact ('open' is not 'OPEN').
    let mut norm = String::with_capacity(t.len());
    let mut quoted = false;
    let mut space = false;
    for c in t.trim().chars() {
        if quoted {
            norm.push(c);
            if c == '\'' {
                quoted = false; // a doubled quote reopens at once
            }
        } else if c == '\'' {
            if space && !norm.is_empty() {
                norm.push(' ');
            }
            space = false;
            quoted = true;
            norm.push(c);
        } else if c.is_whitespace() {
            space = true;
        } else {
            if space && !norm.is_empty() {
                norm.push(' ');
            }
            space = false;
            norm.push(c.to_ascii_lowercase());
        }
    }
    let t = match norm.strip_prefix("integer") {
        Some(rest) => format!("int{rest}"),
        None => norm,
    };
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
    t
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

/// A MySQL type split into its base name, its arguments and its
/// `unsigned` flag (`decimal(10,2) unsigned` -> `decimal`, `10,2`, true).
pub(crate) fn parts(t: &str) -> (String, String, bool) {
    let n = normal_type(t);
    // The flags follow the arguments (never inside an ENUM label).
    let (head, args, tail) = match n.split_once('(') {
        Some((b, rest)) => match rest.rsplit_once(')') {
            Some((a, tail)) => (b, a, tail),
            None => (b, rest, ""),
        },
        None => (n.as_str(), "", ""),
    };
    let flags = |s: &str| s.split_whitespace().any(|w| w == "unsigned");
    let unsigned = flags(head) || flags(tail);
    let base = head
        .split_whitespace()
        .filter(|w| *w != "unsigned" && *w != "zerofill")
        .collect::<Vec<_>>()
        .join(" ");
    (base, args.trim().to_string(), unsigned)
}

/// Whether every value of MySQL type `old` converts to `new` without a
/// change (a widening).
pub(crate) fn widens(old: &str, new: &str) -> bool {
    if normal_type(old) == normal_type(new) {
        return true;
    }
    let (ob, oa, ou) = parts(old);
    let (nb, na, nu) = parts(new);
    let int_rank = |b: &str| match b {
        "tinyint" => Some(1),
        "smallint" => Some(2),
        "mediumint" => Some(3),
        "int" => Some(4),
        "bigint" => Some(5),
        _ => None,
    };
    let text_rank = |b: &str| match b {
        "tinytext" => Some(255u64),
        "text" => Some(65_535),
        "mediumtext" => Some(16_777_215),
        "longtext" => Some(u64::MAX),
        _ => None,
    };
    let blob_rank = |b: &str| match b {
        "tinyblob" => Some(255u64),
        "blob" => Some(65_535),
        "mediumblob" => Some(16_777_215),
        "longblob" => Some(u64::MAX),
        _ => None,
    };
    let num = |a: &str| a.parse::<u64>().ok();
    if let (Some(a), Some(b)) = (int_rank(&ob), int_rank(&nb)) {
        // Unsigned to signed needs a wider type; signed to unsigned never.
        return match (ou, nu) {
            (false, false) | (true, true) => a < b,
            (true, false) => a < b,
            (false, true) => false,
        };
    }
    match (ob.as_str(), nb.as_str()) {
        ("varchar", "varchar") | ("varbinary", "varbinary") => {
            matches!((num(&oa), num(&na)), (Some(a), Some(b)) if a <= b)
        }
        // A VARCHAR(n) of four-byte characters fits a TEXT of that size.
        ("varchar", t) if text_rank(t).is_some() => {
            num(&oa).is_some_and(|n| n * 4 <= text_rank(t).unwrap_or(0))
        }
        ("varbinary", b) if blob_rank(b).is_some() => {
            num(&oa).is_some_and(|n| n <= blob_rank(b).unwrap_or(0))
        }
        (a, b) if text_rank(a).is_some() && text_rank(b).is_some() => {
            text_rank(a) <= text_rank(b)
        }
        (a, b) if blob_rank(a).is_some() && blob_rank(b).is_some() => {
            blob_rank(a) <= blob_rank(b)
        }
        ("decimal", "decimal") => {
            let ps = |a: &str| -> Option<(u64, u64)> {
                let (p, s) = a.split_once(',').unwrap_or((a, "0"));
                Some((p.trim().parse().ok()?, s.trim().parse().ok()?))
            };
            match (ps(&oa), ps(&na)) {
                // A scale above the precision is no MySQL type: never a
                // widening (and no subtraction below zero).
                (Some((p, s)), Some((p2, s2))) if s <= p && s2 <= p2 => {
                    s2 >= s && p2 - s2 >= p - s
                }
                _ => false,
            }
        }
        ("float", "double") => true,
        ("datetime", "datetime")
        | ("time", "time")
        | ("timestamp", "timestamp") => {
            num(&oa).unwrap_or(0) <= num(&na).unwrap_or(0)
        }
        ("bit", "bit") => num(&oa).unwrap_or(1) <= num(&na).unwrap_or(1),
        // New labels only at the end keep every stored value.
        ("enum", "enum") | ("set", "set") => {
            na == oa || na.starts_with(&format!("{oa},"))
        }
        _ => false,
    }
}

/// Whether a MySQL type cannot take a literal default.
fn no_literal_default(t: &str) -> bool {
    let (b, _, _) = parts(t);
    b.ends_with("text") || b.ends_with("blob") || b == "json" || b == "geometry"
}

/// The statements that change `existing` into `def` on MySQL, or why that
/// cannot be exact. Each statement is a DDL statement (atomic on its own):
/// the plan is computed from the catalog every time, so a plan applied in
/// part before a crash continues where it stopped. `exact_anywhere` is set
/// when the plan only adds nullable columns without a default or widens
/// types: such a plan is exact also before rows of the old version in the
/// same transaction.
pub(crate) fn plan_changes(
    def: &TableDef,
    existing: &Existing,
    has_rows: bool,
) -> Result<(Vec<String>, bool), crate::postgres::ddl::Refused> {
    use crate::postgres::ddl::{Refused, constant_default};
    // The columns and key only (ownership is checked by the caller).
    let mut shape = existing.clone();
    shape.comment = Some("shape".into());
    let Err(Mismatch::Differs {
        missing,
        extra,
        retyped,
        key_changed,
    }) = compare(def, &shape, "shape", true)
    else {
        return Ok((Vec::new(), true));
    };
    if let Some(r) =
        crate::postgres::ddl::key_change_refused(def, has_rows, key_changed)
    {
        return Err(r);
    }
    if has_rows && !missing.is_empty() && !extra.is_empty() {
        return Err(Refused {
            class: "possible_rename",
            columns: extra.iter().chain(&missing).cloned().collect(),
            change: format!(
                "columns {extra:?} disappeared and {missing:?} appeared in one schema \
                 version (it can be a rename)"
            ),
            action: "rename or change the target columns to match the source \
                     (for example ALTER TABLE ... RENAME COLUMN), then resume"
                .into(),
        });
    }
    let mut out = Vec::new();
    let mut anywhere = extra.is_empty() && !key_changed;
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
        let known = def.defaults.get(col);
        let constant = known.and_then(|d| constant_default(d.as_deref()));
        let unknown = |why: String| Refused {
            class: "unknown_default",
            columns: vec![col.clone()],
            change: why,
            action: format!(
                "add column {col} to the target table with the values the source \
                 rows have, then resume"
            ),
        };
        match (has_rows, known.is_some(), constant) {
            (false, _, _) | (true, true, Some(None)) => out.push(format!(
                "ALTER TABLE {} ADD COLUMN {} {ty}",
                def.target,
                quote_ident(col)
            )),
            (true, true, Some(Some(v))) if !no_literal_default(ty) => {
                anywhere = false;
                out.push(format!(
                    "ALTER TABLE {} ADD COLUMN {} {ty} DEFAULT {}",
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
            (true, true, Some(Some(_))) => {
                return Err(unknown(format!(
                    "column {col} ({ty}) was added with a default, and a column of \
                     this type takes no default on MySQL"
                )));
            }
            _ => {
                return Err(unknown(format!(
                    "column {col} was added with a default whose value in the \
                     existing rows is not known"
                )));
            }
        }
    }
    let have: std::collections::HashMap<&str, &str> = existing
        .columns
        .iter()
        .map(|(n, t)| (n.as_str(), t.as_str()))
        .collect();
    if let Some(r) = crate::postgres::ddl::key_type_refused(def, &retyped) {
        return Err(r);
    }
    for (col, old, new) in &retyped {
        let _ = have.get(col.as_str());
        if !widens(old, new) {
            return Err(Refused {
                class: "type_change_not_exact",
                columns: vec![col.clone()],
                change: format!(
                    "column {col} changed from {old} to {new}, which can change values"
                ),
                action: format!(
                    "change column {col} in the target to {new} with the conversion \
                     the source used, then resume"
                ),
            });
        }
        out.push(format!(
            "ALTER TABLE {} MODIFY COLUMN {} {new}",
            def.target,
            quote_ident(col)
        ));
    }
    if key_changed {
        let key: Vec<String> = def.key.iter().map(|k| quote_ident(k)).collect();
        let drop = if existing.key.is_empty() {
            ""
        } else {
            "DROP PRIMARY KEY, "
        };
        out.push(format!(
            "ALTER TABLE {} {drop}ADD PRIMARY KEY ({})",
            def.target,
            key.join(", ")
        ));
    }
    Ok((out, anywhere))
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
            fixed_key_types: false,
        };
        let sql =
            create_table_sql(&def, "shop", "deltaforge:p/s", Flavor::Mysql);
        assert_eq!(sql[0], "CREATE DATABASE IF NOT EXISTS `shop`");
        assert_eq!(
            sql[1],
            "CREATE TABLE `shop`.`t` (`id` BIGINT, PRIMARY KEY (`id`)) ENGINE=InnoDB \
             DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_bin COMMENT='deltaforge:p/s'"
        );
        let maria = create_table_sql(&def, "shop", "m", Flavor::Mariadb);
        assert!(
            maria[1].contains("COLLATE=utf8mb4_nopad_bin"),
            "{}",
            maria[1]
        );
    }

    /// A text key is checked on the existing column (also a column that
    /// only now joins the key) and on the table default (added or retyped
    /// columns take it); a table without text keys is not.
    #[test]
    fn text_keys_need_exact_collations() {
        let def = |key: &[&str], cols: &[(&str, &str)]| TableDef {
            target: "`shop`.`t`".into(),
            columns: cols
                .iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect(),
            key: key.iter().map(|k| k.to_string()).collect(),
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        };
        let ci = "utf8mb4_0900_ai_ci";
        let bin = "utf8mb4_0900_bin";
        let cols = |c: &str| vec![("code".to_string(), c.to_string())];
        // An existing ci column promoted to the key.
        let promoted = def(
            &["id", "code"],
            &[("id", "BIGINT"), ("code", "VARCHAR(20)")],
        );
        assert!(
            key_collation_problem(&promoted, &cols(ci), Some(bin)).is_some()
        );
        assert!(
            key_collation_problem(&promoted, &cols(bin), Some(bin)).is_none()
        );
        // A new or retyped text key column takes the table default.
        let added = def(&["code"], &[("code", "VARCHAR(768)")]);
        assert!(key_collation_problem(&added, &[], Some(ci)).is_some());
        assert!(key_collation_problem(&added, &cols(bin), Some(ci)).is_some());
        assert!(key_collation_problem(&added, &[], Some(bin)).is_none());
        // No text key: any collation.
        let ints = def(&["id"], &[("id", "BIGINT"), ("code", "TEXT")]);
        assert!(key_collation_problem(&ints, &cols(ci), Some(ci)).is_none());
        for t in [
            "VARCHAR(1)",
            "char(3)",
            "TEXT",
            "longtext",
            "ENUM('a')",
            "set('x')",
        ] {
            assert!(is_text_type(t), "{t}");
        }
        for t in [
            "BIGINT",
            "VARBINARY(8)",
            "BINARY(16)",
            "DATETIME(6)",
            "JSON",
            "BLOB",
        ] {
            assert!(!is_text_type(t), "{t}");
        }
    }

    /// Only binary collations without padding compare keys exactly.
    #[test]
    fn only_binary_no_pad_collations_are_exact() {
        for c in [
            "utf8mb4_0900_bin",
            "utf8mb4_nopad_bin",
            "binary",
            "UTF8MB4_0900_BIN",
        ] {
            assert!(is_exact_collation(c), "{c}");
        }
        for c in [
            "utf8mb4_0900_ai_ci",
            "utf8mb4_bin",
            "utf8mb4_general_ci",
            "utf8mb4_0900_as_cs",
            "utf8mb4_uca1400_nopad_as_cs",
            "latin1_bin",
            "utf8mb4_unicode_ci",
        ] {
            assert!(!is_exact_collation(c), "{c}");
        }
    }

    #[test]
    fn a_key_change_of_a_fixed_key_table_with_rows_is_refused() {
        let mut d = def(&[("id", "BIGINT"), ("document", "JSON")]);
        d.fixed_key_types = true;
        let mut e = table(&[
            ("region", "bigint"),
            ("id", "bigint"),
            ("document", "json"),
        ]);
        e.key = vec!["region".into(), "id".into()];
        assert_eq!(
            plan_changes(&d, &e, true).unwrap_err().class,
            "key_changed"
        );
        assert!(plan_changes(&d, &e, false).is_ok());
    }

    fn def(cols: &[(&str, &str)]) -> TableDef {
        TableDef {
            target: "`s`.`t`".into(),
            columns: cols
                .iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect(),
            key: vec!["id".into()],
            full_row: false,
            defaults: Default::default(),
            fixed_key_types: false,
        }
    }

    fn table(cols: &[(&str, &str)]) -> Existing {
        Existing {
            columns: cols
                .iter()
                .map(|(n, t)| (n.to_string(), t.to_string()))
                .collect(),
            key: vec!["id".into()],
            comment: Some("m".into()),
        }
    }

    #[test]
    fn mysql_widenings_keep_every_value() {
        assert!(widens("int", "bigint"));
        assert!(widens("int unsigned", "bigint"));
        assert!(!widens("int", "int unsigned"));
        assert!(!widens("bigint", "int"));
        assert!(widens("varchar(10)", "varchar(20)"));
        assert!(widens("varchar(10)", "text"));
        assert!(!widens("varchar(20000)", "text"));
        assert!(widens("decimal(10,2)", "decimal(12,3)"));
        assert!(!widens("decimal(10,2)", "decimal(10,3)"));
        assert!(!widens("decimal(10,2)", "decimal(2,4)"));
        assert!(!widens("decimal(2,4)", "decimal(10,4)"));
        assert!(widens("decimal(4,4)", "decimal(5,4)"));
        assert!(widens("datetime(3)", "datetime(6)"));
        assert!(widens("enum('a','b')", "enum('a','b','c')"));
        assert!(!widens("enum('a','b')", "enum('b','a')"));
        assert!(widens("float", "double"));
    }

    /// ENUM and SET labels are exact (case, spaces, quotes): only the
    /// type words are normalized; a changed label is a retype, never a
    /// widening.
    #[test]
    fn enum_and_set_labels_are_exact() {
        assert_ne!(normal_type("enum('open')"), normal_type("enum('OPEN')"));
        assert_eq!(normal_type("ENUM('open')"), normal_type("enum('open')"));
        assert_ne!(normal_type("set('a  b')"), normal_type("set('a b')"));
        assert_eq!(normal_type("enum('integer')"), "enum('integer')");
        assert_eq!(normal_type("INTEGER UNSIGNED"), "int unsigned");
        assert_eq!(normal_type("enum('it''S','x y')"), "enum('it''S','x y')");
        assert!(!widens("enum('open')", "enum('OPEN')"));
        assert!(!widens("set('a')", "set('A','b')"));
        assert!(!widens("enum('a','b')", "enum('a','bc')"));
        assert!(widens("enum('a')", "enum('a','B')"));
        assert_eq!(
            parts("enum('unsigned')"),
            ("enum".into(), "'unsigned'".into(), false)
        );
        assert_eq!(
            parts("DECIMAL(10,2) UNSIGNED"),
            ("decimal".into(), "10,2".into(), true)
        );
        assert_eq!(parts("int unsigned"), ("int".into(), String::new(), true));
        let e = table(&[("id", "bigint"), ("st", "enum('OPEN')")]);
        let d = def(&[("id", "bigint"), ("st", "enum('open')")]);
        assert!(matches!(
            compare(&d, &e, "m", true),
            Err(Mismatch::Differs { retyped, .. }) if retyped.len() == 1 && retyped[0].0 == "st"
        ));
        assert!(plan_changes(&d, &e, true).is_err());
        let same = def(&[("id", "bigint"), ("st", "ENUM('OPEN')")]);
        assert!(compare(&same, &e, "m", true).is_ok());
    }

    #[test]
    fn exact_changes_are_planned_and_others_refused() {
        let e = table(&[("id", "bigint"), ("v", "int")]);
        // A nullable column without default and a widening: exact anywhere.
        let d = def(&[("id", "bigint"), ("v", "bigint"), ("n", "int")]);
        let mut d2 = d.clone();
        d2.defaults.insert("n".into(), None);
        let (plan, anywhere) = plan_changes(&d2, &e, true).unwrap();
        assert!(anywhere);
        assert_eq!(
            plan,
            vec![
                "ALTER TABLE `s`.`t` ADD COLUMN `n` int",
                "ALTER TABLE `s`.`t` MODIFY COLUMN `v` bigint",
            ]
        );
        // No default information on a table with rows: refused.
        assert!(plan_changes(&d, &e, true).is_err());
        // A constant default: existing rows get it; not exact anywhere.
        let mut d3 = d.clone();
        d3.defaults.insert("n".into(), Some("7".into()));
        let (plan, anywhere) = plan_changes(&d3, &e, true).unwrap();
        assert!(!anywhere);
        assert!(
            plan[0].ends_with("ADD COLUMN `n` int DEFAULT '7'"),
            "{plan:?}"
        );
        // A drop and an add on rows: maybe a rename.
        let r = def(&[("id", "bigint"), ("w", "int")]);
        assert_eq!(
            plan_changes(&r, &e, true).unwrap_err().class,
            "possible_rename"
        );
        // A narrowing: refused.
        let n = def(&[("id", "bigint"), ("v", "smallint")]);
        assert_eq!(
            plan_changes(&n, &e, true).unwrap_err().class,
            "type_change_not_exact"
        );
        // A TEXT column with a default on rows: refused.
        let mut t = def(&[("id", "bigint"), ("v", "int"), ("x", "text")]);
        t.defaults.insert("x".into(), Some("'a'".into()));
        assert_eq!(
            plan_changes(&t, &e, true).unwrap_err().class,
            "unknown_default"
        );
    }
}
