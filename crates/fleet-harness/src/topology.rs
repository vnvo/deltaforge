//! Fixture naming, table templates and generated SQL.
//!
//! A server holds `databases` customer databases named
//! `<prefix><5-digit index>`, each with `tables` tables `t<3-digit index>`.
//! Table `t<k>` has the same definition in every database (template `k`,
//! derived from the seed), as customer schemas are copies of one product
//! schema. Every table has the columns the verifier relies on: `id` (primary
//! key), `version` (the driver's operation sequence) and `committed_at`.

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use serde::{Deserialize, Serialize};

/// A table in the fleet (server, database and table indexes).
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
)]
pub struct TableRef {
    pub server: u16,
    pub db: u32,
    pub table: u16,
}

/// One row's logical identity: never derived from a Kafka message key.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
)]
pub struct RowKey {
    pub table: TableRef,
    pub id: u64,
}

impl RowKey {
    pub const BYTES: usize = 16;

    pub fn to_bytes(self) -> [u8; Self::BYTES] {
        let mut b = [0u8; Self::BYTES];
        b[0..2].copy_from_slice(&self.table.server.to_be_bytes());
        b[2..6].copy_from_slice(&self.table.db.to_be_bytes());
        b[6..8].copy_from_slice(&self.table.table.to_be_bytes());
        b[8..16].copy_from_slice(&self.id.to_be_bytes());
        b
    }

    pub fn from_bytes(b: &[u8]) -> Self {
        RowKey {
            table: TableRef {
                server: u16::from_be_bytes([b[0], b[1]]),
                db: u32::from_be_bytes([b[2], b[3], b[4], b[5]]),
                table: u16::from_be_bytes([b[6], b[7]]),
            },
            id: u64::from_be_bytes(b[8..16].try_into().expect("8 bytes")),
        }
    }
}

/// Names for one topology.
#[derive(Debug, Clone)]
pub struct Naming {
    pub database_prefix: String,
}

impl Naming {
    pub fn database(&self, db: u32) -> String {
        format!("{}{db:05}", self.database_prefix)
    }

    pub fn table(&self, table: u16) -> String {
        format!("t{table:03}")
    }

    /// Parse a database name back to its index (`None` if not a customer
    /// database of this topology).
    pub fn parse_database(&self, name: &str) -> Option<u32> {
        name.strip_prefix(&self.database_prefix)?.parse().ok()
    }

    pub fn parse_table(&self, name: &str) -> Option<u16> {
        name.strip_prefix('t')?.parse().ok()
    }

    /// The DeltaForge table pattern covering every customer database.
    pub fn table_pattern(&self) -> String {
        format!("{}*.*", self.database_prefix)
    }
}

/// The SQL dialect of the fleet's servers.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Dialect {
    #[default]
    Mysql,
    Postgres,
}

impl Dialect {
    /// `container.table` quoted: a MySQL database or a PostgreSQL schema.
    pub fn quote(self, container: &str, table: &str) -> String {
        match self {
            Dialect::Mysql => format!("`{container}`.`{table}`"),
            Dialect::Postgres => format!("\"{container}\".\"{table}\""),
        }
    }

    /// One quoted identifier.
    pub fn ident(self, name: &str) -> String {
        match self {
            Dialect::Mysql => format!("`{name}`"),
            Dialect::Postgres => format!("\"{name}\""),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnKind {
    Int,
    BigInt,
    Decimal,
    Double,
    Varchar,
    Text,
    Json,
    Datetime,
}

impl ColumnKind {
    const ALL: [ColumnKind; 8] = [
        ColumnKind::Int,
        ColumnKind::BigInt,
        ColumnKind::Decimal,
        ColumnKind::Double,
        ColumnKind::Varchar,
        ColumnKind::Text,
        ColumnKind::Json,
        ColumnKind::Datetime,
    ];

    fn sql(self) -> &'static str {
        match self {
            ColumnKind::Int => "INT NULL",
            ColumnKind::BigInt => "BIGINT NULL",
            ColumnKind::Decimal => "DECIMAL(14,2) NULL",
            ColumnKind::Double => "DOUBLE NULL",
            ColumnKind::Varchar => "VARCHAR(64) NULL",
            ColumnKind::Text => "TEXT NULL",
            ColumnKind::Json => "JSON NULL",
            ColumnKind::Datetime => "DATETIME(6) NULL",
        }
    }

    /// The same kind as a PostgreSQL column type.
    pub fn sql_postgres(self) -> &'static str {
        match self {
            ColumnKind::Int => "INT NULL",
            ColumnKind::BigInt => "BIGINT NULL",
            ColumnKind::Decimal => "DECIMAL(14,2) NULL",
            ColumnKind::Double => "DOUBLE PRECISION NULL",
            ColumnKind::Varchar => "VARCHAR(64) NULL",
            ColumnKind::Text => "TEXT NULL",
            ColumnKind::Json => "JSON NULL",
            ColumnKind::Datetime => "TIMESTAMP(6) NULL",
        }
    }

    /// A literal for a written row (deterministic in `n`).
    pub fn literal(self, n: u64) -> String {
        match self {
            ColumnKind::Int => format!("{}", n % 1_000_000),
            ColumnKind::BigInt => format!("{n}"),
            ColumnKind::Decimal => format!("{}.{:02}", n % 1_000_000, n % 100),
            ColumnKind::Double => format!("{}.5", n % 1_000_000),
            ColumnKind::Varchar => format!("'v{n}'"),
            ColumnKind::Text => format!("'text {n}'"),
            ColumnKind::Json => format!("'{{\"n\":{n}}}'"),
            ColumnKind::Datetime => "'2026-01-01 00:00:00.000000'".into(),
        }
    }
}

/// Table template `k`: its extra columns and secondary indexes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Template {
    pub index: u16,
    pub columns: Vec<(String, ColumnKind)>,
    pub indexed: Vec<String>,
}

impl Template {
    /// Deterministic in `(seed, index)`: 4 to 16 extra columns of mixed
    /// kinds, and up to 2 secondary indexes on indexable ones.
    pub fn generate(seed: u64, index: u16) -> Template {
        let mut rng =
            StdRng::seed_from_u64(seed ^ (u64::from(index) << 32) ^ 0x9e37);
        let n = rng.random_range(4..=16);
        let columns: Vec<(String, ColumnKind)> = (0..n)
            .map(|i| {
                let kind =
                    ColumnKind::ALL[rng.random_range(0..ColumnKind::ALL.len())];
                (format!("c{i:02}"), kind)
            })
            .collect();
        let indexable: Vec<&String> = columns
            .iter()
            .filter(|(_, k)| !matches!(k, ColumnKind::Text | ColumnKind::Json))
            .map(|(c, _)| c)
            .collect();
        let indexed = indexable
            .into_iter()
            .take(rng.random_range(0..=2))
            .cloned()
            .collect();
        Template {
            index,
            columns,
            indexed,
        }
    }

    /// `CREATE TABLE IF NOT EXISTS`, in general tablespace `tablespace`
    /// when one is given.
    pub fn create_sql(
        &self,
        database: &str,
        table: &str,
        tablespace: Option<&str>,
    ) -> String {
        let mut cols = vec![
            "`id` BIGINT NOT NULL".to_string(),
            "`version` BIGINT NOT NULL".to_string(),
            "`committed_at` DATETIME(6) NOT NULL".to_string(),
            "`payload` VARCHAR(4096) NULL".to_string(),
        ];
        cols.extend(
            self.columns
                .iter()
                .map(|(c, k)| format!("`{c}` {}", k.sql())),
        );
        cols.push("PRIMARY KEY (`id`)".into());
        cols.extend(
            self.indexed.iter().map(|c| format!("KEY `ix_{c}` (`{c}`)")),
        );
        let sql = format!(
            "CREATE TABLE IF NOT EXISTS `{database}`.`{table}` ({}) ENGINE=InnoDB",
            cols.join(", ")
        );
        match tablespace {
            Some(ts) => format!("{sql} TABLESPACE `{ts}`"),
            None => sql,
        }
    }
}

impl Template {
    /// The PostgreSQL statements for the table in `schema`, in order:
    /// `CREATE TABLE IF NOT EXISTS`, one `CREATE INDEX IF NOT EXISTS` per
    /// secondary index (named `<table>_ix_<column>`: index names are unique
    /// within a schema), and `REPLICA IDENTITY FULL`, so an update or delete
    /// carries the whole old row (its `version` included) as MySQL's row
    /// images do.
    pub fn create_sql_postgres(
        &self,
        schema: &str,
        table: &str,
    ) -> Vec<String> {
        let d = Dialect::Postgres;
        let name = d.quote(schema, table);
        let mut cols = vec![
            "\"id\" BIGINT NOT NULL".to_string(),
            "\"version\" BIGINT NOT NULL".to_string(),
            "\"committed_at\" TIMESTAMP(6) NOT NULL".to_string(),
            "\"payload\" VARCHAR(4096) NULL".to_string(),
        ];
        cols.extend(
            self.columns
                .iter()
                .map(|(c, k)| format!("{} {}", d.ident(c), k.sql_postgres())),
        );
        cols.push("PRIMARY KEY (\"id\")".into());
        let mut stmts = vec![format!(
            "CREATE TABLE IF NOT EXISTS {name} ({})",
            cols.join(", ")
        )];
        stmts.extend(self.indexed.iter().map(|c| {
            format!(
                "CREATE INDEX IF NOT EXISTS {} ON {name} ({})",
                d.ident(&format!("{table}_ix_{c}")),
                d.ident(c)
            )
        }));
        stmts.push(format!("ALTER TABLE {name} REPLICA IDENTITY FULL"));
        stmts
    }
}

/// The column a migration statement adds, and its `ALTER TABLE`.
pub fn migration_column(generation: u32, statement: u32) -> String {
    format!("m{generation:04}_{statement:02}")
}

pub fn migration_sql(database: &str, table: &str, column: &str) -> String {
    migration_sql_for(Dialect::Mysql, database, table, column)
}

pub fn migration_sql_for(
    d: Dialect,
    container: &str,
    table: &str,
    column: &str,
) -> String {
    format!(
        "ALTER TABLE {} ADD COLUMN {} INT NULL",
        d.quote(container, table),
        d.ident(column)
    )
}

/// The template a migration statement alters in each database.
pub fn migration_table(statement: u32, tables: u16) -> u16 {
    (statement % u32::from(tables)) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_keys_round_trip_and_sort_by_identity() {
        let a = RowKey {
            table: TableRef {
                server: 3,
                db: 1_999,
                table: 199,
            },
            id: 42,
        };
        assert_eq!(RowKey::from_bytes(&a.to_bytes()), a);
        let b = RowKey { id: 43, ..a };
        assert!(
            a.to_bytes() < b.to_bytes(),
            "byte order matches identity order"
        );
    }

    #[test]
    fn names_parse_back() {
        let n = Naming {
            database_prefix: "cust_".into(),
        };
        assert_eq!(n.database(7), "cust_00007");
        assert_eq!(n.parse_database("cust_00007"), Some(7));
        assert_eq!(n.parse_database("other"), None);
        assert_eq!(n.parse_table(&n.table(12)), Some(12));
        assert_eq!(n.table_pattern(), "cust_*.*");
    }

    #[test]
    fn templates_are_deterministic_and_varied() {
        let a = Template::generate(1, 5);
        assert_eq!(a, Template::generate(1, 5));
        assert_ne!(a, Template::generate(2, 5));
        let sql = a.create_sql("cust_00001", "t005", None);
        assert!(
            sql.contains("`id` BIGINT NOT NULL")
                && sql.contains("PRIMARY KEY (`id`)")
                && sql.ends_with(") ENGINE=InnoDB")
        );
        let in_ts = a.create_sql("cust_00001", "t005", Some("cust_00001_ts"));
        assert_eq!(
            in_ts,
            format!("{sql} TABLESPACE `cust_00001_ts`"),
            "the same table, in the database's tablespace"
        );
        let kinds: std::collections::HashSet<_> = (0..200)
            .flat_map(|i| {
                Template::generate(1, i).columns.into_iter().map(|(_, k)| k)
            })
            .collect();
        assert_eq!(kinds.len(), ColumnKind::ALL.len(), "every kind appears");
    }

    /// The PostgreSQL form of a template: the same columns in PostgreSQL
    /// types, secondary indexes as their own statements with names unique in
    /// the schema, and full row images so a delete carries its version.
    #[test]
    fn postgres_tables_have_their_indexes_and_full_row_images() {
        let t = (0..200)
            .map(|i| Template::generate(1, i))
            .find(|t| t.indexed.len() == 2)
            .expect("a template with two indexes");
        let stmts = t.create_sql_postgres("cust_00001", "t005");
        assert_eq!(stmts.len(), 4, "table, two indexes, replica identity");
        let create = &stmts[0];
        assert!(create.starts_with(
            "CREATE TABLE IF NOT EXISTS \"cust_00001\".\"t005\" (\"id\" BIGINT NOT NULL, \
             \"version\" BIGINT NOT NULL, \"committed_at\" TIMESTAMP(6) NOT NULL, \
             \"payload\" VARCHAR(4096) NULL"
        ));
        assert!(create.ends_with(", PRIMARY KEY (\"id\"))"));
        assert!(!create.contains('`') && !create.contains("ENGINE"));
        for (c, k) in &t.columns {
            assert!(create.contains(&format!("\"{c}\" {}", k.sql_postgres())));
        }
        for (stmt, c) in stmts[1..3].iter().zip(&t.indexed) {
            assert_eq!(
                stmt,
                &format!(
                    "CREATE INDEX IF NOT EXISTS \"t005_ix_{c}\" ON \"cust_00001\".\"t005\" (\"{c}\")"
                )
            );
        }
        assert_eq!(
            stmts[3],
            "ALTER TABLE \"cust_00001\".\"t005\" REPLICA IDENTITY FULL"
        );
        assert_eq!(ColumnKind::Double.sql_postgres(), "DOUBLE PRECISION NULL");
        assert_eq!(ColumnKind::Datetime.sql_postgres(), "TIMESTAMP(6) NULL");
        assert_eq!(
            Dialect::Postgres.quote("cust_00001", "t005"),
            "\"cust_00001\".\"t005\""
        );
        assert_eq!(
            Dialect::Mysql.quote("cust_00001", "t005"),
            "`cust_00001`.`t005`"
        );
        assert_eq!(
            migration_sql_for(
                Dialect::Postgres,
                "cust_00001",
                "t005",
                "m0001_00"
            ),
            "ALTER TABLE \"cust_00001\".\"t005\" ADD COLUMN \"m0001_00\" INT NULL"
        );
    }
}
