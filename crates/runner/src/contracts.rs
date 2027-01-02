//! JSON data contracts (schema sensing design 5.4): a document key whose
//! promoted version is enforced. The version is the one for the event's
//! commit version (as the encoders pick it), so a replay decides the same.

use std::collections::HashMap;
use std::sync::Arc;

use deltaforge_config::{ContractEnforce, SchemaSensingConfig};
use deltaforge_core::Event;
use deltaforge_core::canonical::{CanonicalValue, DbValue};
use deltaforge_core::doc_schema::{DocumentSchemas, check_text};

/// Counter of documents that broke their contract.
pub const METRIC_VIOLATIONS: &str =
    "deltaforge_sensing_contract_violations_total";

/// A document that does not fit the promoted version of its key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Violation {
    /// `<namespace.table>:<column>`.
    pub key: String,
    pub path: String,
    pub expected: String,
    pub observed: String,
    /// The promoted version's sequence.
    pub sequence: u32,
    pub enforce: ContractEnforce,
}

impl Violation {
    /// The error text (the key, path and types; never the value).
    pub fn describe(&self) -> String {
        format!(
            "document_contract_violated: {} (version {}) at {}: expected {}, \
             found {}",
            self.key, self.sequence, self.path, self.expected, self.observed
        )
    }
}

/// The error a broken `fail` contract (or a `dlq` one whose DLQ write was
/// not kept) stops the batch with.
#[derive(Debug, thiserror::Error)]
#[error("{}", .0.describe())]
pub struct ContractViolationError(pub Violation);

impl ContractViolationError {
    /// The incident draft of the violation.
    pub fn draft(&self) -> deltaforge_core::IncidentDraft {
        deltaforge_core::incident::document_contract_violated(
            &self.0.key,
            &self.0.path,
            &self.0.expected,
            &self.0.observed,
        )
    }
}

/// The pipeline's contracts over its promoted versions.
pub struct Contracts {
    rules: HashMap<String, ContractEnforce>,
    schemas: Arc<dyn DocumentSchemas>,
}

impl Contracts {
    /// `None` without contracts.
    pub fn new(
        cfg: &SchemaSensingConfig,
        schemas: Arc<dyn DocumentSchemas>,
    ) -> Option<Self> {
        (!cfg.contracts.is_empty()).then(|| Self {
            rules: cfg
                .contracts
                .iter()
                .map(|c| (c.key.clone(), c.enforce))
                .collect(),
            schemas,
        })
    }

    /// The first contract `event` breaks: its after image's documents
    /// under a contract with a promoted version for the event's commit
    /// version. An event without a commit version or an after image is not
    /// checked (nothing binds it).
    pub fn check(&self, event: &Event) -> Option<Violation> {
        let after = event.after.as_ref()?;
        let version = event.source.position.commit_version?;
        let table = event.source.full_table_name();
        for (column, doc) in self.schemas.for_table(&table, version) {
            let key = format!("{table}:{column}");
            let Some(&enforce) = self.rules.get(&key) else {
                continue;
            };
            let result = match after.get(&column) {
                Some(CanonicalValue::Db(DbValue::Json(j))) => {
                    check_text(j.as_str(), &doc.schema)
                }
                Some(CanonicalValue::Document(d)) => {
                    doc.schema.check(d.value())
                }
                // A null, absent or non-document value is checked as JSON
                // null: a non-nullable document misfits.
                Some(CanonicalValue::Null) | None => {
                    doc.schema.check(&serde_json::Value::Null)
                }
                Some(_) => continue,
            };
            if let Err(m) = result {
                return Some(Violation {
                    key,
                    path: m.path,
                    expected: m.expected,
                    observed: m.observed,
                    sequence: doc.sequence,
                    enforce,
                });
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_config::ContractConfig;
    use deltaforge_core::doc_schema::{DocSchema, PromotedDoc};
    use serde_json::json;

    /// Version 1 of `shop.orders:attrs` (`{n: integer}` required) from
    /// commit 100, version 2 (`{n: string}`) from 200; `shop.orders:attrs_b`
    /// (same shape as 1) from 0.
    struct Versions;

    impl DocumentSchemas for Versions {
        fn for_table(
            &self,
            table: &str,
            v: u64,
        ) -> Vec<(String, Arc<PromotedDoc>)> {
            if table != "shop.orders" {
                return Vec::new();
            }
            let doc = |seq, kind: &str| {
                let schema: DocSchema = serde_json::from_value(json!(
                    {"type": "object", "fields": {"n": {"type": kind, "required": true}}}
                ))
                .unwrap();
                Arc::new(PromotedDoc {
                    sequence: seq,
                    fingerprint: schema.fingerprint(),
                    schema,
                })
            };
            let mut out = vec![("attrs_b".to_string(), doc(1, "integer"))];
            match v {
                200.. => out.push(("attrs".into(), doc(2, "string"))),
                100.. => out.push(("attrs".into(), doc(1, "integer"))),
                _ => {}
            }
            out
        }
    }

    fn contracts(keys: &[(&str, ContractEnforce)]) -> Contracts {
        let cfg = SchemaSensingConfig {
            enabled: true,
            contracts: keys
                .iter()
                .map(|(k, e)| ContractConfig {
                    key: k.to_string(),
                    enforce: *e,
                })
                .collect(),
            ..Default::default()
        };
        Contracts::new(&cfg, Arc::new(Versions)).unwrap()
    }

    fn event(table: &str, commit: Option<u64>, cols: &[(&str, &str)]) -> Event {
        let row = deltaforge_core::CanonicalRow::new(
            cols.iter()
                .map(|(n, t)| {
                    (
                        n.to_string(),
                        CanonicalValue::Db(DbValue::Json(
                            deltaforge_core::canonical::JsonText::new(
                                t.to_string(),
                            )
                            .unwrap(),
                        )),
                    )
                })
                .collect(),
        )
        .unwrap();
        let mut e = Event::new_row(
            deltaforge_core::EventId::mysql_row_server(1, "f", 1, 0),
            deltaforge_core::SourceInfo {
                version: "t".into(),
                connector: "mysql".into(),
                name: "p".into(),
                ts_ms: 0,
                db: "shop".into(),
                schema: None,
                table: table.into(),
                snapshot: None,
                position: Default::default(),
            },
            deltaforge_core::Op::Create,
            None,
            Some(row),
            deltaforge_core::TypeMapping::V2,
            0,
            0,
        );
        e.source.position.commit_version = commit;
        e
    }

    /// The version for the commit version decides; a misfit names the
    /// key, path and types; boundary values misfit exactly where the
    /// encoders write text.
    #[test]
    fn the_commit_version_picks_the_enforced_version() {
        let c = contracts(&[("shop.orders:attrs", ContractEnforce::Dlq)]);
        let ok = |commit, text: &str| {
            c.check(&event("orders", Some(commit), &[("attrs", text)]))
        };
        assert_eq!(ok(150, r#"{"n": 1}"#), None);
        let v = ok(250, r#"{"n": 1}"#).unwrap();
        assert_eq!(
            (
                v.key.as_str(),
                v.path.as_str(),
                v.expected.as_str(),
                v.observed.as_str(),
                v.sequence
            ),
            ("shop.orders:attrs", "$.n", "string", "integer", 2)
        );
        assert!(!v.describe().contains(": 1"), "never the value");
        assert_eq!(ok(250, r#"{"n": "1"}"#), None);
        assert!(ok(150, r#"{"n": "1"}"#).is_some(), r#""1" is not 1"#);
        // Before any promoted version, and without a commit version: no check.
        assert_eq!(ok(50, r#"{"n": "x"}"#), None);
        assert_eq!(
            c.check(&event("orders", None, &[("attrs", r#"{"n": "x"}"#)])),
            None
        );
        for bad in [
            r#"{"n": 9223372036854775808}"#,
            r#"{"n": 1.5}"#,
            r#"{"n": 1, "m": 2}"#,
            r#"{}"#,
            r#"{"n": 0.12345678901234567891}"#,
        ] {
            assert!(ok(150, bad).is_some(), "{bad}");
        }
        assert_eq!(ok(150, r#"{"n": 9223372036854775807}"#), None);
    }

    /// Only listed keys are enforced: a column sharing a prefix
    /// (`attrs_b`) or another table is not, unless listed itself.
    #[test]
    fn only_listed_keys_are_enforced() {
        let c = contracts(&[("shop.orders:attrs", ContractEnforce::Fail)]);
        let e = event(
            "orders",
            Some(150),
            &[("attrs", r#"{"n": 1}"#), ("attrs_b", r#"{"n": "x"}"#)],
        );
        assert_eq!(c.check(&e), None);
        let c = contracts(&[("shop.orders:attrs_b", ContractEnforce::Fail)]);
        let v = c.check(&e).unwrap();
        assert_eq!(v.key, "shop.orders:attrs_b");
        assert_eq!(v.enforce, ContractEnforce::Fail);
        let c = contracts(&[("shop.orders2:attrs", ContractEnforce::Fail)]);
        assert_eq!(
            c.check(&event("orders", Some(150), &[("attrs", "{}")])),
            None
        );
    }
}
