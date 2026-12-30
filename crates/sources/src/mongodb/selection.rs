//! The collections a MongoDB source captures: patterns `db.coll` or
//! `db.*`, the change stream's scope and its server-side `$match`.

use std::collections::BTreeSet;

use mongodb::bson::{Bson, Document, doc};

/// Where the change stream is opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// Every pattern names this database.
    Database(String),
    /// The patterns name more than one database.
    Deployment,
}

/// The selected collections.
#[derive(Debug, Clone)]
pub struct Selection {
    /// Databases selected whole (`db.*`).
    whole: BTreeSet<String>,
    /// Collections named exactly.
    exact: BTreeSet<(String, String)>,
}

impl Selection {
    /// The selection of `patterns` (`db.collection` or `db.*`; the
    /// database is the part before the first dot, so a collection name can
    /// hold dots).
    pub fn new(patterns: &[String]) -> Result<Self, String> {
        let mut whole = BTreeSet::new();
        let mut exact = BTreeSet::new();
        for p in patterns {
            let (db, coll) = p
                .split_once('.')
                .filter(|(d, c)| !d.is_empty() && !c.is_empty())
                .ok_or_else(|| {
                    format!("collection pattern {p:?} is not `db.collection`")
                })?;
            if coll == "*" {
                whole.insert(db.to_string());
            } else {
                exact.insert((db.to_string(), coll.to_string()));
            }
        }
        if whole.is_empty() && exact.is_empty() {
            return Err("no collection is selected".into());
        }
        Ok(Self { whole, exact })
    }

    /// Whether collection `coll` of database `db` is selected.
    pub fn matches(&self, db: &str, coll: &str) -> bool {
        self.whole.contains(db)
            || self.exact.contains(&(db.to_string(), coll.to_string()))
    }

    /// Whether any collection of database `db` can be selected.
    pub fn has_database(&self, db: &str) -> bool {
        self.whole.contains(db) || self.exact.iter().any(|(d, _)| d == db)
    }

    /// The databases with a selected collection, in order.
    pub fn databases(&self) -> Vec<String> {
        let dbs: BTreeSet<&String> = self
            .whole
            .iter()
            .chain(self.exact.iter().map(|(d, _)| d))
            .collect();
        dbs.into_iter().cloned().collect()
    }

    /// The stream's scope.
    pub fn scope(&self) -> Scope {
        let dbs: BTreeSet<&String> = self
            .whole
            .iter()
            .chain(self.exact.iter().map(|(d, _)| d))
            .collect();
        match dbs.into_iter().collect::<Vec<_>>().as_slice() {
            [one] => Scope::Database((*one).clone()),
            _ => Scope::Deployment,
        }
    }

    /// The stream's `$match` stage: events of a selected namespace, renames
    /// whose target is selected, and drops of a database with a selected
    /// collection.
    pub fn match_stage(&self) -> Document {
        let mut ors: Vec<Bson> = Vec::new();
        for db in &self.whole {
            ors.push(doc! {"ns.db": db}.into());
            ors.push(doc! {"to.db": db}.into());
        }
        for (db, coll) in &self.exact {
            ors.push(doc! {"ns.db": db, "ns.coll": coll}.into());
            ors.push(doc! {"to.db": db, "to.coll": coll}.into());
        }
        let dbs: BTreeSet<&String> = self
            .whole
            .iter()
            .chain(self.exact.iter().map(|(d, _)| d))
            .collect();
        for db in dbs {
            ors.push(
                doc! {"operationType": "dropDatabase", "ns.db": db}.into(),
            );
        }
        // The end of the stream (a drop of its database) has no namespace.
        ors.push(doc! {"operationType": "invalidate"}.into());
        doc! {"$match": {"$or": ors}}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sel(p: &[&str]) -> Selection {
        Selection::new(&p.iter().map(|s| s.to_string()).collect::<Vec<_>>())
            .unwrap()
    }

    #[test]
    fn one_database_is_a_database_scope_and_two_are_the_deployment() {
        assert_eq!(
            sel(&["shop.orders", "shop.*"]).scope(),
            Scope::Database("shop".into())
        );
        assert_eq!(
            sel(&["shop.orders", "crm.users"]).scope(),
            Scope::Deployment
        );
    }

    #[test]
    fn a_collection_name_with_dots_is_selected() {
        let s = sel(&["shop.*"]);
        assert!(s.matches("shop", "orders.v2"));
        assert!(!s.matches("crm", "orders"));
        let s = sel(&["shop.orders.v2"]);
        assert!(s.matches("shop", "orders.v2"));
        assert!(!s.matches("shop", "orders"));
    }

    #[test]
    fn the_match_stage_names_the_selected_namespaces() {
        let m = sel(&["shop.orders", "crm.*"]).match_stage();
        let text = m.to_string();
        assert!(
            text.contains("shop")
                && text.contains("orders")
                && text.contains("crm"),
            "{text}"
        );
        // Renames and database drops are matched too.
        assert!(
            text.contains("to.db") && text.contains("dropDatabase"),
            "{text}"
        );
    }
}
