//! Change events (raw BSON) into changes of the selected collections.

use deltaforge_config::{BeforeImages, JsonMode};
use deltaforge_core::Op;
use deltaforge_core::canonical::CanonicalValue;
use mongodb::bson::{RawBson, RawBsonRef, RawDocument, RawDocumentBuf};

use super::selection::Selection;
use super::values::{document_value, key_columns};

/// What one change event means for the selected collections.
#[derive(Debug, Clone, PartialEq)]
// One value per change event, moved and dropped at once: the size of the
// row variant costs nothing.
#[allow(clippy::large_enum_variant)]
pub enum Change {
    /// A document changed. `before` and `after` are the `document` value
    /// (`Unchanged`: the source has the key only).
    Row {
        db: String,
        coll: String,
        op: Op,
        /// The key columns of the change (`documentKey`: before an update).
        key: Vec<(String, CanonicalValue)>,
        /// The key columns of the document after the change: `key` with
        /// the values of the post-image. They differ when an update changes
        /// a shard key value (`documentKey` holds the old one).
        after_key: Vec<(String, CanonicalValue)>,
        /// The `_id`'s window key ([`super::values::id_key`]).
        window_key: crate::online_snapshot::Key,
        before: Option<CanonicalValue>,
        after: Option<CanonicalValue>,
    },
    /// Every document of the collection is gone (drop, rename out of the
    /// selection, drop of its database).
    Truncate { db: String, coll: String },
    /// A collection was renamed into the selection (or inside it): the
    /// source cannot know its documents.
    RenamedIn { from: String, to: String },
    /// The stream ended (a drop of the stream's database).
    Invalidated,
    /// Not a change of a selected collection.
    Ignore,
}

/// A change with its stream position.
#[derive(Debug, Clone, PartialEq)]
pub struct Decoded {
    pub change: Change,
    /// `(lsid bytes, txnNumber)` of a multi-document transaction.
    pub txn: Option<(Vec<u8>, i64)>,
    pub cluster_time: (u32, u32),
    /// The raw resume token (`_id` document bytes).
    pub token: Vec<u8>,
}

/// Why an event cannot be decoded.
#[derive(Debug, Clone, PartialEq)]
pub enum DecodeError {
    /// A post-image, or a required pre-image, is not in the event.
    ImageMissing {
        db: String,
        coll: String,
    },
    Malformed(String),
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            DecodeError::ImageMissing { db, coll } => write!(
                f,
                "collection {db}.{coll}: a change event has no post-image (or no required \
                 pre-image); turn on changeStreamPreAndPostImages for the collection"
            ),
            DecodeError::Malformed(why) => {
                write!(f, "a change event is malformed: {why}")
            }
        }
    }
}

fn malformed(e: impl std::fmt::Display) -> DecodeError {
    DecodeError::Malformed(e.to_string())
}

/// A document field: `Some` for a document, `None` for null or missing.
fn doc_field<'a>(
    raw: &'a RawDocument,
    key: &str,
) -> Result<Option<&'a RawDocument>, DecodeError> {
    match raw.get(key).map_err(malformed)? {
        Some(RawBsonRef::Document(d)) => Ok(Some(d)),
        Some(RawBsonRef::Null) | None => Ok(None),
        Some(other) => {
            Err(malformed(format!("{key} is a {:?}", other.element_type())))
        }
    }
}

fn ns_of(d: &RawDocument) -> Result<(String, Option<String>), DecodeError> {
    let db = d.get_str("db").map_err(malformed)?.to_string();
    let coll = d.get_str("coll").ok().map(str::to_string);
    Ok((db, coll))
}

/// The changes of one (whole) change event.
pub fn decode(
    raw: &RawDocument,
    sel: &Selection,
    mode: JsonMode,
    before_images: BeforeImages,
) -> Result<Decoded, DecodeError> {
    let token = raw
        .get_document("_id")
        .map_err(malformed)?
        .as_bytes()
        .to_vec();
    let ts = raw.get_timestamp("clusterTime").map_err(malformed)?;
    let cluster_time = (ts.time, ts.increment);
    let txn = match (raw.get_document("lsid"), raw.get_i64("txnNumber")) {
        (Ok(l), Ok(n)) => Some((l.as_bytes().to_vec(), n)),
        _ => None,
    };
    let at = |change| Decoded {
        change,
        txn: txn.clone(),
        cluster_time,
        token: token.clone(),
    };
    let op = raw.get_str("operationType").map_err(malformed)?;
    let ns = match raw.get_document("ns") {
        Ok(d) => Some(ns_of(d)?),
        Err(_) => None,
    };
    let selected = |ns: &Option<(String, Option<String>)>| match ns {
        Some((db, Some(coll))) => {
            sel.matches(db, coll).then(|| (db.clone(), coll.clone()))
        }
        _ => None,
    };
    let change = match op {
        "insert" | "update" | "replace" | "delete" => {
            let Some((db, coll)) = selected(&ns) else {
                return Ok(at(Change::Ignore));
            };
            let missing = || DecodeError::ImageMissing {
                db: db.clone(),
                coll: coll.clone(),
            };
            let key_doc = raw.get_document("documentKey").map_err(malformed)?;
            let key = key_columns(key_doc).map_err(DecodeError::Malformed)?;
            let window_key = key_doc
                .get("_id")
                .map_err(malformed)?
                .ok_or_else(|| malformed("a document key without _id"))
                .and_then(|id| {
                    super::values::id_key(id).map_err(DecodeError::Malformed)
                })?;
            let image = |d: &RawDocument| {
                document_value(d, mode).map_err(DecodeError::Malformed)
            };
            let post = match op {
                "delete" => None,
                _ => Some(doc_field(raw, "fullDocument")?.ok_or_else(missing)?),
            };
            let after = post.map(image).transpose()?;
            let after_key = match post {
                Some(p) => {
                    key_after(key_doc, p).map_err(DecodeError::Malformed)?
                }
                None => key.clone(),
            };
            let before = match op {
                "insert" => None,
                _ => Some(
                    match (
                        before_images,
                        doc_field(raw, "fullDocumentBeforeChange")?,
                    ) {
                        (BeforeImages::Off, _)
                        | (BeforeImages::WhenAvailable, None) => {
                            CanonicalValue::Unchanged
                        }
                        (_, Some(d)) => image(d)?,
                        (BeforeImages::Required, None) => return Err(missing()),
                    },
                ),
            };
            let op = match op {
                "insert" => Op::Create,
                "delete" => Op::Delete,
                _ => Op::Update,
            };
            Change::Row {
                db,
                coll,
                op,
                key,
                after_key,
                window_key,
                before,
                after,
            }
        }
        "drop" => match selected(&ns) {
            Some((db, coll)) => Change::Truncate { db, coll },
            None => Change::Ignore,
        },
        "rename" => {
            let to = match raw.get_document("to") {
                Ok(d) => Some(ns_of(d)?),
                Err(_) => None,
            };
            let name = |n: &Option<(String, Option<String>)>| match n {
                Some((d, Some(c))) => format!("{d}.{c}"),
                _ => String::new(),
            };
            match (selected(&ns), selected(&to)) {
                (_, Some(_)) => Change::RenamedIn {
                    from: name(&ns),
                    to: name(&to),
                },
                (Some((db, coll)), None) => Change::Truncate { db, coll },
                (None, None) => Change::Ignore,
            }
        }
        // The server sends a drop for each collection of the database
        // first; those truncate the selected ones.
        "dropDatabase" => Change::Ignore,
        "invalidate" => Change::Invalidated,
        _ => Change::Ignore,
    };
    Ok(at(change))
}

/// The top-level fields of a split event so far.
type Fields = Vec<(String, RawBson)>;

/// Puts the fragments of a split large event (`$changeStreamSplitLargeEvent`)
/// together: top-level fields of every fragment, the `_id` of the last.
#[derive(Default)]
pub struct Splits {
    /// The fragments so far: `(of, next fragment, fields)`.
    open: Option<(i64, i64, Fields)>,
}

/// The key columns of `post` (a post-image) for the fields of
/// `document_key`: a field the post-image does not have is left out.
fn key_after(
    document_key: &RawDocument,
    post: &RawDocument,
) -> Result<Vec<(String, CanonicalValue)>, String> {
    let mut out = Vec::new();
    for item in document_key {
        let (name, _) =
            item.map_err(|e| format!("a document key is not valid BSON: {e}"))?;
        if let Some(v) = post
            .get(name)
            .map_err(|e| format!("a post-image is not valid BSON: {e}"))?
        {
            out.push((name.to_string(), super::values::key_value(v)?));
        }
    }
    if out.is_empty() {
        return Err("a post-image has none of the document key fields".into());
    }
    Ok(out)
}

fn int(d: &RawDocument, k: &str) -> Option<i64> {
    match d.get(k).ok()?? {
        RawBsonRef::Int32(i) => Some(i64::from(i)),
        RawBsonRef::Int64(i) => Some(i),
        _ => None,
    }
}

impl Splits {
    /// Whether fragments of an event are still missing.
    pub fn is_open(&self) -> bool {
        self.open.is_some()
    }

    /// A whole event, `None` while fragments are missing.
    pub fn push(
        &mut self,
        raw: RawDocumentBuf,
    ) -> Result<Option<RawDocumentBuf>, String> {
        let Ok(split) = raw.get_document("splitEvent") else {
            if self.open.is_some() {
                return Err("a whole event came inside a split event".into());
            }
            return Ok(Some(raw));
        };
        let (Some(n), Some(of)) = (int(split, "fragment"), int(split, "of"))
        else {
            return Err("a split event without its fragment numbers".into());
        };
        let mut fields = match self.open.take() {
            None if n == 1 => Vec::new(),
            Some((o, next, fields)) if o == of && next == n => fields,
            _ => {
                return Err(format!(
                    "split event fragment {n} of {of} came out of order"
                ));
            }
        };
        let mut id = None;
        for item in raw.iter() {
            let (k, v) = item.map_err(|e| e.to_string())?;
            match k {
                "splitEvent" => {}
                "_id" => id = Some(v.to_raw_bson()),
                _ => fields.push((k.to_string(), v.to_raw_bson())),
            }
        }
        if n < of {
            self.open = Some((of, n + 1, fields));
            return Ok(None);
        }
        let mut whole = RawDocumentBuf::new();
        whole.append("_id", id.ok_or("a split event fragment without _id")?);
        for (k, v) in fields {
            whole.append(k, v);
        }
        Ok(Some(whole))
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use mongodb::bson::{Timestamp, rawdoc};

    pub(crate) fn sel() -> Selection {
        Selection::new(&["shop.*".to_string(), "crm.users".to_string()])
            .unwrap()
    }

    pub(crate) fn ev(op: &str, extra: RawDocumentBuf) -> RawDocumentBuf {
        let mut d = rawdoc! {
            "_id": {"_data": format!("tok-{op}")},
            "operationType": op,
            "clusterTime": Timestamp { time: 100, increment: 1 },
            "ns": {"db": "shop", "coll": "orders"},
        };
        for item in extra.iter() {
            let (k, v) = item.unwrap();
            d.append(k, v.to_raw_bson());
        }
        d
    }

    fn one(
        raw: &RawDocument,
        before: BeforeImages,
    ) -> Result<Decoded, DecodeError> {
        decode(raw, &sel(), JsonMode::Relaxed, before)
    }

    fn row(d: &Decoded) -> (&Op, bool, bool, bool) {
        match &d.change {
            Change::Row {
                op, before, after, ..
            } => (
                op,
                before.is_some(),
                matches!(before, Some(CanonicalValue::Unchanged)),
                after.is_some(),
            ),
            other => panic!("not a row: {other:?}"),
        }
    }

    #[test]
    fn insert_update_replace_delete_become_rows() {
        let ins = ev(
            "insert",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocument": {"_id": 1, "a": 1}},
        );
        let d = one(&ins, BeforeImages::Off).unwrap();
        assert_eq!(row(&d), (&Op::Create, false, false, true));
        assert_eq!(d.cluster_time, (100, 1));
        assert!(!d.token.is_empty());
        for op in ["update", "replace"] {
            let e = ev(
                op,
                rawdoc! {"documentKey": {"_id": 1}, "fullDocument": {"_id": 1, "a": 2}},
            );
            assert_eq!(
                row(&one(&e, BeforeImages::Off).unwrap()),
                (&Op::Update, true, true, true)
            );
        }
        let del = ev("delete", rawdoc! {"documentKey": {"_id": 1}});
        assert_eq!(
            row(&one(&del, BeforeImages::Off).unwrap()),
            (&Op::Delete, true, true, false)
        );
        // An unselected namespace gives nothing.
        let mut other = ev(
            "insert",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocument": {"_id": 1}},
        );
        other = {
            let mut d = rawdoc! {};
            for item in other.iter() {
                let (k, v) = item.unwrap();
                if k == "ns" {
                    d.append("ns", rawdoc! {"db": "crm", "coll": "other"});
                } else {
                    d.append(k, v.to_raw_bson());
                }
            }
            d
        };
        assert!(matches!(
            decode(&other, &sel(), JsonMode::Relaxed, BeforeImages::Off)
                .unwrap()
                .change,
            Change::Ignore
        ));
    }

    #[test]
    fn a_shard_key_change_takes_the_new_key_from_the_post_image() {
        let e = ev(
            "update",
            rawdoc! {
                "documentKey": {"region": -2, "_id": 1},
                "fullDocument": {"_id": 1, "region": -3, "v": 1},
            },
        );
        let d =
            decode(&e, &sel(), JsonMode::Relaxed, BeforeImages::Off).unwrap();
        let Change::Row { key, after_key, .. } = d.change else {
            panic!("{:?}", d.change)
        };
        let names = |k: &[(String, CanonicalValue)]| {
            k.iter()
                .map(|(n, v)| format!("{n}={v:?}"))
                .collect::<Vec<_>>()
        };
        assert_ne!(names(&key), names(&after_key));
        assert!(names(&key)[0].contains("-2"), "{:?}", names(&key));
        assert!(
            names(&after_key)[0].contains("-3"),
            "{:?}",
            names(&after_key)
        );
        assert!(names(&after_key)[1].starts_with("_id="));
    }

    #[test]
    fn an_update_without_its_post_image_is_refused() {
        let e = ev(
            "update",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocument": null},
        );
        assert!(matches!(
            one(&e, BeforeImages::Off),
            Err(DecodeError::ImageMissing { .. })
        ));
        let e = ev("update", rawdoc! {"documentKey": {"_id": 1}});
        assert!(matches!(
            one(&e, BeforeImages::Off),
            Err(DecodeError::ImageMissing { .. })
        ));
    }

    #[test]
    fn before_images_follow_the_setting() {
        let with = ev(
            "delete",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocumentBeforeChange": {"_id": 1, "a": 1}},
        );
        let without = ev(
            "delete",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocumentBeforeChange": null},
        );
        // off: key only, whatever the server sent.
        assert_eq!(
            row(&one(&with, BeforeImages::Off).unwrap()),
            (&Op::Delete, true, true, false)
        );
        // when_available: the image, or the key only.
        assert_eq!(
            row(&one(&with, BeforeImages::WhenAvailable).unwrap()),
            (&Op::Delete, true, false, false)
        );
        assert_eq!(
            row(&one(&without, BeforeImages::WhenAvailable).unwrap()),
            (&Op::Delete, true, true, false)
        );
        // required: a missing image is refused.
        assert!(matches!(
            one(&without, BeforeImages::Required),
            Err(DecodeError::ImageMissing { .. })
        ));
        assert_eq!(
            row(&one(&with, BeforeImages::Required).unwrap()),
            (&Op::Delete, true, false, false)
        );
    }

    #[test]
    fn drop_and_rename_out_truncate_and_rename_in_is_reported() {
        let drop = ev("drop", rawdoc! {});
        assert!(matches!(
            one(&drop, BeforeImages::Off).unwrap().change,
            Change::Truncate { .. }
        ));
        let out = ev(
            "rename",
            rawdoc! {"to": {"db": "archive", "coll": "orders"}},
        );
        match one(&out, BeforeImages::Off).unwrap().change {
            Change::Truncate { db, coll } => {
                assert_eq!((db.as_str(), coll.as_str()), ("shop", "orders"))
            }
            other => panic!("{other:?}"),
        }
        let inside =
            ev("rename", rawdoc! {"to": {"db": "shop", "coll": "orders2"}});
        assert!(matches!(
            one(&inside, BeforeImages::Off).unwrap().change,
            Change::RenamedIn { .. }
        ));
        // dropDatabase: nothing (the server sends a drop for each of its
        // collections first, and those truncate).
        let dd = ev("dropDatabase", rawdoc! {});
        assert!(matches!(
            one(&dd, BeforeImages::Off).unwrap().change,
            Change::Ignore
        ));
        // Index and collection events are ignored.
        for op in ["create", "createIndexes", "dropIndexes", "modify"] {
            assert!(matches!(
                one(&ev(op, rawdoc! {}), BeforeImages::Off).unwrap().change,
                Change::Ignore
            ));
        }
    }

    #[test]
    fn a_split_event_is_joined_with_the_last_token() {
        let mut s = Splits::default();
        let whole = ev(
            "insert",
            rawdoc! {"documentKey": {"_id": 1}, "fullDocument": {"_id": 1}},
        );
        assert!(s.push(whole.clone()).unwrap().is_some());
        let f1 = rawdoc! {
            "_id": {"_data": "f1"}, "splitEvent": {"fragment": 1, "of": 2},
            "operationType": "update", "clusterTime": Timestamp { time: 100, increment: 1 },
            "ns": {"db": "shop", "coll": "orders"}, "documentKey": {"_id": 1},
            "fullDocument": {"_id": 1, "big": "x"},
        };
        let f2 = rawdoc! {
            "_id": {"_data": "f2"}, "splitEvent": {"fragment": 2, "of": 2},
            "fullDocumentBeforeChange": {"_id": 1, "big": "y"},
        };
        assert!(s.push(f1.clone()).unwrap().is_none());
        assert!(s.is_open());
        let joined = s.push(f2).unwrap().unwrap();
        assert_eq!(
            joined
                .get_document("_id")
                .unwrap()
                .get_str("_data")
                .unwrap(),
            "f2"
        );
        assert!(joined.get("fullDocument").unwrap().is_some());
        assert!(joined.get("fullDocumentBeforeChange").unwrap().is_some());
        assert!(joined.get("splitEvent").unwrap().is_none());
        assert!(!s.is_open());
        // A fragment out of order is an error.
        let mut s = Splits::default();
        let f2 = rawdoc! {"_id": {"_data": "f2"}, "splitEvent": {"fragment": 2, "of": 2}};
        assert!(s.push(f2).is_err());
    }
}
