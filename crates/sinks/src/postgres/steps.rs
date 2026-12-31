//! A batch's events as ordered steps, for the database sinks (PostgreSQL,
//! MySQL): the same rules for both (upsert, update without unchanged
//! values, a key change as delete and insert, keyless changes, truncate).

use std::collections::HashMap;
use std::sync::Arc;

use deltaforge_core::{Event, Op, SinkError, SinkResult};

use super::apply::{Kind, Step, TableDef};
use super::ddl;

fn fatal(details: String) -> SinkError {
    SinkError::Fatal {
        details: details.into(),
    }
}

/// The steps of a batch: table definitions, steps, the first event of each
/// table, and the truncated tables (definition index, target schema and
/// name).
pub(crate) type Steps<'a> = (
    Vec<Arc<TableDef>>,
    Vec<Step<'a>>,
    Vec<usize>,
    Vec<(usize, String, String)>,
);

/// Whether an event needs its table definition (a row event; not a schema
/// change event, not a truncate).
pub(crate) fn needs_def(e: &Event) -> bool {
    !(e.ddl.is_some() || e.op == Op::Truncate)
}

/// The steps of a batch, in order.
pub(crate) fn build_steps<'a>(
    sink_kind: &str,
    sink_id: &str,
    template: &str,
    quote: fn(&str) -> String,
    events: &'a [Event],
    defs_of: &[Option<Arc<TableDef>>],
) -> SinkResult<Steps<'a>> {
    let mut truncates = Vec::new();
    let mut defs: Vec<Arc<TableDef>> = Vec::new();
    let mut index: HashMap<usize, usize> = HashMap::new();
    let mut steps = Vec::new();
    // The event of each table's first step (for the catalog check).
    let mut first_event = Vec::new();
    for (i, e) in events.iter().enumerate() {
        // A schema change event carries no row: the sink follows schema
        // changes through each row event's schema version. A truncate
        // (a PostgreSQL source sends it as a DDL event) empties the
        // target table.
        let truncate = e.op == Op::Truncate || is_truncate_ddl(e);
        if e.ddl.is_some() && !truncate {
            continue;
        }
        if truncate {
            // A truncate needs only the target table's name (a MySQL
            // truncate names its table only in the statement).
            let source = truncated_source(e);
            let (schema, name) =
                ddl::target_name(template, &source).map_err(|err| {
                    fatal(format!("{sink_kind} sink {sink_id}: {err}"))
                })?;
            let target = format!("{}.{}", quote(&schema), quote(&name));
            let def = Arc::new(TableDef {
                target,
                columns: Vec::new(),
                key: Vec::new(),
                full_row: false,
                defaults: Default::default(),
                fixed_key_types: false,
            });
            defs.push(def);
            first_event.push(i);
            truncates.push((defs.len() - 1, schema, name));
            steps.push(Step {
                table: defs.len() - 1,
                kind: Kind::Truncate,
                row: None,
                old: None,
            });
            continue;
        }
        let def =
            Arc::clone(defs_of[i].as_ref().expect("a row event has its table"));
        let row_ext = e.after.as_ref().or(e.before.as_ref());
        if row_ext.is_some_and(|r| !r.extensions().is_empty()) {
            return Err(fatal(format!(
                "{} sink {}: an event of {} has processor-added \
                 fields, and the target table has no column for them; \
                 remove them with a processor",
                sink_kind, sink_id, def.target
            )));
        }
        let t = *index.entry(Arc::as_ptr(&def) as usize).or_insert_with(|| {
            defs.push(Arc::clone(&def));
            first_event.push(i);
            defs.len() - 1
        });
        let key_changed =
            |before: &deltaforge_core::canonical::CanonicalRow,
             after: &deltaforge_core::canonical::CanonicalRow| {
                def.key.iter().any(|k| {
                let (b, a) = (before.get(k), after.get(k));
                !matches!(a, Some(deltaforge_core::canonical::CanonicalValue::Unchanged))
                    && b != a
            })
            };
        let has_unchanged = |r: &deltaforge_core::canonical::CanonicalRow| {
            r.iter().any(|(_, v)| {
                matches!(
                    v,
                    deltaforge_core::canonical::CanonicalValue::Unchanged
                )
            })
        };

        if def.full_row && e.op != Op::Truncate {
            steps.push(full_row_step(sink_kind, sink_id, t, &def, e)?);
            continue;
        }
        match e.op {
            Op::Create | Op::Read => {
                let row = e.after.as_ref().ok_or_else(|| {
                    fatal(format!(
                        "{} sink {}: an insert without a row",
                        sink_kind, sink_id
                    ))
                })?;
                steps.push(Step {
                    table: t,
                    kind: Kind::Upsert,
                    row: Some(row),
                    old: None,
                });
            }
            Op::Update => {
                let after = e.after.as_ref().ok_or_else(|| {
                    fatal(format!(
                        "{} sink {}: an update without a row",
                        sink_kind, sink_id
                    ))
                })?;
                if let Some(before) = &e.before
                    && key_changed(before, after)
                {
                    steps.push(Step {
                        table: t,
                        kind: Kind::Delete,
                        row: Some(before),
                        old: None,
                    });
                    if has_unchanged(after) {
                        return Err(fatal(format!(
                            "{} sink {}: an update of {} changes the key and \
                             leaves values out; the new row cannot be written whole \
                             (set REPLICA IDENTITY FULL or binlog_row_image FULL)",
                            sink_kind, sink_id, def.target
                        )));
                    }
                    steps.push(Step {
                        table: t,
                        kind: Kind::Upsert,
                        row: Some(after),
                        old: None,
                    });
                } else if has_unchanged(after) {
                    steps.push(Step {
                        table: t,
                        kind: Kind::Update,
                        row: Some(after),
                        old: None,
                    });
                } else {
                    steps.push(Step {
                        table: t,
                        kind: Kind::Upsert,
                        row: Some(after),
                        old: None,
                    });
                }
            }
            Op::Delete => {
                let before = e.before.as_ref().ok_or_else(|| {
                    fatal(format!(
                        "{} sink {}: a delete without a row",
                        sink_kind, sink_id
                    ))
                })?;
                steps.push(Step {
                    table: t,
                    kind: Kind::Delete,
                    row: Some(before),
                    old: None,
                });
            }
            Op::Truncate => {
                steps.push(Step {
                    table: t,
                    kind: Kind::Truncate,
                    row: None,
                    old: None,
                });
            }
        }
    }
    Ok((defs, steps, first_event, truncates))
}

/// The step of an event of a keyless table (`keyless_full_row`): an
/// insert, or a change of one row matched by its complete old image.
pub(crate) fn full_row_step<'a>(
    sink_kind: &str,
    sink_id: &str,
    t: usize,
    def: &TableDef,
    e: &'a Event,
) -> SinkResult<Step<'a>> {
    let complete = |r: &deltaforge_core::canonical::CanonicalRow| {
        def.columns.iter().all(|(c, _)| {
            !matches!(
                r.get(c),
                None | Some(
                    deltaforge_core::canonical::CanonicalValue::Unchanged
                )
            )
        })
    };
    let need_old = |what: &str| {
        fatal(format!(
            "{} sink {}: {what} of keyless table {} has no complete \
             old row; set REPLICA IDENTITY FULL (PostgreSQL) or \
             binlog_row_image=FULL (MySQL)",
            sink_kind, sink_id, def.target
        ))
    };
    let missing = |what: &str| {
        fatal(format!("{sink_kind} sink {sink_id}: {what} without a row"))
    };
    Ok(match e.op {
        Op::Create | Op::Read => Step {
            table: t,
            kind: Kind::Insert,
            row: Some(e.after.as_ref().ok_or_else(|| missing("an insert"))?),
            old: None,
        },
        Op::Update => {
            let after = e.after.as_ref().ok_or_else(|| missing("an update"))?;
            let before = e
                .before
                .as_ref()
                .filter(|b| complete(b))
                .ok_or_else(|| need_old("an update"))?;
            Step {
                table: t,
                kind: Kind::RowUpdate,
                row: Some(after),
                old: Some(before),
            }
        }
        Op::Delete => Step {
            table: t,
            kind: Kind::RowDelete,
            row: Some(
                e.before
                    .as_ref()
                    .filter(|b| complete(b))
                    .ok_or_else(|| need_old("a delete"))?,
            ),
            old: None,
        },
        Op::Truncate => unreachable!("handled by the caller"),
    })
}

/// The source table a truncate names: a MySQL source sends the statement on
/// a pseudo table (`_ddl`), so the table comes from `TRUNCATE [TABLE]
/// [db.]name`; otherwise the event's table.
pub(crate) fn truncated_source(e: &Event) -> deltaforge_core::SourceInfo {
    let mut source = e.source.clone();
    let Some(sql) = e.ddl.as_ref().and_then(|d| d["sql"].as_str()) else {
        return source;
    };
    let mut words = sql.split_whitespace();
    let _ = words.next(); // TRUNCATE
    let mut name = words.next().unwrap_or_default();
    if name.eq_ignore_ascii_case("table") {
        name = words.next().unwrap_or_default();
    }
    let name = name.trim_end_matches(';');
    if name.is_empty() {
        return source;
    }
    let unquote = |s: &str| s.trim_matches('`').trim_matches('"').to_string();
    match name.split_once('.') {
        Some((db, table)) => {
            source.db = unquote(db);
            source.table = unquote(table);
            if source.schema.is_some() {
                source.schema = Some(unquote(db));
            }
        }
        None => source.table = unquote(name),
    }
    source
}

/// A DDL event whose statement is a `TRUNCATE`.
pub(crate) fn is_truncate_ddl(e: &Event) -> bool {
    e.ddl
        .as_ref()
        .and_then(|d| d["sql"].as_str())
        .is_some_and(|sql| {
            sql.trim_start()
                .get(..8)
                .is_some_and(|w| w.eq_ignore_ascii_case("truncate"))
        })
}
