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
            let source = truncated_source(e).map_err(|err| {
                fatal(format!("{sink_kind} sink {sink_id}: {err}"))
            })?;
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
/// a pseudo table (`_ddl`), so the table comes from the event's attributed
/// `objects` (exactly one table), else from the statement `TRUNCATE [TABLE]
/// [db.]name` read with quoted names (`` `orders archive` ``, `"a""b"`);
/// a statement without a name (a PostgreSQL source) keeps the event's table.
/// A statement that cannot be read exactly is an error, never a guess.
pub(crate) fn truncated_source(
    e: &Event,
) -> Result<deltaforge_core::SourceInfo, String> {
    let mut source = e.source.clone();
    let Some(ddl) = e.ddl.as_ref() else {
        return Ok(source);
    };
    let set = |source: &mut deltaforge_core::SourceInfo,
               db: Option<String>,
               table: String| {
        if let Some(db) = db {
            if source.schema.is_some() {
                source.schema = Some(db.clone());
            }
            source.db = db;
        }
        source.table = table;
    };
    if let Some(objects) = ddl.get("objects").and_then(|o| o.as_array()) {
        let tables: Vec<_> = objects
            .iter()
            .filter(|o| o["kind"].as_str() == Some("table"))
            .collect();
        if let [t] = tables.as_slice()
            && let Some(name) = t["name"].as_str()
        {
            let db = t["database"].as_str().map(str::to_string);
            set(&mut source, db, name.to_string());
            return Ok(source);
        }
        if !objects.is_empty() {
            return Err(format!(
                "a truncate names {} tables; exactly one is expected",
                tables.len()
            ));
        }
    }
    let Some(sql) = ddl["sql"].as_str() else {
        return Ok(source);
    };
    if let Some((db, table)) = truncate_target(sql)? {
        set(&mut source, db, table);
    }
    Ok(source)
}

/// The `[db.]name` of statement `TRUNCATE [TABLE] [db.]name [;]`: `None`
/// for a bare `TRUNCATE`. Names may be quoted with backticks or double
/// quotes (a doubled quote is one quote character).
fn truncate_target(
    sql: &str,
) -> Result<Option<(Option<String>, String)>, String> {
    let refuse = || format!("cannot read the table of truncate {sql:?}");
    let mut rest = skip_comments(sql);
    let word = |r: &str| -> usize {
        r.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
            .unwrap_or(r.len())
    };
    let n = word(rest);
    if !rest[..n].eq_ignore_ascii_case("truncate") {
        return Err(refuse());
    }
    rest = rest[n..].trim_start();
    let end =
        |r: &str| r.trim_start().trim_start_matches(';').trim().is_empty();
    if end(rest) {
        return Ok(None);
    }
    let n = word(rest);
    if rest[..n].eq_ignore_ascii_case("table")
        && rest[n..].starts_with(|c: char| c.is_whitespace())
    {
        rest = rest[n..].trim_start();
    }
    let (first, r) = identifier(rest).ok_or_else(refuse)?;
    rest = r;
    let (db, table) = match rest.strip_prefix('.') {
        Some(r) => {
            let (second, r) = identifier(r).ok_or_else(refuse)?;
            rest = r;
            (Some(first), second)
        }
        None => (None, first),
    };
    if !end(rest) {
        return Err(refuse());
    }
    Ok(Some((db, table)))
}

/// One identifier at the start of `s` and the text after it: quoted with
/// `` ` `` or `"` (doubled to escape), else a bare word.
fn identifier(s: &str) -> Option<(String, &str)> {
    let mut chars = s.char_indices();
    let (_, first) = chars.next()?;
    if first == '`' || first == '"' {
        let mut out = String::new();
        let mut it = s[1..].char_indices().peekable();
        while let Some((i, c)) = it.next() {
            if c == first {
                if matches!(it.peek(), Some((_, d)) if *d == first) {
                    it.next();
                    out.push(first);
                    continue;
                }
                return (!out.is_empty()).then(|| (out, &s[1 + i + 1..]));
            }
            out.push(c);
        }
        return None;
    }
    let n = s
        .find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '$'))
        .unwrap_or(s.len());
    (n > 0).then(|| (s[..n].to_string(), &s[n..]))
}

/// A DDL event whose statement is a `TRUNCATE`: as the source classified
/// it (a MySQL or MariaDB DDL event of scope `same_shape`, which only a
/// truncate has), else by its text after leading comments.
pub(crate) fn is_truncate_ddl(e: &Event) -> bool {
    let Some(ddl) = e.ddl.as_ref() else {
        return false;
    };
    if ddl["scope"].as_str() == Some("same_shape") {
        return true;
    }
    ddl["sql"].as_str().is_some_and(|sql| {
        skip_comments(sql)
            .get(..8)
            .is_some_and(|w| w.eq_ignore_ascii_case("truncate"))
    })
}

/// `sql` without its leading whitespace and comments (`/* */`, `-- `,
/// `#`). A versioned comment (`/*!`) is code, not a comment: kept.
fn skip_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    loop {
        if rest.starts_with("/*") && !rest.starts_with("/*!") {
            match rest[2..].find("*/") {
                Some(end) => rest = rest[2 + end + 2..].trim_start(),
                None => return rest,
            }
        } else if rest.starts_with('#')
            || (rest.starts_with("--")
                && rest[2..].starts_with(|c: char| c.is_whitespace()))
        {
            match rest.find('\n') {
                Some(end) => rest = rest[end + 1..].trim_start(),
                None => return "",
            }
        } else {
            return rest;
        }
    }
}
