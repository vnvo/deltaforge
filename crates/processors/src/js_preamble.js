function route(ev, opts) { ev.__routing = opts; }
// Declare explicit lineage for a newly-created (derived) event. `parent` is an
// input event (or its id string); `output` is the new event object. The Rust
// bridge reads `__df_parent`, mints a stable synthetic id, and strips it.
function derive(parent, output) {
    output.__df_parent =
        (parent && typeof parent === 'object') ? parent.__df_id : parent;
    return output;
}
// The batch grouped by source transaction, in source order:
// [{id, split, events}]. A batch holds whole transactions when
// batch.respect_source_tx is on (the default), except a transaction above
// the transaction cap with oversized_tx: split: its groups have split true
// and hold only a piece of it. An event outside a transaction (a snapshot
// row) is a group of its own with id null.
function transactions(events) {
    const out = [];
    for (const ev of events) {
        const id = ev.transaction ? ev.transaction.id : null;
        const split = !!(ev.transaction && ev.transaction.split);
        const last = out[out.length - 1];
        if (id !== null && last && last.id === id) last.events.push(ev);
        else out.push({ id, split, events: [ev] });
    }
    return out;
}
function __df_setup(events, existingRouting) {
    for (let i = 0; i < events.length; i++) {
        const ev = events[i];
        if (existingRouting[i]) ev.__routing = existingRouting[i];
        ev.route = (opts) => { ev.__routing = opts; };
    }
}
