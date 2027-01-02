mod auto_restart;
pub mod config_overlay;
pub mod contracts;
pub mod coordinator;
pub mod destination_ownership;
pub mod dlq;
pub mod incidents;
pub mod k8s_role;
pub mod pg_publication_cli;
pub mod pipeline_manager;
pub mod pipeline_metrics;
pub mod pipeline_store;
pub mod preflight;
pub mod promoted_store;
pub mod recover_cli;
pub mod recovery;
pub mod recovery_adopt_timeline;
pub mod recovery_publication;
pub mod recovery_resnapshot;
pub mod replay_controller;
pub mod replay_gate;
pub mod replay_job;
pub mod replay_journal;
pub mod replay_worker;
mod schema_api;
pub mod schema_context;
pub mod schema_migrate;
mod schema_provider;
mod sensing_api;
pub mod sensing_changes;
pub mod state_binding;
pub mod storage_secrets;
pub mod store_pressure;
#[cfg(test)]
mod test_traces;

pub use schema_provider::{
    ArcSchemaProvider, AvroSchemaProviderImpl, ColumnSchemaInfo,
    SchemaLoaderAdapter, SchemaLookupError, SchemaProvider, TableSchemaInfo,
    build_arrow_schema_resolver, is_json_type, might_be_json,
};

pub use coordinator::{
    CommitCpFn, Coordinator, ProcessBatchFn, ProcessedBatch, SchemaSensorState,
    build_batch_processor, build_commit_fn,
};

pub use pipeline_manager::PipelineManager;
pub use schema_api::SchemaApi;
pub use sensing_api::SensingApi;

/// Exit status of a process that lost the store gate: another holder took
/// the store, or this one could not prove in time that it still holds it.
pub const EXIT_STORE_GATE_LOST: i32 = 75;

/// Stop this process at once after losing the store gate. No graceful
/// shutdown: it would write state the new holder owns (the store fences
/// those writes, and stopping keeps destinations from receiving more). The
/// supervisor's restart goes through a normal acquisition.
pub fn store_gate_lost(reason: String) {
    tracing::error!(
        reason,
        exit_status = EXIT_STORE_GATE_LOST,
        "lost the store gate; stopping at once"
    );
    std::process::exit(EXIT_STORE_GATE_LOST);
}
