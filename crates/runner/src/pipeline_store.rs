//! Saved pipeline definitions (`pipelines.v1` in the state store).
//!
//! A pipeline made, changed, paused, stopped or deleted through the API
//! stays that way after a restart or a takeover. One record for each
//! pipeline name:
//!
//! - an `api` record holds the spec the API accepted and its run state;
//! - a `config` record holds only the run state of a pipeline from the
//!   config file (the file holds its spec).
//!
//! Every write goes through the state backend, which the store gate fences
//! on the holder's epoch: a server that lost the gate cannot write here.

use anyhow::{Context, Result, bail};
use deltaforge_config::PipelineSpec;
use rest_api::PipelineAPIError;
use rest_api::pipelines::{PipeInfo, SaveOptions};
use serde::{Deserialize, Serialize};
use storage::ArcStorageBackend;

use crate::pipeline_manager::{PipelineManager, PipelineRuntime};

/// The namespace of the records.
pub const NS: &str = "pipelines.v1";
/// Schema version of a record.
pub const RECORD_VERSION: u32 = 1;

/// Where the spec of a pipeline comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Origin {
    /// Made through the API: the record holds the spec.
    Api,
    /// From the config file: the record holds only the run state.
    Config,
}

/// The run state an operator set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Running,
    Paused,
    Stopped,
}

/// The saved definition of one pipeline.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PipelineRecord {
    pub record_version: u32,
    pub name: String,
    pub origin: Origin,
    /// The spec of an `api` pipeline; `None` for a `config` pipeline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<PipelineSpec>,
    pub state: RunState,
    /// Raised by 1 at each write of this name.
    pub revision: u64,
    pub updated_at_ms: u64,
    /// The spec fields saved in clear text because the caller accepted it
    /// (`?unsafe_store_secrets=true`); paths, never values.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inline_secrets: Vec<String>,
}

impl PipelineRecord {
    /// A record of an API pipeline.
    pub fn api(spec: PipelineSpec, state: RunState) -> Self {
        let inline_secrets = deltaforge_config::inline_secret_fields(&spec);
        Self {
            record_version: RECORD_VERSION,
            name: spec.metadata.name.clone(),
            origin: Origin::Api,
            spec: Some(spec),
            state,
            revision: 0,
            updated_at_ms: 0,
            inline_secrets,
        }
    }

    /// A record of a config-file pipeline (its run state only).
    pub fn config(name: &str, state: RunState) -> Self {
        Self {
            record_version: RECORD_VERSION,
            name: name.to_string(),
            origin: Origin::Config,
            spec: None,
            state,
            revision: 0,
            updated_at_ms: 0,
            inline_secrets: Vec::new(),
        }
    }
}

/// The saved pipeline definitions of one state store.
#[derive(Clone)]
pub struct PipelineStore {
    backend: ArcStorageBackend,
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn decode(key: &str, bytes: &[u8]) -> Result<PipelineRecord> {
    let rec: PipelineRecord =
        serde_json::from_slice(bytes).with_context(|| {
            format!("the saved pipeline record '{key}' is malformed")
        })?;
    if rec.record_version != RECORD_VERSION {
        bail!(
            "the saved pipeline record '{key}' has version {}; this build \
             reads version {RECORD_VERSION}",
            rec.record_version
        );
    }
    if rec.name != key {
        bail!(
            "the saved pipeline record '{key}' names pipeline '{}'",
            rec.name
        );
    }
    match (rec.origin, &rec.spec) {
        (Origin::Api, None) => {
            bail!(
                "the saved pipeline record '{key}' is from the API but has no spec"
            )
        }
        (Origin::Api, Some(spec)) if spec.metadata.name != key => bail!(
            "the saved pipeline record '{key}' holds the spec of '{}'",
            spec.metadata.name
        ),
        (Origin::Config, Some(_)) => {
            bail!(
                "the saved pipeline record '{key}' is from the config file but has a spec"
            )
        }
        _ => Ok(rec),
    }
}

impl PipelineStore {
    pub fn new(backend: ArcStorageBackend) -> Self {
        Self { backend }
    }

    /// The record of `name`, if any. A malformed record is an error.
    pub async fn get(&self, name: &str) -> Result<Option<PipelineRecord>> {
        let bytes = self.backend.kv_get(NS, name).await.with_context(|| {
            format!("read the saved pipeline record '{name}'")
        })?;
        bytes.map(|b| decode(name, &b)).transpose()
    }

    /// Every record, sorted by name. One malformed record is an error: a
    /// start must not silently drop a saved pipeline.
    pub async fn load_all(&self) -> Result<Vec<PipelineRecord>> {
        let mut keys = self
            .backend
            .kv_list(NS, None)
            .await
            .context("list the saved pipeline records")?;
        keys.sort();
        let mut out = Vec::with_capacity(keys.len());
        for key in keys {
            if let Some(rec) = self.get(&key).await? {
                out.push(rec);
            }
        }
        Ok(out)
    }

    /// Write `rec`, one revision above the saved one; returns what was
    /// written.
    pub async fn put(&self, mut rec: PipelineRecord) -> Result<PipelineRecord> {
        let prev = self.get(&rec.name).await?.map_or(0, |r| r.revision);
        rec.record_version = RECORD_VERSION;
        rec.revision = prev + 1;
        rec.updated_at_ms = now_ms();
        let bytes = serde_json::to_vec(&rec)
            .context("serialize the pipeline record")?;
        self.backend
            .kv_put(NS, &rec.name, &bytes)
            .await
            .with_context(|| {
                format!("save the pipeline record '{}'", rec.name)
            })?;
        Ok(rec)
    }

    /// Set the run state of `name`, keeping the rest of its record. A
    /// config pipeline without a record gets one.
    pub async fn set_state(
        &self,
        name: &str,
        origin_if_new: Origin,
        state: RunState,
    ) -> Result<PipelineRecord> {
        let rec = match self.get(name).await? {
            Some(mut rec) => {
                rec.state = state;
                rec
            }
            None if origin_if_new == Origin::Config => {
                PipelineRecord::config(name, state)
            }
            None => bail!("no saved record for the API pipeline '{name}'"),
        };
        self.put(rec).await
    }

    /// Remove the record of `name` (no error when there is none).
    pub async fn remove(&self, name: &str) -> Result<()> {
        self.backend.kv_delete(NS, name).await.with_context(|| {
            format!("remove the saved pipeline record '{name}'")
        })?;
        Ok(())
    }
}

/// A pipeline the server starts, and the state it starts in.
#[derive(Debug, Clone)]
pub struct Restore {
    pub spec: PipelineSpec,
    pub origin: Origin,
    pub state: RunState,
}

fn save_failed(e: anyhow::Error) -> PipelineAPIError {
    PipelineAPIError::Failed(e.context(
        "the change was not saved in the state store, so it was not applied",
    ))
}

impl PipelineManager {
    fn pipeline_store(&self) -> PipelineStore {
        PipelineStore::new(self.backend.clone())
    }

    fn origin_of(&self, name: &str) -> Origin {
        if self.config_names.read().contains(name) {
            Origin::Config
        } else {
            Origin::Api
        }
    }

    /// Turn HA mode on (`--standby`).
    pub fn set_ha_mode(&self, on: bool) {
        self.ha_mode.store(on, std::sync::atomic::Ordering::SeqCst);
    }

    /// In HA mode, refuse a patch or delete of a config-file pipeline: the
    /// store does not keep it, so a takeover would undo it.
    pub(crate) fn refuse_config_change_in_ha_mode(
        &self,
        name: &str,
        what: &str,
    ) -> Result<(), PipelineAPIError> {
        if self.ha_mode.load(std::sync::atomic::Ordering::SeqCst)
            && self.origin_of(name) == Origin::Config
        {
            return Err(PipelineAPIError::ConfigManaged(format!(
                "pipeline '{name}' comes from the config file, and in HA mode \
                 (--standby) it cannot be {what} through the API: a takeover \
                 would undo it. Change the config file of every server \
                 instead"
            )));
        }
        Ok(())
    }

    pub(crate) fn require_registered(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        if self.pipelines.read().contains_key(name) {
            Ok(())
        } else {
            Err(PipelineAPIError::NotFound(name.to_string()))
        }
    }

    /// Refuse a spec with inline secrets unless the caller accepts clear
    /// text; the fields saved in clear text are logged (never the values).
    fn check_inline_secrets(
        spec: &PipelineSpec,
        opts: SaveOptions,
    ) -> Result<(), PipelineAPIError> {
        let fields = deltaforge_config::inline_secret_fields(spec);
        if fields.is_empty() {
            return Ok(());
        }
        if !opts.unsafe_store_secrets {
            return Err(PipelineAPIError::InlineSecret { fields });
        }
        tracing::warn!(
            pipeline = %spec.metadata.name,
            fields = %fields.join(", "),
            "saving inline secrets in clear text in the state store \
             (unsafe_store_secrets=true)"
        );
        Ok(())
    }

    /// `POST /pipelines`: save the spec, then start it. A start that fails
    /// removes the saved record again. No pipeline runs unsaved.
    pub(crate) async fn create_saved(
        &self,
        spec: PipelineSpec,
        opts: SaveOptions,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        let name = spec.metadata.name.clone();
        if self.pipelines.read().contains_key(&name) {
            return Err(PipelineAPIError::AlreadyExists(name));
        }
        Self::check_inline_secrets(&spec, opts)?;
        let store = self.pipeline_store();
        store
            .put(PipelineRecord::api(spec.clone(), RunState::Running))
            .await
            .map_err(save_failed)?;
        match self.start_pipeline_locked_in(spec, false).await {
            Ok(info) => {
                self.refresh_stored_secrets_gauge().await;
                Ok(info)
            }
            Err(e) => {
                if let Err(re) = store.remove(&name).await {
                    tracing::error!(
                        pipeline = %name, error = %format!("{re:#}"),
                        "the pipeline did not start and its saved record could \
                         not be removed: the next server start tries it again"
                    );
                }
                Err(e)
            }
        }
    }

    /// `PATCH`: save the merged spec of an API pipeline before it restarts.
    /// A config pipeline's patch is not saved: its spec is the config file.
    pub(crate) async fn save_patched(
        &self,
        spec: &PipelineSpec,
        opts: SaveOptions,
    ) -> Result<(), PipelineAPIError> {
        if self.origin_of(&spec.metadata.name) == Origin::Config {
            tracing::warn!(
                pipeline = %spec.metadata.name,
                "a patch of a pipeline from the config file is not saved: the \
                 next server start uses the config file"
            );
            return Ok(());
        }
        let store = self.pipeline_store();
        if store
            .get(&spec.metadata.name)
            .await
            .map_err(save_failed)?
            .is_none()
        {
            // Started without the API (tests, an embedded manager): there is
            // no saved definition to change.
            return Ok(());
        }
        Self::check_inline_secrets(spec, opts)?;
        store
            .put(PipelineRecord::api(spec.clone(), RunState::Running))
            .await
            .map_err(save_failed)?;
        self.refresh_stored_secrets_gauge().await;
        Ok(())
    }

    /// Save the run state an operator set, before it is applied.
    pub(crate) async fn save_state(
        &self,
        name: &str,
        state: RunState,
    ) -> Result<(), PipelineAPIError> {
        let store = self.pipeline_store();
        let result = match self.origin_of(name) {
            Origin::Config => {
                store.set_state(name, Origin::Config, state).await
            }
            Origin::Api => match store.get(name).await.map_err(save_failed)? {
                Some(_) => store.set_state(name, Origin::Api, state).await,
                // A pipeline started without the API (tests, an embedded
                // manager) has no record and nothing to save.
                None => return Ok(()),
            },
        };
        result.map(|_| ()).map_err(save_failed)
    }

    /// Remove the saved record of a pipeline that is deleted.
    pub(crate) async fn forget_saved(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        self.pipeline_store().remove(name).await.map_err(|e| {
            PipelineAPIError::Failed(e.context(
                "the saved pipeline record could not be removed; delete \
                 aborted, nothing was removed",
            ))
        })?;
        self.refresh_stored_secrets_gauge().await;
        Ok(())
    }

    async fn refresh_stored_secrets_gauge(&self) {
        if let Ok(records) = self.pipeline_store().load_all().await {
            let n = records
                .iter()
                .filter(|r| !r.inline_secrets.is_empty())
                .count();
            metrics::gauge!("deltaforge_pipelines_with_stored_secrets")
                .set(n as f64);
        }
    }

    /// The pipelines a server start brings up, in order: the config file's
    /// (in the run state saved for them), then the saved API pipelines.
    ///
    /// Fails when the config file has the name of a saved API pipeline:
    /// remove the name from the file (the saved pipeline then starts), or
    /// delete the saved pipeline. A saved state of a name no longer in the
    /// config file is removed.
    pub async fn startup_plan(
        &self,
        config: Vec<PipelineSpec>,
    ) -> Result<Vec<Restore>> {
        let store = self.pipeline_store();
        let records = store.load_all().await?;
        let names: std::collections::HashSet<String> =
            config.iter().map(|s| s.metadata.name.clone()).collect();
        *self.config_names.write() = names.clone();

        let conflicts: Vec<&str> = records
            .iter()
            .filter(|r| r.origin == Origin::Api && names.contains(&r.name))
            .map(|r| r.name.as_str())
            .collect();
        if !conflicts.is_empty() {
            bail!(
                "config_name_conflict: the config file has the names of \
                 pipelines saved through the API: {}. Remove these names \
                 from the config file (the saved pipelines then start), or \
                 start without them and delete the saved pipelines",
                conflicts.join(", ")
            );
        }
        let mut states = std::collections::HashMap::new();
        let mut plan = Vec::new();
        let mut saved = Vec::new();
        for rec in records {
            match rec.origin {
                Origin::Config if !names.contains(&rec.name) => {
                    tracing::info!(
                        pipeline = %rec.name,
                        "removing the saved state of a pipeline that is no \
                         longer in the config file"
                    );
                    store.remove(&rec.name).await?;
                }
                Origin::Config => {
                    states.insert(rec.name.clone(), rec.state);
                }
                Origin::Api => saved.push(Restore {
                    spec: rec
                        .spec
                        .expect("decode checks an API record has a spec"),
                    origin: Origin::Api,
                    state: rec.state,
                }),
            }
        }
        for spec in config {
            let state = states
                .get(&spec.metadata.name)
                .copied()
                .unwrap_or(RunState::Running);
            plan.push(Restore {
                spec,
                origin: Origin::Config,
                state,
            });
        }
        plan.extend(saved);
        self.refresh_stored_secrets_gauge().await;
        Ok(plan)
    }

    /// Start one pipeline of [`Self::startup_plan`]. A config pipeline that
    /// fails to start fails the server start (as before). A saved API
    /// pipeline that fails stays registered stopped with its
    /// `restore_error`, so the API can still resume or delete it.
    pub async fn restore(
        &self,
        r: Restore,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        let name = r.spec.metadata.name.clone();
        let started = match r.state {
            RunState::Running => {
                self.start_pipeline_locked_in(r.spec.clone(), false).await
            }
            RunState::Paused => {
                self.start_pipeline_locked_in(r.spec.clone(), true).await
            }
            RunState::Stopped => Ok(self.register(
                name.clone(),
                PipelineRuntime::held(
                    r.spec.clone(),
                    crate::incidents::IncidentStore::new(
                        self.backend.clone(),
                        &name,
                    ),
                ),
            )),
        };
        match (started, r.origin) {
            (Ok(info), _) => Ok(info),
            (Err(e), Origin::Config) => Err(e),
            (Err(e), Origin::Api) => {
                let why = e.to_string();
                tracing::error!(
                    pipeline = %name, error = %why,
                    "a saved pipeline could not start: it stays stopped until \
                     it is resumed or deleted"
                );
                self.restore_errors.write().insert(name.clone(), why);
                Ok(self.register(
                    name.clone(),
                    PipelineRuntime::held(
                        r.spec,
                        crate::incidents::IncidentStore::new(
                            self.backend.clone(),
                            &name,
                        ),
                    ),
                ))
            }
        }
    }

    /// The restore error of `name`, if its saved definition did not start.
    pub(crate) fn restore_error(&self, name: &str) -> Option<String> {
        self.restore_errors.read().get(name).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use storage::MemoryStorageBackend;

    fn spec(name: &str) -> PipelineSpec {
        serde_yaml::from_str(&format!(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{ name: {name}, tenant: t }}
spec:
  source:
    type: postgres
    config: {{ id: {name}-src, dsn: "host=db dbname=o", publication: p, slot: s, tables: [public.t] }}
  processors: []
  sinks: []
"#
        ))
        .unwrap()
    }

    fn store() -> (PipelineStore, ArcStorageBackend) {
        let backend: ArcStorageBackend = Arc::new(MemoryStorageBackend::new());
        (PipelineStore::new(backend.clone()), backend)
    }

    #[tokio::test]
    async fn a_record_round_trips_and_each_write_raises_the_revision() {
        let (s, _) = store();
        let first = s
            .put(PipelineRecord::api(spec("a"), RunState::Running))
            .await
            .unwrap();
        assert_eq!(first.revision, 1);
        let second = s
            .set_state("a", Origin::Api, RunState::Paused)
            .await
            .unwrap();
        assert_eq!(second.revision, 2);
        let got = s.get("a").await.unwrap().unwrap();
        assert_eq!(got.state, RunState::Paused);
        assert_eq!(got.origin, Origin::Api);
        assert_eq!(got.spec.unwrap().metadata.name, "a");
    }

    #[tokio::test]
    async fn load_all_lists_every_record_by_name_and_remove_drops_one() {
        let (s, _) = store();
        s.put(PipelineRecord::api(spec("b"), RunState::Running))
            .await
            .unwrap();
        s.set_state("a", Origin::Config, RunState::Stopped)
            .await
            .unwrap();
        let names: Vec<_> = s
            .load_all()
            .await
            .unwrap()
            .into_iter()
            .map(|r| r.name)
            .collect();
        assert_eq!(names, ["a", "b"]);
        s.remove("b").await.unwrap();
        s.remove("missing").await.unwrap();
        assert_eq!(s.load_all().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn an_api_pipeline_without_a_record_has_no_state_to_set() {
        let (s, _) = store();
        let err = s
            .set_state("x", Origin::Api, RunState::Paused)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("no saved record"), "{err}");
    }

    #[tokio::test]
    async fn a_malformed_or_mismatched_record_fails_the_load() {
        let (s, backend) = store();
        backend.kv_put(NS, "bad", b"{not json").await.unwrap();
        let err = s.load_all().await.unwrap_err();
        assert!(format!("{err:#}").contains("'bad' is malformed"), "{err:#}");

        let (s, backend) = store();
        let mut rec = PipelineRecord::api(spec("other"), RunState::Running);
        rec.record_version = RECORD_VERSION;
        backend
            .kv_put(NS, "named", &serde_json::to_vec(&rec).unwrap())
            .await
            .unwrap();
        let err = s.load_all().await.unwrap_err();
        assert!(
            format!("{err:#}").contains("names pipeline 'other'"),
            "{err:#}"
        );
    }

    #[test]
    fn an_api_record_lists_its_inline_secrets_by_path() {
        let mut sp = spec("a");
        if let deltaforge_config::SourceCfg::Postgres(c) = &mut sp.spec.source {
            c.dsn = Some("postgres://u:pw@db/o".into());
        }
        let rec = PipelineRecord::api(sp, RunState::Running);
        assert_eq!(rec.inline_secrets, ["spec.source.config.dsn"]);
        let text = serde_json::to_string(&PipelineRecord::config(
            "c",
            RunState::Paused,
        ))
        .unwrap();
        assert!(
            !text.contains("inline_secrets") && !text.contains("\"spec\""),
            "{text}"
        );
    }

    // ── The manager saves what the API changes ─────────────────────────────

    use crate::pipeline_manager::tests::{
        bare_runtime, failing_spec, sample_spec,
    };
    use rest_api::PipelineController;

    fn manager() -> (crate::pipeline_manager::PipelineManager, PipelineStore) {
        let m = crate::pipeline_manager::PipelineManager::for_testing();
        let s = PipelineStore::new(m.backend.clone());
        (m, s)
    }

    fn allow() -> SaveOptions {
        SaveOptions {
            unsafe_store_secrets: true,
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_api_create_with_an_inline_secret_is_refused_and_saves_nothing()
    {
        let (m, s) = manager();
        let Err(err) = m.create(sample_spec("p"), SaveOptions::default()).await
        else {
            panic!("an inline secret must be refused");
        };
        match err {
            PipelineAPIError::InlineSecret { fields } => {
                assert_eq!(fields, ["spec.source.config.dsn"])
            }
            other => panic!("expected InlineSecret, got {other:?}"),
        }
        assert!(s.get("p").await.unwrap().is_none());
        assert!(m.get_pipeline("p").is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_api_create_that_does_not_start_removes_its_record() {
        let (m, s) = manager();
        // No source DSN: the start fails after the record is written.
        assert!(m.create(failing_spec("p", None), allow()).await.is_err());
        assert!(s.get("p").await.unwrap().is_none(), "no record is left");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn pause_resume_stop_and_delete_are_saved_for_an_api_pipeline() {
        let (m, s) = manager();
        s.put(PipelineRecord::api(sample_spec("p"), RunState::Running))
            .await
            .unwrap();
        m.pipelines
            .write()
            .insert("p".into(), bare_runtime(sample_spec("p"), None));

        m.pause("p").await.unwrap();
        assert_eq!(s.get("p").await.unwrap().unwrap().state, RunState::Paused);
        m.resume("p").await.unwrap();
        assert_eq!(s.get("p").await.unwrap().unwrap().state, RunState::Running);
        m.stop("p").await.unwrap();
        assert_eq!(s.get("p").await.unwrap().unwrap().state, RunState::Stopped);
        m.delete("p").await.unwrap();
        assert!(s.get("p").await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_config_pipeline_saves_only_its_run_state() {
        let (m, s) = manager();
        m.startup_plan(vec![sample_spec("c")]).await.unwrap();
        m.pipelines
            .write()
            .insert("c".into(), bare_runtime(sample_spec("c"), None));
        m.pause("c").await.unwrap();
        let rec = s.get("c").await.unwrap().unwrap();
        assert_eq!((rec.origin, rec.state), (Origin::Config, RunState::Paused));
        assert!(rec.spec.is_none(), "the config file holds the spec");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_pipeline_started_without_the_api_gets_no_record() {
        let (m, s) = manager();
        m.pipelines
            .write()
            .insert("p".into(), bare_runtime(sample_spec("p"), None));
        m.pause("p").await.unwrap();
        assert!(s.get("p").await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_startup_plan_orders_config_then_saved_and_keeps_states() {
        let (m, s) = manager();
        s.set_state("c", Origin::Config, RunState::Paused)
            .await
            .unwrap();
        s.set_state("gone", Origin::Config, RunState::Stopped)
            .await
            .unwrap();
        s.put(PipelineRecord::api(sample_spec("a"), RunState::Stopped))
            .await
            .unwrap();

        let plan = m
            .startup_plan(vec![sample_spec("c"), sample_spec("d")])
            .await
            .unwrap();
        let got: Vec<_> = plan
            .iter()
            .map(|r| (r.spec.metadata.name.as_str(), r.origin, r.state))
            .collect();
        assert_eq!(
            got,
            [
                ("c", Origin::Config, RunState::Paused),
                ("d", Origin::Config, RunState::Running),
                ("a", Origin::Api, RunState::Stopped),
            ]
        );
        assert!(
            s.get("gone").await.unwrap().is_none(),
            "a stale config state is removed"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_config_name_that_is_saved_from_the_api_stops_the_start() {
        let (m, s) = manager();
        s.put(PipelineRecord::api(sample_spec("x"), RunState::Running))
            .await
            .unwrap();
        let err = m.startup_plan(vec![sample_spec("x")]).await.unwrap_err();
        let text = format!("{err:#}");
        assert!(
            text.contains("config_name_conflict") && text.contains("x"),
            "{text}"
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_saved_pipeline_that_cannot_start_stays_stopped_with_its_error() {
        let (m, _) = manager();
        let info = m
            .restore(Restore {
                spec: failing_spec("p", None),
                origin: Origin::Api,
                state: RunState::Running,
            })
            .await
            .unwrap();
        assert_eq!(info.status, "stopped");
        let got = m.get("p").await.unwrap();
        assert!(got.restore_error.is_some());
        // A config pipeline that cannot start still fails the start.
        assert!(
            m.restore(Restore {
                spec: failing_spec("c", None),
                origin: Origin::Config,
                state: RunState::Running,
            })
            .await
            .is_err()
        );
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_saved_stopped_pipeline_is_registered_without_starting() {
        let (m, _) = manager();
        let info = m
            .restore(Restore {
                spec: failing_spec("p", None),
                origin: Origin::Api,
                state: RunState::Stopped,
            })
            .await
            .unwrap();
        assert_eq!(info.status, "stopped");
        assert!(m.get("p").await.unwrap().restore_error.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn ha_mode_refuses_patch_and_delete_of_a_config_pipeline_only() {
        let (m, s) = manager();
        m.set_ha_mode(true);
        m.startup_plan(vec![sample_spec("c")]).await.unwrap();
        m.pipelines
            .write()
            .insert("c".into(), bare_runtime(sample_spec("c"), None));
        let patch = serde_json::json!({});
        for result in [
            m.patch("c", patch.clone(), SaveOptions::default())
                .await
                .map(|_| ()),
            m.delete("c").await,
        ] {
            match result {
                Err(PipelineAPIError::ConfigManaged(msg)) => {
                    assert!(msg.contains("config file"), "{msg}")
                }
                Err(e) => panic!("expected ConfigManaged, got {e:?}"),
                Ok(()) => panic!("expected ConfigManaged, got Ok"),
            }
        }
        // Pause and resume are saved, so HA mode allows them.
        m.pause("c").await.unwrap();
        assert_eq!(s.get("c").await.unwrap().unwrap().state, RunState::Paused);

        // An API pipeline can be deleted in HA mode.
        s.put(PipelineRecord::api(sample_spec("a"), RunState::Running))
            .await
            .unwrap();
        m.pipelines
            .write()
            .insert("a".into(), bare_runtime(sample_spec("a"), None));
        m.delete("a").await.unwrap();
    }
}
