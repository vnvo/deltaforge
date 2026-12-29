//! Saved pipeline definitions (`pipelines.v1` in the state store).
//!
//! A pipeline made, changed, paused, stopped or deleted through the API
//! stays that way after a restart or a takeover. One record for each
//! pipeline name:
//!
//! - an `api` record holds the spec the API accepted and its run state;
//! - a `config` record holds the run state of a pipeline from the config
//!   file and, when the API patched it, its overlay
//!   ([`crate::config_overlay`]); the file holds the spec.
//!
//! Every write goes through the state backend, which the store gate fences
//! on the holder's epoch: a server that lost the gate cannot write here.

use anyhow::{Context, Result, bail};
use deltaforge_config::PipelineSpec;
use rest_api::PipelineAPIError;
use rest_api::pipelines::{
    PipeInfo, PipelineHold, PipelineOverlay, SaveOptions,
};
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
    /// From the config file: the record holds the run state and an
    /// optional overlay.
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
    /// The saved API patch of a `config` pipeline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay: Option<Overlay>,
}

/// The saved API patch of a config-file pipeline.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Overlay {
    /// One patch in the PATCH merge dialect, from the file spec to the
    /// effective spec.
    pub patch: serde_json::Value,
    /// [`crate::config_overlay::digest`] of the file spec it was made on.
    pub base: String,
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
            overlay: None,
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
            overlay: None,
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
        (Origin::Api, Some(_)) if rec.overlay.is_some() => bail!(
            "the saved pipeline record '{key}' is from the API but has an overlay"
        ),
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
    /// Registered stopped, not started, until an operator acts.
    pub hold: Option<PipelineHold>,
}

fn hold(code: &str, message: String) -> PipelineHold {
    PipelineHold {
        code: code.to_string(),
        message,
    }
}

fn overlay_error(code: &'static str, message: String) -> PipelineAPIError {
    PipelineAPIError::ConfigOverlay { code, message }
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
        if self.config_specs.read().contains_key(name) {
            Origin::Config
        } else {
            Origin::Api
        }
    }

    fn config_spec(&self, name: &str) -> Option<PipelineSpec> {
        self.config_specs.read().get(name).cloned()
    }

    /// Refuse a delete of a config-file pipeline: the file would bring it
    /// back at the next start.
    pub(crate) fn refuse_config_delete(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        if self.origin_of(name) == Origin::Config {
            return Err(PipelineAPIError::ConfigManaged(format!(
                "pipeline '{name}' comes from the config file and cannot be \
                 deleted through the API: the next start would bring it back. \
                 Remove it from the config file instead"
            )));
        }
        Ok(())
    }

    /// Refuse a lifecycle change of a held pipeline: only `reset` (and
    /// `rebase` for a drift) releases it.
    pub(crate) fn refuse_held(
        &self,
        name: &str,
    ) -> Result<(), PipelineAPIError> {
        let Some(h) = self.holds.read().get(name).cloned() else {
            return Ok(());
        };
        let code = match h.code.as_str() {
            "config_drift" => "config_drift",
            "config_overlay_invalid" => "config_overlay_invalid",
            _ => "config_name_conflict",
        };
        Err(overlay_error(
            code,
            format!(
                "pipeline '{name}' is held ({}): {} Use POST \
                 /pipelines/{name}/reset or /rebase first",
                h.code, h.message
            ),
        ))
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

    /// `PATCH`: save the merged spec of an API pipeline, or the overlay of
    /// a config pipeline, before it restarts.
    pub(crate) async fn save_patched(
        &self,
        spec: &PipelineSpec,
        opts: SaveOptions,
    ) -> Result<(), PipelineAPIError> {
        if let Some(file) = self.config_spec(&spec.metadata.name) {
            return self.save_overlay(&file, spec, opts).await;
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

    /// Save the overlay that turns the config file spec `file` into
    /// `effective`. Only the overlay is checked for inline secrets: the
    /// file's own values never go to the store.
    async fn save_overlay(
        &self,
        file: &PipelineSpec,
        effective: &PipelineSpec,
        opts: SaveOptions,
    ) -> Result<(), PipelineAPIError> {
        let name = &effective.metadata.name;
        let patch = crate::config_overlay::overlay_for(file, effective)
            .map_err(|m| {
                overlay_error(
                    "overlay_unrepresentable",
                    format!("pipeline '{name}': {m}"),
                )
            })?;
        let secrets = patch
            .as_ref()
            .map(deltaforge_config::inline_secret_fields_in)
            .unwrap_or_default();
        if !secrets.is_empty() {
            if !opts.unsafe_store_secrets {
                return Err(PipelineAPIError::InlineSecret { fields: secrets });
            }
            tracing::warn!(
                pipeline = %name, fields = %secrets.join(", "),
                "saving inline secrets of an overlay in clear text in the \
                 state store (unsafe_store_secrets=true)"
            );
        }
        let store = self.pipeline_store();
        let mut rec = store
            .get(name)
            .await
            .map_err(save_failed)?
            .unwrap_or_else(|| PipelineRecord::config(name, RunState::Running));
        rec.state = RunState::Running;
        rec.inline_secrets = secrets;
        rec.overlay = patch.map(|patch| Overlay {
            patch,
            base: crate::config_overlay::digest(file),
        });
        let rec = store.put(rec).await.map_err(save_failed)?;
        self.note_overlay(name, file, rec.overlay.as_ref());
        self.refresh_stored_secrets_gauge().await;
        Ok(())
    }

    /// Keep the overlay view of `GET /pipelines` current.
    fn note_overlay(
        &self,
        name: &str,
        file: &PipelineSpec,
        overlay: Option<&Overlay>,
    ) {
        let mut overlays = self.overlays.write();
        match overlay {
            Some(o) => {
                overlays.insert(
                    name.to_string(),
                    PipelineOverlay {
                        fields: crate::config_overlay::fields(&o.patch),
                        base_digest: o.base.clone(),
                        file_digest: crate::config_overlay::digest(file),
                    },
                );
            }
            None => {
                overlays.remove(name);
            }
        }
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
    /// (in their saved run state, with their overlay), then the saved API
    /// pipelines.
    ///
    /// A config pipeline is held (registered stopped, not started) when:
    /// - the file changed under its overlay (`config_drift`);
    /// - its overlay does not apply to the file (`config_overlay_invalid`);
    /// - a saved API pipeline has its name (`config_name_conflict`).
    ///
    /// The other pipelines start. A saved state of a name no longer in the
    /// config file is removed.
    pub async fn startup_plan(
        &self,
        config: Vec<PipelineSpec>,
    ) -> Result<Vec<Restore>> {
        use crate::config_overlay::{apply, digest};
        let store = self.pipeline_store();
        let records = store.load_all().await?;
        *self.config_specs.write() = config
            .iter()
            .map(|s| (s.metadata.name.clone(), s.clone()))
            .collect();
        let in_config = |n: &str| config.iter().any(|s| s.metadata.name == n);

        let mut config_recs = std::collections::HashMap::new();
        let mut conflicts = std::collections::HashSet::new();
        let mut saved = Vec::new();
        for rec in records {
            match rec.origin {
                Origin::Config if !in_config(&rec.name) => {
                    tracing::info!(
                        pipeline = %rec.name,
                        "removing the saved state of a pipeline that is no \
                         longer in the config file"
                    );
                    store.remove(&rec.name).await?;
                }
                Origin::Config => {
                    config_recs.insert(rec.name.clone(), rec);
                }
                Origin::Api if in_config(&rec.name) => {
                    conflicts.insert(rec.name.clone());
                }
                Origin::Api => saved.push(Restore {
                    spec: rec
                        .spec
                        .expect("decode checks an API record has a spec"),
                    origin: Origin::Api,
                    state: rec.state,
                    hold: None,
                }),
            }
        }

        let mut plan = Vec::new();
        for file in config {
            let name = file.metadata.name.clone();
            let rec = config_recs.get(&name);
            let state = rec.map_or(RunState::Running, |r| r.state);
            let held = |code: &str, message: String| Restore {
                spec: file.clone(),
                origin: Origin::Config,
                state,
                hold: Some(hold(code, message)),
            };
            if conflicts.contains(&name) {
                plan.push(held(
                    "config_name_conflict",
                    format!(
                        "the config file and a pipeline saved through the \
                         API both have the name '{name}', so neither starts. \
                         Reset it to run the config file spec (this deletes \
                         the saved API pipeline), or remove the name from \
                         the config file and restart to keep the saved one."
                    ),
                ));
                continue;
            }
            let overlay = rec.and_then(|r| r.overlay.as_ref());
            self.note_overlay(&name, &file, overlay);
            let Some(o) = overlay else {
                plan.push(Restore {
                    spec: file,
                    origin: Origin::Config,
                    state,
                    hold: None,
                });
                continue;
            };
            let file_digest = digest(&file);
            if file_digest != o.base {
                plan.push(held(
                    "config_drift",
                    format!(
                        "the config file spec changed under the saved API \
                         patch of '{name}' (overlay made on {}, file is now \
                         {file_digest}). Reset it to run the new file spec, \
                         or rebase it to apply the saved patch on the new \
                         file spec.",
                        o.base
                    ),
                ));
                continue;
            }
            match apply(&file, &o.patch) {
                Ok(spec) => plan.push(Restore {
                    spec,
                    origin: Origin::Config,
                    state,
                    hold: None,
                }),
                Err(e) => plan.push(held(
                    "config_overlay_invalid",
                    format!(
                        "the saved API patch of '{name}' does not apply to \
                         the config file spec: {e}. Reset it to run the file \
                         spec."
                    ),
                )),
            }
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
        if let Some(h) = r.hold {
            tracing::error!(
                pipeline = %name, code = %h.code, reason = %h.message,
                "a pipeline from the config file is held: it does not start \
                 until it is reset or rebased"
            );
            self.holds.write().insert(name.clone(), h);
            return Ok(self.held_runtime(name, r.spec));
        }
        let started = match r.state {
            RunState::Running => {
                self.start_pipeline_locked_in(r.spec.clone(), false).await
            }
            // Paused: registered without tasks, so it connects nothing (no
            // source connection, no slot, no sink) until it is resumed.
            RunState::Paused => {
                Ok(self.dormant_paused_runtime(name.clone(), r.spec.clone()))
            }
            RunState::Stopped => {
                Ok(self.held_runtime(name.clone(), r.spec.clone()))
            }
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
                Ok(self.held_runtime(name, r.spec))
            }
        }
    }

    /// Register `spec` paused, without tasks: a resume starts it (see
    /// [`PipelineRuntime::is_dormant`]).
    fn dormant_paused_runtime(
        &self,
        name: String,
        spec: PipelineSpec,
    ) -> PipeInfo {
        let incidents =
            crate::incidents::IncidentStore::new(self.backend.clone(), &name);
        let mut runtime = PipelineRuntime::held(spec, incidents);
        runtime.status = crate::pipeline_manager::PipelineStatus::Paused;
        self.register(name, runtime)
    }

    /// Register `spec` stopped, without tasks.
    fn held_runtime(&self, name: String, spec: PipelineSpec) -> PipeInfo {
        let incidents =
            crate::incidents::IncidentStore::new(self.backend.clone(), &name);
        self.register(name, PipelineRuntime::held(spec, incidents))
    }

    /// Stop `name` and bring `spec` up in `state` (stopped = registered
    /// without tasks). Clears its hold and restore error.
    pub(crate) async fn restart_in(
        &self,
        name: &str,
        spec: PipelineSpec,
        state: RunState,
    ) -> Result<PipeInfo, PipelineAPIError> {
        self.stop_pipeline_locked(name).await?;
        self.holds.write().remove(name);
        self.restore_errors.write().remove(name);
        let started = match state {
            RunState::Running => {
                self.start_pipeline_locked_in(spec.clone(), false).await
            }
            RunState::Paused => {
                return Ok(self.dormant_paused_runtime(name.to_string(), spec));
            }
            RunState::Stopped => {
                return Ok(self.held_runtime(name.to_string(), spec));
            }
        };
        if let Err(e) = &started {
            // Keep it visible and resumable: registered stopped, with why.
            self.restore_errors
                .write()
                .insert(name.to_string(), e.to_string());
            if !self.pipelines.read().contains_key(name) {
                self.held_runtime(name.to_string(), spec);
            }
        }
        started
    }

    /// The binding check of a PATCH, for a spec that replaces the
    /// registered one: before anything is saved or stopped.
    async fn check_replacement(
        &self,
        name: &str,
        new: &PipelineSpec,
    ) -> Result<(), PipelineAPIError> {
        let current =
            self.pipelines
                .read()
                .get(name)
                .map(|r| r.spec.clone())
                .ok_or_else(|| PipelineAPIError::NotFound(name.to_string()))?;
        crate::state_binding::check_patch(&self.backend, &current, new)
            .await
            .map_err(crate::pipeline_manager::binding_api_error)
    }

    fn config_only(
        &self,
        name: &str,
    ) -> Result<PipelineSpec, PipelineAPIError> {
        self.require_registered(name)?;
        self.config_spec(name).ok_or_else(|| {
            PipelineAPIError::Conflict(format!(
                "pipeline '{name}' was made through the API, not from the \
                 config file: it has no overlay"
            ))
        })
    }

    /// `POST /pipelines/{name}/reset`: remove the overlay (or, on a name
    /// conflict, the saved API pipeline) and run the config file spec in
    /// the saved run state. The record is written before the restart.
    pub(crate) async fn reset_overlay(
        &self,
        name: &str,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;
        let file = self.config_only(name)?;
        let held = self.holds.read().contains_key(name);
        if held || self.overlays.read().contains_key(name) {
            self.check_replacement(name, &file).await?;
        }
        let store = self.pipeline_store();
        let state = match store.get(name).await.map_err(save_failed)? {
            Some(rec) if rec.origin == Origin::Api => {
                tracing::warn!(
                    pipeline = %name,
                    "reset: deleting the saved API pipeline that has the name \
                     of a config file pipeline"
                );
                store.remove(name).await.map_err(save_failed)?;
                RunState::Running
            }
            Some(mut rec) if rec.overlay.is_some() || held => {
                rec.overlay = None;
                rec.inline_secrets.clear();
                let state = rec.state;
                store.put(rec).await.map_err(save_failed)?;
                state
            }
            Some(_) | None if !held => {
                return self
                    .pipelines
                    .read()
                    .get(name)
                    .map(|r| r.info())
                    .ok_or_else(|| PipelineAPIError::NotFound(name.into()));
            }
            Some(rec) => rec.state,
            None => RunState::Running,
        };
        self.note_overlay(name, &file, None);
        self.refresh_stored_secrets_gauge().await;
        self.restart_in(name, file, state).await
    }

    /// `POST /pipelines/{name}/rebase`: apply the saved overlay on the
    /// config file spec this server loaded, save it with the new base, and
    /// run the result in the saved run state.
    pub(crate) async fn rebase_overlay(
        &self,
        name: &str,
    ) -> Result<PipeInfo, PipelineAPIError> {
        let _lifecycle = self.lifecycle.lock().await;
        self.refuse_while_recovering(name).await?;
        let file = self.config_only(name)?;
        let store = self.pipeline_store();
        let mut rec = match store.get(name).await.map_err(save_failed)? {
            Some(rec)
                if rec.origin == Origin::Config && rec.overlay.is_some() =>
            {
                rec
            }
            Some(rec) if rec.origin == Origin::Api => {
                return Err(overlay_error(
                    "config_name_conflict",
                    format!(
                        "pipeline '{name}' has a name conflict, not an \
                         overlay: reset it, or remove the name from the \
                         config file"
                    ),
                ));
            }
            _ => {
                return Err(PipelineAPIError::Conflict(format!(
                    "pipeline '{name}' has no saved overlay to rebase"
                )));
            }
        };
        let overlay = rec.overlay.clone().expect("matched above");
        let effective = crate::config_overlay::apply(&file, &overlay.patch)
            .map_err(|e| {
                overlay_error(
                    "config_overlay_invalid",
                    format!(
                        "the saved API patch of '{name}' does not apply to \
                         the config file spec: {e}. Reset it instead"
                    ),
                )
            })?;
        effective
            .spec
            .metrics
            .per_table
            .validate()
            .map_err(PipelineAPIError::BadRequest)?;
        crate::pipeline_metrics::check(&effective)
            .map_err(PipelineAPIError::BadRequest)?;
        self.check_replacement(name, &effective).await?;
        rec.overlay = Some(Overlay {
            patch: overlay.patch,
            base: crate::config_overlay::digest(&file),
        });
        let state = rec.state;
        let rec = store.put(rec).await.map_err(save_failed)?;
        self.note_overlay(name, &file, rec.overlay.as_ref());
        self.restart_in(name, effective, state).await
    }

    pub(crate) fn hold_of(&self, name: &str) -> Option<PipelineHold> {
        self.holds.read().get(name).cloned()
    }

    pub(crate) fn overlay_of(&self, name: &str) -> Option<PipelineOverlay> {
        self.overlays.read().get(name).cloned()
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
        bare_runtime, failing_spec, sample_spec, spec_dead,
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

    /// Bring up a whole startup plan, as the server start does.
    async fn boot(
        m: &crate::pipeline_manager::PipelineManager,
        config: Vec<PipelineSpec>,
    ) -> Vec<Restore> {
        let plan = m.startup_plan(config).await.unwrap();
        for r in plan.clone() {
            m.restore(r).await.expect("restore");
        }
        plan
    }

    fn batch_patch(n: u64) -> serde_json::Value {
        serde_json::json!({"spec": {"batch": {"max_events": n}}})
    }

    fn max_events(
        m: &crate::pipeline_manager::PipelineManager,
        n: &str,
    ) -> Option<usize> {
        m.get_pipeline(n)
            .and_then(|s| s.spec.spec.batch.as_ref().and_then(|b| b.max_events))
    }

    fn hold_code(
        m: &crate::pipeline_manager::PipelineManager,
        name: &str,
    ) -> Option<String> {
        m.hold_of(name).map(|h| h.code)
    }

    /// A new manager on the same store: a restart or a takeover.
    fn restart(
        m: &crate::pipeline_manager::PipelineManager,
    ) -> crate::pipeline_manager::PipelineManager {
        let mut n = crate::pipeline_manager::PipelineManager::for_testing();
        n.backend = m.backend.clone();
        n
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_config_name_saved_from_the_api_is_held_and_reset_takes_the_file()
    {
        let (m, s) = manager();
        s.put(PipelineRecord::api(sample_spec("x"), RunState::Running))
            .await
            .unwrap();
        boot(&m, vec![spec_dead("x")]).await;
        assert_eq!(hold_code(&m, "x").as_deref(), Some("config_name_conflict"));
        assert_eq!(m.get("x").await.unwrap().status, "stopped");
        let Err(PipelineAPIError::ConfigOverlay { code, .. }) =
            m.resume("x").await
        else {
            panic!("a held pipeline must not resume");
        };
        assert_eq!(code, "config_name_conflict");
        assert!(matches!(
            m.delete("x").await,
            Err(PipelineAPIError::ConfigManaged(_))
        ));

        m.reset("x").await.unwrap();
        assert!(hold_code(&m, "x").is_none());
        assert!(
            s.get("x").await.unwrap().is_none(),
            "the API record is gone"
        );
        assert_ne!(m.get("x").await.unwrap().status, "stopped");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_patch_of_a_config_pipeline_is_saved_as_an_overlay_and_restored()
    {
        let (m, s) = manager();
        boot(&m, vec![spec_dead("c")]).await;
        m.patch("c", batch_patch(77), SaveOptions::default())
            .await
            .unwrap();
        let rec = s.get("c").await.unwrap().unwrap();
        assert_eq!(rec.origin, Origin::Config);
        assert!(rec.spec.is_none(), "only the overlay is saved");
        let o = rec.overlay.expect("an overlay");
        assert_eq!(o.patch, batch_patch(77));
        assert_eq!(o.base, crate::config_overlay::digest(&spec_dead("c")));
        let shown = m.get("c").await.unwrap().overlay.expect("shown");
        assert_eq!(shown.fields, ["spec.batch.max_events"]);

        // The next start (same file) runs the patched spec.
        let n = restart(&m);
        boot(&n, vec![spec_dead("c")]).await;
        assert_eq!(max_events(&n, "c"), Some(77));
        assert!(hold_code(&n, "c").is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_overlay_with_an_inline_secret_is_refused_unless_allowed() {
        let (m, s) = manager();
        boot(&m, vec![spec_dead("c")]).await;
        let dsn = serde_json::json!({"spec": {"source": {"config": {
            "dsn": "mysql://root:other@127.0.0.1:59998/db"}}}});
        let Err(PipelineAPIError::InlineSecret { fields }) =
            m.patch("c", dsn.clone(), SaveOptions::default()).await
        else {
            panic!("an overlay with a password must be refused");
        };
        assert_eq!(fields, ["spec.source.config.dsn"]);
        assert!(s.get("c").await.unwrap().is_none(), "nothing is saved");

        // The file's own DSN password is not an inline secret of the
        // overlay: a patch of another field is accepted.
        m.patch("c", batch_patch(5), SaveOptions::default())
            .await
            .unwrap();
        m.patch("c", dsn, allow()).await.unwrap();
        let rec = s.get("c").await.unwrap().unwrap();
        assert_eq!(rec.inline_secrets, ["spec.source.config.dsn"]);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_patch_back_to_the_file_removes_the_overlay() {
        let (m, s) = manager();
        let file = spec_dead("c");
        let before = file.spec.batch.as_ref().and_then(|b| b.max_events);
        boot(&m, vec![file]).await;
        m.patch("c", batch_patch(77), SaveOptions::default())
            .await
            .unwrap();
        m.patch(
            "c",
            serde_json::json!({"spec": {"batch": {"max_events": before}}}),
            SaveOptions::default(),
        )
        .await
        .unwrap();
        assert!(s.get("c").await.unwrap().unwrap().overlay.is_none());
        assert!(m.get("c").await.unwrap().overlay.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_change_under_an_overlay_holds_it_until_reset_or_rebase() {
        let (m, s) = manager();
        boot(&m, vec![spec_dead("c")]).await;
        m.patch("c", batch_patch(77), SaveOptions::default())
            .await
            .unwrap();
        m.pause("c").await.unwrap();

        // The file changes a field outside the retained-state binding.
        let mut file2 = spec_dead("c");
        file2.metadata.labels.insert("env".into(), "other".into());
        let n = restart(&m);
        boot(&n, vec![file2.clone()]).await;
        assert_eq!(hold_code(&n, "c").as_deref(), Some("config_drift"));
        let info = n.get("c").await.unwrap();
        assert_eq!(info.status, "stopped");
        let shown = info.overlay.expect("the overlay is shown");
        assert_ne!(shown.base_digest, shown.file_digest);
        for refused in [
            n.resume("c").await.map(|_| ()),
            n.patch("c", batch_patch(1), SaveOptions::default())
                .await
                .map(|_| ()),
        ] {
            assert!(
                matches!(&refused, Err(PipelineAPIError::ConfigOverlay { code, .. }) if *code == "config_drift"),
                "{refused:?}"
            );
        }

        // Rebase: the saved patch on the new file, in the saved state.
        let info = n.rebase("c").await.unwrap();
        assert_eq!(info.status, "paused");
        assert!(hold_code(&n, "c").is_none());
        assert_eq!(max_events(&n, "c"), Some(77));
        assert_eq!(
            n.get_pipeline("c").unwrap().spec.metadata.labels["env"],
            "other"
        );
        let o = s.get("c").await.unwrap().unwrap().overlay.unwrap();
        assert_eq!(o.base, crate::config_overlay::digest(&file2));

        // Another file change, then reset: the file spec, no overlay.
        let mut file3 = file2.clone();
        file3.metadata.labels.insert("env".into(), "third".into());
        let k = restart(&n);
        boot(&k, vec![file3]).await;
        assert_eq!(hold_code(&k, "c").as_deref(), Some("config_drift"));
        let info = k.reset("c").await.unwrap();
        assert_eq!(info.status, "paused");
        assert!(hold_code(&k, "c").is_none());
        assert_eq!(
            max_events(&k, "c"),
            spec_dead("c").spec.batch.and_then(|b| b.max_events)
        );
        let rec = s.get("c").await.unwrap().unwrap();
        assert!(rec.overlay.is_none());
        assert_eq!(rec.state, RunState::Paused);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_rebase_that_the_retained_state_refuses_changes_nothing() {
        let (m, s) = manager();
        boot(&m, vec![spec_dead("c")]).await;
        m.patch("c", batch_patch(77), SaveOptions::default())
            .await
            .unwrap();
        let before = s.get("c").await.unwrap().unwrap();

        // The tenant is part of the retained-state binding.
        let mut file2 = spec_dead("c");
        file2.metadata.tenant = "other".into();
        let n = restart(&m);
        boot(&n, vec![file2]).await;
        let err = n.rebase("c").await.map(|_| ()).expect_err("refused");
        assert!(
            matches!(&err, PipelineAPIError::RetainedState { .. }),
            "{err:?}"
        );
        assert_eq!(hold_code(&n, "c").as_deref(), Some("config_drift"));
        let after = s.get("c").await.unwrap().unwrap();
        assert_eq!(after.revision, before.revision, "nothing saved");
        assert_eq!(after.overlay, before.overlay);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reset_and_rebase_refuse_an_api_pipeline_and_a_missing_overlay() {
        let (m, s) = manager();
        boot(&m, vec![spec_dead("c")]).await;
        s.put(PipelineRecord::api(sample_spec("a"), RunState::Running))
            .await
            .unwrap();
        m.pipelines
            .write()
            .insert("a".into(), bare_runtime(sample_spec("a"), None));
        assert!(matches!(
            m.reset("a").await,
            Err(PipelineAPIError::Conflict(_))
        ));
        assert!(matches!(
            m.rebase("c").await,
            Err(PipelineAPIError::Conflict(_))
        ));
        // Reset with no overlay and no hold changes nothing.
        m.reset("c").await.unwrap();
        assert!(s.get("c").await.unwrap().is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_saved_pipeline_that_cannot_start_stays_stopped_with_its_error() {
        let (m, _) = manager();
        let info = m
            .restore(Restore {
                spec: failing_spec("p", None),
                origin: Origin::Api,
                state: RunState::Running,
                hold: None,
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
                hold: None,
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
                hold: None,
            })
            .await
            .unwrap();
        assert_eq!(info.status, "stopped");
        assert!(m.get("p").await.unwrap().restore_error.is_none());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_config_pipeline_cannot_be_deleted_but_an_api_pipeline_can() {
        let (m, s) = manager();
        m.startup_plan(vec![sample_spec("c")]).await.unwrap();
        m.pipelines
            .write()
            .insert("c".into(), bare_runtime(sample_spec("c"), None));
        match m.delete("c").await {
            Err(PipelineAPIError::ConfigManaged(msg)) => {
                assert!(msg.contains("config file"), "{msg}")
            }
            other => panic!("expected ConfigManaged, got {other:?}"),
        }
        assert!(m.get_pipeline("c").is_some());
        s.put(PipelineRecord::api(sample_spec("a"), RunState::Running))
            .await
            .unwrap();
        m.pipelines
            .write()
            .insert("a".into(), bare_runtime(sample_spec("a"), None));
        m.delete("a").await.unwrap();
    }
}
