//! Sensing API - Schema sensing endpoints.

use std::sync::Arc;

use rest_api::{
    CacheStats, InferredField, InferredSchemaDetail, InferredSchemaInfo,
    PipelineAPIError, PromotedSchemaInfo, SensingController, TableCacheStats,
};
use schema_sensing::InferredSchemaType;
use serde_json::Value;

use crate::pipeline_manager::PipelineManager;

/// Newtype wrapper providing SensingController implementation.
#[derive(Clone)]
pub struct SensingApi(pub Arc<PipelineManager>);

impl SensingApi {
    pub fn new(manager: Arc<PipelineManager>) -> Self {
        Self(manager)
    }
}

#[async_trait::async_trait]
impl SensingController for SensingApi {
    async fn list_inferred(
        &self,
        pipeline: &str,
    ) -> Result<Vec<InferredSchemaInfo>, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let guard = sensor_state.sensor().lock();

        // Use all_snapshots() which has all the info we need
        Ok(guard
            .all_snapshots()
            .into_iter()
            .map(|s| InferredSchemaInfo {
                table: s.table,
                fingerprint: s.fingerprint,
                sequence: s.sequence,
                event_count: s.event_count,
                stabilized: s.stabilized,
                first_seen: s.first_seen,
                last_seen: s.last_seen,
            })
            .collect())
    }

    async fn get_inferred(
        &self,
        pipeline: &str,
        table: &str,
    ) -> Result<InferredSchemaDetail, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let guard = sensor_state.sensor().lock();

        let snapshot = guard.get_snapshot(table).ok_or_else(|| {
            PipelineAPIError::NotFound(format!("schema for table {}", table))
        })?;

        // Extract field info from the inferred schema
        let fields = extract_fields_from_schema(&snapshot.schema);

        Ok(InferredSchemaDetail {
            table: snapshot.table,
            fingerprint: snapshot.fingerprint,
            sequence: snapshot.sequence,
            event_count: snapshot.event_count,
            stabilized: snapshot.stabilized,
            fields,
            first_seen: snapshot.first_seen,
            last_seen: snapshot.last_seen,
        })
    }

    async fn export_json_schema(
        &self,
        pipeline: &str,
        table: &str,
    ) -> Result<Value, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let guard = sensor_state.sensor().lock();

        let json_schema = guard.to_json_schema(table).ok_or_else(|| {
            PipelineAPIError::NotFound(format!("schema for table {}", table))
        })?;

        serde_json::to_value(json_schema)
            .map_err(|e| PipelineAPIError::Failed(e.into()))
    }

    async fn get_cache_stats(
        &self,
        pipeline: &str,
    ) -> Result<CacheStats, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let guard = sensor_state.sensor().lock();

        // Use all_cache_stats() which returns full statistics
        let stats = guard.all_cache_stats();

        let total_hits: u64 = stats.iter().map(|s| s.cache_hits).sum();
        let total_misses: u64 = stats.iter().map(|s| s.cache_misses).sum();
        let total = total_hits + total_misses;
        let hit_rate = if total > 0 {
            total_hits as f64 / total as f64
        } else {
            0.0
        };

        let tables = stats
            .into_iter()
            .map(|s| TableCacheStats {
                table: s.table,
                cached_structures: s.cached_structures,
                max_cache_size: s.max_cache_size,
                cache_hits: s.cache_hits,
                cache_misses: s.cache_misses,
            })
            .collect();

        Ok(CacheStats {
            tables,
            total_cache_hits: total_hits,
            total_cache_misses: total_misses,
            hit_rate,
        })
    }

    async fn list_changes(
        &self,
        pipeline: &str,
        since: u64,
        limit: usize,
    ) -> Result<Vec<Value>, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let changes = sensor_state.changes().ok_or_else(|| {
            PipelineAPIError::NotFound("schema change records".into())
        })?;
        let recs = changes
            .log()
            .since(since, limit)
            .await
            .map_err(PipelineAPIError::Failed)?;
        recs.into_iter()
            .map(|r| {
                serde_json::to_value(r)
                    .map_err(|e| PipelineAPIError::Failed(e.into()))
            })
            .collect()
    }

    async fn list_promoted(
        &self,
        pipeline: &str,
    ) -> Result<Vec<PromotedSchemaInfo>, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let store = promoted_store(&sensor_state)?;
        let latest = store.latest().await.map_err(PipelineAPIError::Failed)?;
        Ok(latest.into_iter().map(|(k, v)| info(&k, v)).collect())
    }

    async fn promoted_versions(
        &self,
        pipeline: &str,
        key: &str,
    ) -> Result<Vec<PromotedSchemaInfo>, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        let store = promoted_store(&sensor_state)?;
        let versions = store
            .versions(key)
            .await
            .map_err(PipelineAPIError::Failed)?;
        Ok(versions.into_iter().map(|v| info(key, v)).collect())
    }

    async fn promote(
        &self,
        pipeline: &str,
        key: &str,
        schema: Option<Value>,
    ) -> Result<PromotedSchemaInfo, PipelineAPIError> {
        let sensor_state = self.0.get_sensor(pipeline)?;
        promoted_store(&sensor_state)?;
        if !sensor_state.has_position() {
            return Err(PipelineAPIError::Conflict(
                "no event was sensed since this pipeline started: a promotion \
                 needs the current position; try again once events flow"
                    .into(),
            ));
        }
        let schema = schema
            .map(serde_json::from_value::<schema_sensing::DocSchema>)
            .transpose()
            .map_err(|e| {
                PipelineAPIError::BadRequest(format!(
                    "not a promotable schema: {e}"
                ))
            })?;
        let promoted = sensor_state
            .promote(key, schema, crate::promoted_store::PromotedBy::Operator)
            .await
            .map_err(PipelineAPIError::Failed)?
            .ok_or_else(|| {
                PipelineAPIError::NotFound(format!(
                    "candidate schema of {key} (no document was sensed \
                     under it; give a schema to promote one)"
                ))
            })?;
        tracing::info!(target: "audit", pipeline, key, sequence = promoted.sequence, "document schema promoted");
        Ok(info(key, promoted))
    }
}

fn promoted_store(
    sensor_state: &crate::coordinator::SchemaSensorState,
) -> Result<&crate::promoted_store::PromotedStore, PipelineAPIError> {
    sensor_state.promoted_store().ok_or_else(|| {
        PipelineAPIError::NotFound("promoted schemas (no state store)".into())
    })
}

fn info(
    key: &str,
    v: crate::promoted_store::PromotedVersion,
) -> PromotedSchemaInfo {
    PromotedSchemaInfo {
        key: key.to_string(),
        sequence: v.sequence,
        fingerprint: v.fingerprint,
        schema: serde_json::to_value(&v.schema).unwrap_or(Value::Null),
        from_version: v.from_version,
        promoted_at_ms: v.promoted_at_ms,
        by: match v.by {
            crate::promoted_store::PromotedBy::Operator => "operator".into(),
            crate::promoted_store::PromotedBy::Auto => "auto".into(),
        },
    }
}

// ============================================================================
// Schema Field Extraction
// ============================================================================

/// Extract field information from schema_analysis::Schema.
fn extract_fields_from_schema(
    schema: &InferredSchemaType,
) -> Vec<InferredField> {
    match schema {
        InferredSchemaType::Struct { fields, .. } => fields
            .iter()
            .map(|(name, field)| {
                let types = field
                    .schema
                    .as_ref()
                    .map(|s| vec![schema_type_name(s)])
                    .unwrap_or_default();

                let (array_element_types, nested_field_count) = field
                    .schema
                    .as_ref()
                    .map(extract_nested_info)
                    .unwrap_or((None, None));

                InferredField {
                    name: name.clone(),
                    types,
                    nullable: field.status.may_be_null,
                    optional: field.status.may_be_missing,
                    array_element_types,
                    nested_field_count,
                }
            })
            .collect(),
        _ => vec![],
    }
}

/// Get human-readable type name for a schema.
fn schema_type_name(schema: &InferredSchemaType) -> String {
    match schema {
        InferredSchemaType::Null(_) => "null".to_string(),
        InferredSchemaType::Boolean(_) => "boolean".to_string(),
        InferredSchemaType::Integer(_) => "integer".to_string(),
        InferredSchemaType::Float(_) => "number".to_string(),
        InferredSchemaType::String(_) => "string".to_string(),
        InferredSchemaType::Bytes(_) => "bytes".to_string(),
        InferredSchemaType::Sequence { .. } => "array".to_string(),
        InferredSchemaType::Struct { .. } => "object".to_string(),
        InferredSchemaType::Union { variants } => {
            let types: Vec<_> = variants.iter().map(schema_type_name).collect();
            types.join(" | ")
        }
    }
}

/// Extract array element types and nested field count.
fn extract_nested_info(
    schema: &InferredSchemaType,
) -> (Option<Vec<String>>, Option<usize>) {
    match schema {
        InferredSchemaType::Sequence { field, .. } => {
            let element_types =
                field.schema.as_ref().map(|s| vec![schema_type_name(s)]);
            (element_types, None)
        }
        InferredSchemaType::Struct { fields, .. } => (None, Some(fields.len())),
        _ => (None, None),
    }
}
