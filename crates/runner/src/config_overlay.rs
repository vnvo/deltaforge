//! Overlays: the saved API patch of a pipeline from the config file.
//!
//! The overlay is one patch in the PATCH merge dialect
//! ([`crate::pipeline_manager::merge_values`]): objects merge by key, arrays
//! merge by index and cannot get shorter, any other value replaces. It is
//! the difference from the config file spec to the effective spec, so it
//! stays one value however many patches made it.
//!
//! `base` is the digest of the config file spec the overlay was made on.
//! When the file changes under an overlay, the pipeline is held
//! (`config_drift`) until an operator resets or rebases it.

use deltaforge_config::PipelineSpec;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::pipeline_manager::merge_values;

/// The digest of a config file spec: sha256 of its redacted JSON with
/// sorted keys. A secret value is not in it, so the store gives nothing
/// to guess a secret from, and a rotated `${PASSWORD}` is not drift.
pub fn digest(spec: &PipelineSpec) -> String {
    let v = canonical(&deltaforge_config::sanitized_spec_value(spec));
    let bytes = serde_json::to_vec(&v).unwrap_or_default();
    format!("sha256:{:x}", Sha256::digest(&bytes))
}

/// `v` with the keys of every object sorted (serde_json keeps insertion
/// order in this workspace).
fn canonical(v: &Value) -> Value {
    match v {
        Value::Object(m) => {
            let mut keys: Vec<&String> = m.keys().collect();
            keys.sort();
            let mut out = Map::new();
            for k in keys {
                out.insert(k.clone(), canonical(&m[k]));
            }
            Value::Object(out)
        }
        Value::Array(a) => Value::Array(a.iter().map(canonical).collect()),
        other => other.clone(),
    }
}

/// A patch that turns `base` into `target` in the merge dialect, or `None`
/// when they are equal. Some targets have no such patch (a shorter array,
/// a removed key); [`overlay_for`] finds them by applying the result.
fn diff(base: &Value, target: &Value) -> Option<Value> {
    if base == target {
        return None;
    }
    match (base, target) {
        (Value::Object(b), Value::Object(t)) => {
            let mut out = Map::new();
            for (k, tv) in t {
                match b.get(k) {
                    None => {
                        out.insert(k.clone(), tv.clone());
                    }
                    Some(bv) => {
                        if let Some(d) = diff(bv, tv) {
                            out.insert(k.clone(), d);
                        }
                    }
                }
            }
            for k in b.keys() {
                if !t.contains_key(k) {
                    out.insert(k.clone(), Value::Null);
                }
            }
            (!out.is_empty()).then_some(Value::Object(out))
        }
        (Value::Array(b), Value::Array(t)) if t.len() >= b.len() => {
            let out = t
                .iter()
                .enumerate()
                .map(|(i, tv)| match b.get(i) {
                    Some(bv) => diff(bv, tv).unwrap_or_else(|| {
                        // Equal: an object merges as a no-op `{}`.
                        if tv.is_object() {
                            Value::Object(Map::new())
                        } else {
                            tv.clone()
                        }
                    }),
                    None => tv.clone(),
                })
                .collect();
            Some(Value::Array(out))
        }
        _ => Some(target.clone()),
    }
}

/// `file` with `patch` applied.
pub fn apply(
    file: &PipelineSpec,
    patch: &Value,
) -> Result<PipelineSpec, String> {
    let mut v = serde_json::to_value(file).map_err(|e| e.to_string())?;
    merge_values(&mut v, patch.clone());
    serde_json::from_value(v).map_err(|e| e.to_string())
}

fn same(a: &PipelineSpec, b: &PipelineSpec) -> bool {
    match (serde_json::to_value(a), serde_json::to_value(b)) {
        (Ok(a), Ok(b)) => canonical(&a) == canonical(&b),
        _ => false,
    }
}

/// The overlay that turns `file` into `effective`: `Ok(None)` when they are
/// the same, `Err` when the merge dialect cannot express the change.
pub fn overlay_for(
    file: &PipelineSpec,
    effective: &PipelineSpec,
) -> Result<Option<Value>, String> {
    let f = serde_json::to_value(file).map_err(|e| e.to_string())?;
    let e = serde_json::to_value(effective).map_err(|e| e.to_string())?;
    let Some(patch) = diff(&f, &e) else {
        return Ok(None);
    };
    match apply(file, &patch) {
        Ok(got) if same(&got, effective) => Ok(Some(patch)),
        _ => Err("the change cannot be saved as a patch of the config file \
                  spec (a list got shorter or a field was removed); change \
                  the config file instead"
            .to_string()),
    }
}

/// The fields an overlay sets, as dotted paths (never values).
pub fn fields(patch: &Value) -> Vec<String> {
    fn walk(v: &Value, path: &str, out: &mut Vec<String>) {
        let join = |k: &str| {
            if path.is_empty() {
                k.to_string()
            } else {
                format!("{path}.{k}")
            }
        };
        match v {
            Value::Object(m) => {
                for (k, c) in m {
                    walk(c, &join(k), out);
                }
            }
            Value::Array(a) => {
                for (i, c) in a.iter().enumerate() {
                    walk(c, &join(&i.to_string()), out);
                }
            }
            _ => out.push(path.to_string()),
        }
    }
    let mut out = Vec::new();
    walk(patch, "", &mut out);
    out.sort();
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline_manager::tests_support_spec;
    use serde_json::json;

    fn js(id: &str) -> deltaforge_config::ProcessorCfg {
        deltaforge_config::ProcessorCfg::Javascript {
            id: id.into(),
            inline: "function processBatch(e) { return e; }".into(),
            limits: None,
        }
    }

    fn patched(spec: &PipelineSpec, patch: Value) -> PipelineSpec {
        apply(spec, &patch).expect("patch applies")
    }

    #[test]
    fn no_change_has_no_overlay() {
        let file = tests_support_spec("p");
        assert_eq!(overlay_for(&file, &file.clone()), Ok(None));
    }

    #[test]
    fn the_overlay_holds_only_the_changed_fields_and_applies_back() {
        let file = tests_support_spec("p");
        let eff = patched(
            &patched(&file, json!({"spec": {"batch": {"max_events": 7}}})),
            json!({"spec": {"batch": {"max_bytes": 1024}}}),
        );
        let overlay = overlay_for(&file, &eff).unwrap().expect("an overlay");
        assert_eq!(
            fields(&overlay),
            vec!["spec.batch.max_bytes", "spec.batch.max_events"]
        );
        assert!(same(&apply(&file, &overlay).unwrap(), &eff));
    }

    #[test]
    fn a_patch_back_to_the_file_value_leaves_no_overlay() {
        let file = tests_support_spec("p");
        let before = file.spec.batch.as_ref().and_then(|b| b.max_events);
        let eff = patched(
            &patched(&file, json!({"spec": {"batch": {"max_events": 7}}})),
            json!({"spec": {"batch": {"max_events": before}}}),
        );
        assert_eq!(overlay_for(&file, &eff), Ok(None));
    }

    #[test]
    fn a_changed_array_element_is_patched_by_index() {
        let file = tests_support_spec("p");
        let mut eff = file.clone();
        eff.spec.processors.push(js("j"));
        let overlay = overlay_for(&file, &eff).unwrap().expect("an overlay");
        assert!(same(&apply(&file, &overlay).unwrap(), &eff));
    }

    #[test]
    fn a_shorter_list_cannot_be_an_overlay() {
        let mut file = tests_support_spec("p");
        file.spec.processors.push(js("j"));
        let mut eff = file.clone();
        eff.spec.processors.clear();
        let err = overlay_for(&file, &eff).expect_err("not expressible");
        assert!(err.contains("change the config file"), "{err}");
    }

    #[test]
    fn the_digest_ignores_key_order_and_secret_values() {
        let file = tests_support_spec("p");
        let mut other = file.clone();
        if let deltaforge_config::SourceCfg::Mysql(c) = &mut other.spec.source {
            c.dsn = c
                .dsn
                .as_ref()
                .map(|d| d.replace("root:root@", "root:rotated@"));
        }
        assert_ne!(
            serde_json::to_value(&file).unwrap(),
            serde_json::to_value(&other).unwrap(),
            "the fixture must hold a DSN password"
        );
        assert_eq!(digest(&file), digest(&other));
        let changed =
            patched(&file, json!({"spec": {"batch": {"max_events": 9}}}));
        assert_ne!(digest(&file), digest(&changed));
        assert!(digest(&file).starts_with("sha256:"));
    }
}
