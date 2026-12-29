use std::sync::Arc;

use anyhow::Result;
use deltaforge_config::{PipelineSpec, ProcessorCfg};
use deltaforge_core::ArcDynProcessor;

pub mod digest;

pub mod synthetic;
pub use synthetic::SyntheticMarkingProcessor;

mod js;
mod js_boundary;
mod script_boundary;
#[doc(hidden)]
pub mod script_io;
mod script_run;
pub use js::JsProcessor;

mod outbox;
pub use outbox::OutboxProcessor;

mod flatten;
pub use flatten::FlattenProcessor;

mod filter;
pub use filter::FilterProcessor;

mod transaction;
pub use transaction::TransactionProcessor;

mod wasm;
pub use wasm::WasmProcessor;

pub fn build_processors(
    ps: &PipelineSpec,
    pipeline: &str,
) -> Result<Arc<[ArcDynProcessor]>> {
    let mut out: Vec<ArcDynProcessor> = Vec::new();

    for p in &ps.spec.processors {
        let proc: ArcDynProcessor = match p {
            ProcessorCfg::Javascript { id, inline, limits } => {
                Arc::new(JsProcessor::for_pipeline(
                    id.clone(),
                    pipeline.to_string(),
                    inline.clone(),
                    limits.clone(),
                )?) as ArcDynProcessor
            }
            ProcessorCfg::Outbox { config } => Arc::new(OutboxProcessor::new(
                config.as_ref().clone(),
                pipeline.to_string(),
            )?)
                as ArcDynProcessor,
            ProcessorCfg::Flatten { config } => {
                Arc::new(FlattenProcessor::new(config.as_ref().clone())?)
                    as ArcDynProcessor
            }
            ProcessorCfg::Filter { config } => {
                Arc::new(FilterProcessor::new(config.as_ref().clone())?)
                    as ArcDynProcessor
            }
            ProcessorCfg::Transaction { config } => {
                Arc::new(TransactionProcessor::new(
                    config.as_ref().clone(),
                    pipeline.to_string(),
                )?) as ArcDynProcessor
            }
            ProcessorCfg::Wasm {
                id,
                module,
                sha256,
                limits,
            } => Arc::new(WasmProcessor::new(
                id.clone(),
                pipeline.to_string(),
                module,
                sha256,
                limits.clone().unwrap_or_default(),
            )?) as ArcDynProcessor,
        };
        out.push(SyntheticMarkingProcessor::wrap(proc));
    }

    Ok(out.into())
}
