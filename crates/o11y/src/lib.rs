pub mod df_metrics;
pub mod logging;
pub mod otlp;
pub mod panic;
pub mod table_lag;
pub mod tracing;

/// Top-level config for observability.
#[derive(Clone, Debug)]
pub struct O11yConfig {
    pub logging: logging::Config,
    pub metrics: df_metrics::Config,
    /// OTLP trace export (off when `None`); see [`otlp::trace`].
    pub traces: Option<TracesConfig>,
    pub install_panic_hook: bool,
}

/// OTLP trace export settings.
#[derive(Clone, Debug)]
pub struct TracesConfig {
    pub otlp: otlp::Config,
    /// The batch-trace sampling ratio ([`otlp::trace::batch_ratio`]).
    pub batch_ratio: f64,
    /// The span export queue length ([`otlp::trace::queue_len`]).
    pub queue: usize,
    /// Long operations at least this slow are always exported
    /// ([`otlp::trace::slow_threshold`]).
    pub slow: std::time::Duration,
}

impl Default for O11yConfig {
    fn default() -> Self {
        Self {
            logging: logging::Config::default(),
            metrics: df_metrics::Config::default(),
            traces: None,
            install_panic_hook: true,
        }
    }
}

pub fn init_all(cfg: &O11yConfig) -> Result<(), Box<dyn std::error::Error>> {
    logging::init(&cfg.logging)?;
    df_metrics::init(&cfg.metrics)?;
    if let Some(t) = &cfg.traces {
        otlp::install_traces(&t.otlp, t.batch_ratio, t.queue, t.slow)?;
    }
    if cfg.install_panic_hook {
        panic::install_hook();
    }
    Ok(())
}
