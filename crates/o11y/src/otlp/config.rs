//! OTLP export settings for one signal (metrics or traces), from
//! `--otlp-endpoint` and the standard OpenTelemetry environment variables.

use std::time::Duration;

/// The OTLP transport.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Protocol {
    /// `http/protobuf` (the default).
    HttpProtobuf,
    /// `grpc`.
    Grpc,
}

/// The exported signal: selects the signal-specific variables
/// (`OTEL_EXPORTER_OTLP_<SIGNAL>_*`, `OTEL_<SIGNAL>_EXPORTER`) and the
/// OTLP/HTTP path (`/v1/<signal>`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Signal {
    Metrics,
    Traces,
}

impl Signal {
    fn upper(self) -> &'static str {
        match self {
            Signal::Metrics => "METRICS",
            Signal::Traces => "TRACES",
        }
    }

    fn path(self) -> &'static str {
        match self {
            Signal::Metrics => "metrics",
            Signal::Traces => "traces",
        }
    }

    /// The export interval variable and its default.
    fn interval(self) -> (&'static str, Duration) {
        match self {
            Signal::Metrics => {
                ("OTEL_METRIC_EXPORT_INTERVAL", DEFAULT_INTERVAL)
            }
            Signal::Traces => {
                ("OTEL_BSP_SCHEDULE_DELAY", DEFAULT_TRACES_INTERVAL)
            }
        }
    }
}

/// Where and how to export.
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    /// The signal endpoint: the full URL (`.../v1/metrics`,
    /// `.../v1/traces`) for `http/protobuf`, the collector address for
    /// `grpc`.
    pub endpoint: String,
    pub protocol: Protocol,
    /// Extra request headers (for example an API key).
    pub headers: Vec<(String, String)>,
    /// Time between exports (metrics), or the longest a finished span
    /// waits in the export queue (traces).
    pub interval: Duration,
    /// Time limit of one export request.
    pub timeout: Duration,
    /// Resource attributes (`service.name`, ...).
    pub resource: Vec<(String, String)>,
    /// The TLS files of an `https://` endpoint, from
    /// `OTEL_EXPORTER_OTLP[_<SIGNAL>]_CERTIFICATE`, `..._CLIENT_CERTIFICATE`
    /// and `..._CLIENT_KEY`. `None` when none is set.
    pub tls: Option<df_tls::TlsCfg>,
}

/// The default export interval (`OTEL_METRIC_EXPORT_INTERVAL`).
pub const DEFAULT_INTERVAL: Duration = Duration::from_secs(60);
/// The default span export delay (`OTEL_BSP_SCHEDULE_DELAY`).
pub const DEFAULT_TRACES_INTERVAL: Duration = Duration::from_secs(5);
/// The default request timeout (`OTEL_EXPORTER_OTLP_TIMEOUT`).
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(10);

impl Config {
    /// Resolve the export settings of `signal`. `flag` is `--otlp-endpoint`
    /// (a base URL, like `OTEL_EXPORTER_OTLP_ENDPOINT`); `env` looks up
    /// environment variables. `None` when export is not configured: no
    /// endpoint, or `OTEL_<SIGNAL>_EXPORTER` names another exporter
    /// (`none`). An unsupported protocol or a malformed value is an error.
    pub fn resolve(
        signal: Signal,
        flag: Option<&str>,
        env: impl Fn(&str) -> Option<String>,
        version: &str,
    ) -> Result<Option<Self>, String> {
        let get = |k: &str| env(k).filter(|v| !v.trim().is_empty());
        let sig = signal.upper();
        let var = |suffix: &str| format!("OTEL_EXPORTER_OTLP_{sig}_{suffix}");
        let protocol = match get(&var("PROTOCOL"))
            .or_else(|| get("OTEL_EXPORTER_OTLP_PROTOCOL"))
            .as_deref()
            .map(str::trim)
        {
            None | Some("http/protobuf") => Protocol::HttpProtobuf,
            Some("grpc") => Protocol::Grpc,
            Some(p) => {
                return Err(format!(
                    "OTLP protocol {p:?} is not supported; use http/protobuf \
                     or grpc"
                ));
            }
        };
        // A base endpoint gets the signal path over HTTP; gRPC has none.
        let signal_url = |base: &str| match protocol {
            Protocol::HttpProtobuf => signal_path(base, signal),
            Protocol::Grpc => base.trim().to_string(),
        };
        // `OTEL_<SIGNAL>_EXPORTER=none` turns one signal off, flag or not.
        if get(&format!("OTEL_{sig}_EXPORTER"))
            .is_some_and(|e| e.trim() != "otlp")
        {
            return Ok(None);
        }
        let url = if let Some(base) = flag.filter(|f| !f.trim().is_empty()) {
            signal_url(base)
        } else {
            match (get(&var("ENDPOINT")), get("OTEL_EXPORTER_OTLP_ENDPOINT")) {
                (Some(url), _) => url.trim().to_string(),
                (None, Some(base)) => signal_url(&base),
                (None, None) => return Ok(None),
            }
        };
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            return Err(format!(
                "OTLP endpoint {url:?} must be an http:// or https:// URL"
            ));
        }
        // The signal variable wins over the shared one.
        let file = |suffix: &str| {
            get(&var(suffix))
                .or_else(|| get(&format!("OTEL_EXPORTER_OTLP_{suffix}")))
                .map(|v| v.trim().to_string())
        };
        let tls = df_tls::TlsCfg {
            ca_file: file("CERTIFICATE"),
            cert_file: file("CLIENT_CERTIFICATE"),
            key_file: file("CLIENT_KEY"),
            insecure_skip_verify: false,
        };
        let tls = (tls != df_tls::TlsCfg::default()).then_some(tls);
        df_tls::check_transport(
            &format!("otlp {}", signal.upper().to_lowercase()),
            &url,
            url.starts_with("https://"),
            tls.as_ref(),
        )
        .map_err(|e| format!("OTLP: {e}"))?;
        let mut headers = Vec::new();
        for name in ["OTEL_EXPORTER_OTLP_HEADERS".to_string(), var("HEADERS")] {
            if let Some(v) = get(&name) {
                for (k, v) in pairs(&name, &v)? {
                    headers.retain(|(h, _): &(String, String)| {
                        !h.eq_ignore_ascii_case(&k)
                    });
                    headers.push((k, v));
                }
            }
        }
        let (interval_var, default_interval) = signal.interval();
        let interval = millis(&get, interval_var)?.unwrap_or(default_interval);
        let timeout = match millis(&get, &var("TIMEOUT"))? {
            Some(t) => t,
            None => millis(&get, "OTEL_EXPORTER_OTLP_TIMEOUT")?
                .unwrap_or(DEFAULT_TIMEOUT),
        };
        if interval.is_zero() || timeout.is_zero() {
            return Err(
                "OTLP export interval and timeout must be positive".into()
            );
        }
        let mut resource = vec![
            ("service.name".to_string(), "deltaforge".to_string()),
            ("service.version".to_string(), version.to_string()),
            ("service.instance.id".to_string(), instance_id(&get)),
        ];
        let mut set = |k: String, v: String| {
            resource.retain(|(r, _)| *r != k);
            resource.push((k, v));
        };
        if let Some(attrs) = get("OTEL_RESOURCE_ATTRIBUTES") {
            for (k, v) in pairs("OTEL_RESOURCE_ATTRIBUTES", &attrs)? {
                set(k, v);
            }
        }
        if let Some(name) = get("OTEL_SERVICE_NAME") {
            set("service.name".into(), name.trim().to_string());
        }
        Ok(Some(Self {
            endpoint: url,
            protocol,
            headers,
            interval,
            timeout,
            resource,
            tls,
        }))
    }
}

/// `base` + `/v1/<signal>` (the OTLP/HTTP path for a base endpoint).
fn signal_path(base: &str, signal: Signal) -> String {
    format!("{}/v1/{}", base.trim().trim_end_matches('/'), signal.path())
}

/// `k=v,k2=v2` with percent-encoded values (the OpenTelemetry list format).
fn pairs(var: &str, list: &str) -> Result<Vec<(String, String)>, String> {
    list.split(',')
        .filter(|item| !item.trim().is_empty())
        .map(|item| {
            let (k, v) = item
                .split_once('=')
                .ok_or_else(|| format!("{var}: {item:?} is not key=value"))?;
            let k = k.trim();
            if k.is_empty() {
                return Err(format!("{var}: {item:?} has an empty key"));
            }
            Ok((k.to_string(), percent_decode(v.trim())))
        })
        .collect()
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && bytes[i + 1].is_ascii_hexdigit()
            && bytes[i + 2].is_ascii_hexdigit()
        {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("0");
            out.push(u8::from_str_radix(hex, 16).unwrap_or(b'%'));
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn millis(
    get: &impl Fn(&str) -> Option<String>,
    var: &str,
) -> Result<Option<Duration>, String> {
    get(var)
        .map(|v| {
            v.trim()
                .parse::<u64>()
                .map(Duration::from_millis)
                .map_err(|_| {
                    format!("{var}: {v:?} is not a number of milliseconds")
                })
        })
        .transpose()
}

/// This process: the host name (the pod name on Kubernetes) and the pid.
fn instance_id(get: &impl Fn(&str) -> Option<String>) -> String {
    let host = get("HOSTNAME")
        .or_else(|| std::fs::read_to_string("/etc/hostname").ok())
        .map(|h| h.trim().to_string())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "unknown".into());
    format!("{host}-{}", std::process::id())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn resolve_signal(
        signal: Signal,
        flag: Option<&str>,
        vars: &[(&str, &str)],
    ) -> Result<Option<Config>, String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::resolve(signal, flag, |k| vars.get(k).cloned(), "1.2.3")
    }

    fn resolve(
        flag: Option<&str>,
        vars: &[(&str, &str)],
    ) -> Result<Option<Config>, String> {
        resolve_signal(Signal::Metrics, flag, vars)
    }

    #[test]
    fn tls_files_come_from_the_standard_variables() {
        let base = ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://c:4318");
        assert_eq!(resolve(None, &[base]).unwrap().unwrap().tls, None);
        let tls = resolve(
            None,
            &[
                base,
                ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/all/ca.pem"),
                ("OTEL_EXPORTER_OTLP_METRICS_CERTIFICATE", "/metrics/ca.pem"),
                ("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "/c.pem"),
                ("OTEL_EXPORTER_OTLP_CLIENT_KEY", "/c.key"),
            ],
        )
        .unwrap()
        .unwrap()
        .tls
        .unwrap();
        // The signal variable wins over the shared one.
        assert_eq!(tls.ca_file.as_deref(), Some("/metrics/ca.pem"));
        assert_eq!(tls.cert_file.as_deref(), Some("/c.pem"));
        assert_eq!(tls.key_file.as_deref(), Some("/c.key"));
        assert!(!tls.insecure_skip_verify);
    }

    #[test]
    fn tls_files_with_a_plaintext_endpoint_or_without_a_key_are_refused() {
        let err = resolve(
            None,
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318"),
                ("OTEL_EXPORTER_OTLP_CERTIFICATE", "/ca.pem"),
            ],
        )
        .unwrap_err();
        assert!(err.contains("does not select TLS"), "{err}");
        let err = resolve(
            None,
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "https://c:4318"),
                ("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE", "/c.pem"),
            ],
        )
        .unwrap_err();
        assert!(err.contains("must be set together"), "{err}");
    }

    #[test]
    fn export_is_off_without_an_endpoint() {
        assert_eq!(resolve(None, &[]), Ok(None));
        assert_eq!(resolve(None, &[("OTEL_SERVICE_NAME", "x")]), Ok(None));
    }

    #[test]
    fn endpoints_resolve_like_the_opentelemetry_sdks() {
        let url = |flag, vars| resolve(flag, vars).unwrap().unwrap().endpoint;
        assert_eq!(
            url(None, &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318/")]),
            "http://c:4318/v1/metrics"
        );
        // The signal-specific endpoint is used as is and wins.
        assert_eq!(
            url(
                None,
                &[
                    ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318"),
                    ("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "https://m/custom"),
                ]
            ),
            "https://m/custom"
        );
        // The flag is a base endpoint and wins over the environment.
        assert_eq!(
            url(
                Some("http://f:4318"),
                &[("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "https://m")]
            ),
            "http://f:4318/v1/metrics"
        );
    }

    #[test]
    fn another_exporter_turns_one_signal_off() {
        let env = [
            ("OTEL_METRICS_EXPORTER", "none"),
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c"),
        ];
        assert_eq!(resolve(None, &env), Ok(None));
        assert_eq!(resolve(Some("http://f"), &env), Ok(None));
        // The other signal still exports.
        let traces = resolve_signal(Signal::Traces, Some("http://f"), &env);
        assert!(traces.unwrap().is_some());
    }

    #[test]
    fn traces_read_their_own_variables() {
        let t = |vars| resolve_signal(Signal::Traces, None, vars).unwrap();
        let cfg = t(&[
            ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4318"),
            ("OTEL_EXPORTER_OTLP_HEADERS", "a=1"),
            ("OTEL_EXPORTER_OTLP_TRACES_HEADERS", "b=2"),
            ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "m=3"),
            ("OTEL_EXPORTER_OTLP_TRACES_TIMEOUT", "750"),
            ("OTEL_METRIC_EXPORT_INTERVAL", "1"),
        ])
        .unwrap();
        assert_eq!(cfg.endpoint, "http://c:4318/v1/traces");
        assert_eq!(
            cfg.headers,
            vec![("a".into(), "1".into()), ("b".into(), "2".into())]
        );
        assert_eq!(cfg.timeout, Duration::from_millis(750));
        assert_eq!(cfg.interval, DEFAULT_TRACES_INTERVAL);
        let cfg = t(&[
            ("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", "https://t/x"),
            ("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL", "grpc"),
            ("OTEL_BSP_SCHEDULE_DELAY", "250"),
        ])
        .unwrap();
        assert_eq!(cfg.endpoint, "https://t/x");
        assert_eq!(cfg.protocol, Protocol::Grpc);
        assert_eq!(cfg.interval, Duration::from_millis(250));
        // A metrics-only endpoint does not turn traces on.
        assert_eq!(
            t(&[("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "http://m")]),
            None
        );
    }

    #[test]
    fn headers_resource_interval_and_timeout_are_read() {
        let c = resolve(
            None,
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c"),
                ("OTEL_EXPORTER_OTLP_HEADERS", "api-key=a%20b, x=1"),
                ("OTEL_EXPORTER_OTLP_METRICS_HEADERS", "X=2"),
                ("OTEL_METRIC_EXPORT_INTERVAL", "15000"),
                ("OTEL_EXPORTER_OTLP_TIMEOUT", "3000"),
                (
                    "OTEL_RESOURCE_ATTRIBUTES",
                    "deployment.environment=prod,service.name=a",
                ),
                ("OTEL_SERVICE_NAME", "df-eu"),
                ("HOSTNAME", "pod-7"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            c.headers,
            [("api-key".into(), "a b".into()), ("X".into(), "2".into())]
        );
        assert_eq!(c.interval, Duration::from_secs(15));
        assert_eq!(c.timeout, Duration::from_secs(3));
        let r: HashMap<_, _> = c.resource.into_iter().collect();
        assert_eq!(r["service.name"], "df-eu");
        assert_eq!(r["service.version"], "1.2.3");
        assert_eq!(r["deployment.environment"], "prod");
        assert_eq!(
            r["service.instance.id"],
            format!("pod-7-{}", std::process::id())
        );
    }

    #[test]
    fn defaults_apply() {
        let c = resolve(None, &[("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c")])
            .unwrap()
            .unwrap();
        assert_eq!(
            (c.interval, c.timeout),
            (DEFAULT_INTERVAL, DEFAULT_TIMEOUT)
        );
        assert!(c.headers.is_empty());
    }

    #[test]
    fn grpc_uses_the_endpoint_without_a_signal_path() {
        let c = resolve(
            None,
            &[
                ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c:4317"),
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (c.endpoint.as_str(), c.protocol),
            ("http://c:4317", Protocol::Grpc)
        );
        // The signal-specific protocol wins.
        let c = resolve(
            Some("http://f:4318"),
            &[
                ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
                ("OTEL_EXPORTER_OTLP_METRICS_PROTOCOL", "http/protobuf"),
            ],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            (c.endpoint.as_str(), c.protocol),
            ("http://f:4318/v1/metrics", Protocol::HttpProtobuf)
        );
    }

    #[test]
    fn unsupported_or_malformed_settings_fail() {
        let base = ("OTEL_EXPORTER_OTLP_ENDPOINT", "http://c");
        assert!(
            resolve(
                None,
                &[base, ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/json")]
            )
            .unwrap_err()
            .contains("http/protobuf or grpc")
        );
        assert!(
            resolve(None, &[base, ("OTEL_METRIC_EXPORT_INTERVAL", "15s")])
                .is_err()
        );
        assert!(
            resolve(None, &[base, ("OTEL_EXPORTER_OTLP_HEADERS", "novalue")])
                .is_err()
        );
        assert!(
            resolve(None, &[base, ("OTEL_METRIC_EXPORT_INTERVAL", "0")])
                .is_err()
        );
        assert!(
            resolve(Some("collector:4318"), &[])
                .unwrap_err()
                .contains("http://")
        );
        assert!(
            resolve(
                None,
                &[base, ("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")]
            )
            .is_ok()
        );
    }
}
