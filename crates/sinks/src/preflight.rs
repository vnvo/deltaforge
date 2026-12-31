//! The connection check of `deltaforge preflight`: every endpoint of a
//! pipeline's sinks (and their Schema Registry) is reached with the TLS
//! configuration the sink builds in production. Nothing is written: a
//! TLS handshake (or a TCP connect for plaintext), and for Kafka a
//! metadata request.

use std::time::SystemTime;

use deltaforge_config::{
    EncodingCfg, KinesisSinkCfg, PipelineSpec, SinkCfg, SnsSinkCfg, SqsSinkCfg,
};
use df_tls::TlsCfg;
use df_tls::probe::{self, Failure, Prelude, ProbeError};
use rustls::ClientConfig;
use serde::Serialize;

use crate::{ResolvedSinkCreds, ResolvedSinkSecrets};

/// The result of checking one endpoint.
#[derive(Debug, Clone, Serialize)]
pub struct EndpointCheck {
    /// For example `sink kafka-main` or `sink k1 schema registry`.
    pub component: String,
    /// `host:port`, or the Kafka broker list.
    pub endpoint: String,
    /// Whether the component is required: a failure of an optional sink
    /// (`required: false`) is a warning, not an error.
    pub required: bool,
    /// The TLS version, or `plaintext`; for Kafka, the broker count.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub transport: Option<String>,
    /// The notAfter of the server's certificate (Unix seconds).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub peer_not_after: Option<i64>,
    /// The notAfter of the client certificate (Unix seconds).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_not_after: Option<i64>,
    /// Why the check failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub failure: Option<Failure>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl EndpointCheck {
    fn new(component: &str, endpoint: String) -> Self {
        Self {
            component: component.to_string(),
            endpoint,
            required: true,
            transport: None,
            peer_not_after: None,
            client_not_after: None,
            failure: None,
            error: None,
            warnings: Vec::new(),
        }
    }

    fn fail(mut self, e: ProbeError) -> Self {
        self.failure = Some(e.failure);
        self.error = Some(e.detail);
        self
    }

    /// Whether the endpoint was reached.
    pub fn ok(&self) -> bool {
        self.failure.is_none()
    }

    /// One line for the text report.
    pub fn summary(&self) -> String {
        let mut line = format!("{} {}", self.component, self.endpoint);
        if let Some(t) = &self.transport {
            line.push_str(&format!(": {t}"));
        }
        if let (Some(f), Some(e)) = (&self.failure, &self.error) {
            let class = serde_json::to_value(f)
                .ok()
                .and_then(|v| v.as_str().map(str::to_string))
                .unwrap_or_default();
            line.push_str(&format!(": {class}: {e}"));
        }
        line
    }

    /// The expiry warnings of the certificates seen, at `now`.
    fn expiry_warnings(&mut self, now: SystemTime) {
        let seen = [
            ("server certificate", self.peer_not_after),
            ("client certificate", self.client_not_after),
        ];
        for (what, at) in seen {
            if let Some(w) =
                at.and_then(|t| probe::expiry_warning(what, t, now))
            {
                self.warnings.push(w);
            }
        }
    }
}

/// Check every sink endpoint of `spec`. `secrets` are the sink
/// credentials preflight resolved (Kafka SASL settings, a Redis URI from a
/// reference).
pub async fn check_endpoints(
    spec: &PipelineSpec,
    secrets: &ResolvedSinkSecrets,
) -> Vec<EndpointCheck> {
    let mut out = Vec::new();
    for sink in &spec.spec.sinks {
        out.extend(check_sink(sink, secrets.for_sink(sink.sink_id())).await);
    }
    out
}

/// Check the endpoints of one sink (its Schema Registry too) with its
/// resolved credentials `creds`.
pub async fn check_sink(
    sink: &SinkCfg,
    creds: &ResolvedSinkCreds,
) -> Vec<EndpointCheck> {
    let mut out = Vec::new();
    let component = format!("sink {}", sink.sink_id());
    match sink {
        SinkCfg::Kafka(c) => {
            let mut check = EndpointCheck::new(&component, c.brokers.clone());
            check.client_not_after = c
                .client_conf
                .get("ssl.certificate.location")
                .and_then(|path| probe::file_not_after(path).ok());
            check = match crate::kafka::probe(c, creds).await {
                Ok(n) => {
                    check.transport = Some(format!("{n} brokers"));
                    check
                }
                Err(e) => check.fail(e),
            };
            out.push(check);
        }
        SinkCfg::Http(c) => {
            out.push(http(&component, &c.url, c.tls.as_ref()).await)
        }
        SinkCfg::ClickHouse(c) => {
            out.push(http(&component, &c.url, c.tls.as_ref()).await)
        }
        SinkCfg::Elasticsearch(c) => {
            out.push(http(&component, &c.url, c.tls.as_ref()).await)
        }
        SinkCfg::Mysql(c) => {
            let mut check = EndpointCheck::new(&component, "mysql".into());
            check = match crate::mysql_target::probe(c, creds).await {
                Ok(v) => {
                    check.transport = Some(v);
                    check
                }
                Err(e) => check.fail(e),
            };
            out.push(check);
        }
        SinkCfg::Postgres(c) => {
            let mut check = EndpointCheck::new(&component, "postgres".into());
            check = match crate::postgres::probe(c, creds).await {
                Ok(v) => {
                    check.transport = Some(v);
                    check
                }
                Err(e) => check.fail(e),
            };
            out.push(check);
        }
        SinkCfg::Sqs(SqsSinkCfg { aws, .. })
        | SinkCfg::Sns(SnsSinkCfg { aws, .. })
        | SinkCfg::Kinesis(KinesisSinkCfg { aws, .. }) => {
            let service = match sink {
                SinkCfg::Sqs(_) => "sqs",
                SinkCfg::Sns(_) => "sns",
                _ => "kinesis",
            };
            let url = match &aws.endpoint {
                Some(e) => e.clone(),
                None => format!(
                    "https://{service}.{}.amazonaws.com",
                    aws.region.as_deref().unwrap_or("us-east-1")
                ),
            };
            let tls = df_tls::TlsCfg::default();
            let https = url.to_ascii_lowercase().starts_with("https://");
            let config = crate::s3::preflight_tls_config(&component, &tls)
                .map(|c| https.then_some(c));
            out.push(
                endpoint(&component, &url, config, &tls, Prelude::None).await,
            );
        }
        SinkCfg::Pubsub(c) => {
            let url = c
                .endpoint
                .clone()
                .unwrap_or_else(|| "https://pubsub.googleapis.com".to_string());
            let tls = df_tls::TlsCfg::default();
            let https = url.to_ascii_lowercase().starts_with("https://");
            let config = crate::s3::preflight_tls_config(&component, &tls)
                .map(|c| https.then_some(c));
            out.push(
                endpoint(&component, &url, config, &tls, Prelude::None).await,
            );
        }
        SinkCfg::S3(c) => {
            let url = match &c.endpoint {
                Some(e) => e.clone(),
                None => format!(
                    "https://s3.{}.amazonaws.com",
                    c.region.as_deref().unwrap_or("us-east-1")
                ),
            };
            let tls = c.tls.clone().unwrap_or_default();
            let https = url.to_ascii_lowercase().starts_with("https://");
            let config = crate::s3::preflight_tls_config(&component, &tls)
                .map(|c| https.then_some(c));
            out.push(
                endpoint(&component, &url, config, &tls, Prelude::None).await,
            );
        }
        SinkCfg::Redis(c) => {
            let uri = creds.get("uri").unwrap_or(&c.uri);
            let tls_url =
                uri.starts_with("rediss://") || uri.starts_with("valkeys://");
            let config = df_tls::stream_client_config(
                &component,
                uri,
                tls_url,
                c.tls.as_ref(),
            );
            let tls = c.tls.clone().unwrap_or_default();
            let config = config.map(|c| tls_url.then_some(c));
            out.push(
                endpoint(&component, uri, config, &tls, Prelude::None).await,
            );
        }
        SinkCfg::Nats(c) => {
            let tls = c.tls.clone().unwrap_or_default();
            let tls_url =
                c.url.split(',').map(str::trim).any(|u| {
                    u.starts_with("tls://") || u.starts_with("wss://")
                });
            for url in c.url.split(',').map(str::trim).filter(|u| !u.is_empty())
            {
                // The client config of `connect_nats`.
                let config =
                    df_tls::client_config_of(&component, &tls.client_tls())
                        .map(|c| tls_url.then_some(c));
                out.push(
                    endpoint(&component, url, config, &tls, Prelude::NatsInfo)
                        .await,
                );
            }
        }
    }
    if let Some((url, tls)) = schema_registry(sink) {
        let component = format!("{component} schema registry");
        out.push(http(&component, url, tls).await);
    }
    let now = SystemTime::now();
    for check in &mut out {
        check.required = sink.required();
        check.expiry_warnings(now);
    }
    out
}

/// The Schema Registry of a sink's encoding, if it has one.
fn schema_registry(sink: &SinkCfg) -> Option<(&str, Option<&TlsCfg>)> {
    let encoding = match sink {
        SinkCfg::Kafka(c) => &c.encoding,
        SinkCfg::Redis(c) => &c.encoding,
        SinkCfg::Nats(c) => &c.encoding,
        SinkCfg::Http(c) => &c.encoding,
        SinkCfg::Sqs(c) => &c.aws.encoding,
        SinkCfg::Sns(c) => &c.aws.encoding,
        SinkCfg::Kinesis(c) => &c.aws.encoding,
        SinkCfg::Pubsub(c) => &c.encoding,
        SinkCfg::S3(_)
        | SinkCfg::ClickHouse(_)
        | SinkCfg::Elasticsearch(_)
        | SinkCfg::Postgres(_)
        | SinkCfg::Mysql(_) => {
            return None;
        }
    };
    match encoding {
        EncodingCfg::Avro(a) | EncodingCfg::Protobuf(a) => Some((
            a.schema_registry_url.as_str(),
            a.schema_registry_tls.as_ref(),
        )),
        _ => None,
    }
}

/// An HTTP(S) endpoint: the configuration of `http_client_config`, the
/// one every HTTP client of DeltaForge builds (sinks, Schema Registry,
/// Vault).
pub async fn http(
    component: &str,
    url: &str,
    tls: Option<&TlsCfg>,
) -> EndpointCheck {
    let https = url.to_ascii_lowercase().starts_with("https://");
    let config = df_tls::http_client_config(component, url, tls)
        .map(|c| https.then_some(c));
    endpoint(
        component,
        url,
        config,
        &tls.cloned().unwrap_or_default(),
        Prelude::None,
    )
    .await
}

/// Reach `url`: with `config`, the TLS handshake; without it (plaintext),
/// a TCP connect.
async fn endpoint(
    component: &str,
    url: &str,
    config: Result<Option<ClientConfig>, df_tls::Error>,
    tls: &TlsCfg,
    prelude: Prelude,
) -> EndpointCheck {
    let (host, port) = match probe::host_port(url) {
        Ok(hp) => hp,
        Err(e) => {
            return EndpointCheck::new(component, redact(url))
                .fail(ProbeError::new(Failure::Config, e.to_string()));
        }
    };
    let mut check = EndpointCheck::new(component, format!("{host}:{port}"));
    let config = match config {
        Ok(c) => c,
        Err(e) => {
            return check.fail(ProbeError::new(Failure::Config, e.to_string()));
        }
    };
    let Some(config) = config else {
        return match probe::tcp(&host, port).await {
            Ok(()) => {
                check.transport = Some("plaintext".to_string());
                check
            }
            Err(e) => check.fail(e),
        };
    };
    check.client_not_after = tls
        .cert_file
        .as_deref()
        .and_then(|f| probe::file_not_after(f).ok());
    match probe::handshake(&host, port, config, prelude).await {
        Ok(h) => {
            check.transport = Some(if tls.insecure_skip_verify {
                format!("{} (certificate not verified)", h.version)
            } else {
                h.version
            });
            check.peer_not_after = h.peer_not_after;
            check
        }
        Err(e) => check.fail(e),
    }
}

/// `url` without its user information.
fn redact(url: &str) -> String {
    match url::Url::parse(url) {
        Ok(mut u) => {
            let _ = u.set_username("");
            let _ = u.set_password(None);
            u.to_string()
        }
        Err(_) => "(an invalid URL)".to_string(),
    }
}
