//! Elasticsearch HTTP transport: `_bulk` and index creation over reqwest.

use async_trait::async_trait;
use deltaforge_config::ElasticsearchSinkCfg;

/// Effective ES auth after reference resolution (protected runtime values; never
/// serialized). Distinct from the config `EsAuth`, which may carry references.
#[derive(Clone, Default)]
pub enum EsAuthResolved {
    Basic {
        username: String,
        password: zeroize::Zeroizing<String>,
    },
    ApiKey {
        api_key: zeroize::Zeroizing<String>,
    },
    #[default]
    None,
}

/// Compute the effective ES auth from config auth (which may carry references) plus the
/// resolved credential values. A reference wins over an inline value; inline values are
/// `${ENV}`-expanded. Basic requires both username and password; ApiKey requires the key.
pub fn resolve_es_auth(
    cfg_auth: &Option<deltaforge_config::EsAuth>,
    creds: &crate::ResolvedSinkCreds,
) -> anyhow::Result<EsAuthResolved> {
    use deltaforge_config::EsAuth;
    let eff = |field: &str,
               inline: &Option<String>|
     -> anyhow::Result<Option<String>> {
        if let Some(v) = creds.get(field) {
            return Ok(Some(v.to_string()));
        }
        match inline {
            Some(s) => Ok(Some(shellexpand::env(s)?.into_owned())),
            None => Ok(None),
        }
    };
    match cfg_auth {
        None | Some(EsAuth::None) => Ok(EsAuthResolved::None),
        Some(EsAuth::Basic {
            username, password, ..
        }) => match (eff("username", username)?, eff("password", password)?) {
            (Some(u), Some(p)) => Ok(EsAuthResolved::Basic {
                username: u,
                password: zeroize::Zeroizing::new(p),
            }),
            _ => anyhow::bail!(
                "elasticsearch basic auth requires both username and password \
                 (inline or reference)"
            ),
        },
        Some(EsAuth::ApiKey { api_key, .. }) => {
            match eff("api_key", api_key)? {
                Some(k) => Ok(EsAuthResolved::ApiKey {
                    api_key: zeroize::Zeroizing::new(k),
                }),
                None => anyhow::bail!(
                    "elasticsearch api_key auth requires api_key (inline or \
                     reference)"
                ),
            }
        }
    }
}
use deltaforge_core::SinkError;
use serde_json::{Value, json};
use std::time::Duration;

/// The transport the sink drives. A trait so tests can inject a capturing fake
/// without a live Elasticsearch.
#[async_trait]
pub trait EsTransport: Send + Sync {
    /// POST an NDJSON `_bulk` body; return the response body bytes on success.
    async fn bulk(&self, body: Vec<u8>) -> Result<Vec<u8>, SinkError>;

    /// Send `method path` with an optional JSON body; return the status
    /// and the JSON answer (`{}` when it has none), whatever the status.
    /// `Err` only when no answer arrived (connect, timeout, I/O): the
    /// outcome of a mutation is then unknown.
    async fn send_json(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), SinkError>;

    /// GET `path` (relative to the cluster URL, e.g. `orders/_count`) as
    /// JSON.
    async fn get_json(&self, path: &str) -> Result<Value, SinkError>;
}

pub struct ElasticsearchClient {
    /// Built again when a certificate file of the `tls` block changes.
    http: std::sync::Arc<df_tls::reload::Reloading<reqwest::Client>>,
    base: String,
    auth: EsAuthResolved,
    timeout: Duration,
}

impl ElasticsearchClient {
    pub fn new(
        cfg: &ElasticsearchSinkCfg,
        auth: EsAuthResolved,
    ) -> anyhow::Result<Self> {
        let timeout = Duration::from_secs(cfg.send_timeout_secs);
        let http = df_tls::reload::http_client(
            &format!("sink {}", cfg.id),
            &cfg.url,
            cfg.tls.as_ref(),
            move |tls| {
                reqwest::Client::builder()
                    .timeout(timeout)
                    .use_preconfigured_tls(tls)
                    .build()
                    .map_err(|e| e.to_string())
            },
        )
        .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(Self {
            http: std::sync::Arc::new(http),
            base: cfg.url.trim_end_matches('/').to_string(),
            auth,
            timeout: Duration::from_secs(cfg.send_timeout_secs),
        })
    }

    /// Every action must target an alias (the sink's fenced write alias):
    /// an index, create or update action through a removed alias fails
    /// instead of auto-creating an index.
    pub fn bulk_url(&self) -> String {
        format!("{}/_bulk?require_alias=true", self.base)
    }

    pub fn index_url(&self, index: &str) -> String {
        format!("{}/{}", self.base, index)
    }

    /// Apply the configured auth to a request builder.
    fn with_auth(
        &self,
        req: reqwest::RequestBuilder,
    ) -> reqwest::RequestBuilder {
        match &self.auth {
            EsAuthResolved::Basic { username, password } => {
                req.basic_auth(username, Some(password.as_str()))
            }
            EsAuthResolved::ApiKey { api_key } => req.header(
                "Authorization",
                format!("ApiKey {}", api_key.as_str()),
            ),
            EsAuthResolved::None => req,
        }
    }

    /// Map a transport-level send error to a `SinkError`.
    fn send_err(&self, e: reqwest::Error) -> SinkError {
        if let Some(why) = df_tls::tls_failure(&e) {
            SinkError::Fatal {
                details: format!("elasticsearch TLS failure: {why}").into(),
            }
        } else if e.is_timeout() {
            SinkError::Backpressure {
                details: format!(
                    "elasticsearch request timeout after {:?}",
                    self.timeout
                )
                .into(),
            }
        } else if e.is_connect() {
            SinkError::Connect {
                details: e.to_string().into(),
            }
        } else {
            SinkError::Io(std::io::Error::other(e.to_string()))
        }
    }

    /// Map a non-2xx status to a `SinkError` (retryable vs terminal).
    fn status_err(code: reqwest::StatusCode, text: String) -> SinkError {
        use reqwest::StatusCode as S;
        match code {
            S::UNAUTHORIZED | S::FORBIDDEN => SinkError::Auth {
                details: text.into(),
            },
            // Overloaded / unavailable → retry the whole batch.
            S::TOO_MANY_REQUESTS
            | S::SERVICE_UNAVAILABLE
            | S::GATEWAY_TIMEOUT => SinkError::Backpressure {
                details: format!("elasticsearch {code}: {text}").into(),
            },
            _ => SinkError::Io(std::io::Error::other(format!(
                "elasticsearch {code}: {text}"
            ))),
        }
    }
}

#[async_trait]
impl EsTransport for ElasticsearchClient {
    async fn get_json(&self, path: &str) -> Result<Value, SinkError> {
        let req = self.http.current().get(format!("{}/{path}", self.base));
        let resp = self
            .with_auth(req)
            .send()
            .await
            .map_err(|e| self.send_err(e))?;
        let code = resp.status();
        if code.is_success() {
            return resp.json().await.map_err(|e| self.send_err(e));
        }
        let text = resp.text().await.unwrap_or_default();
        Err(Self::status_err(code, text))
    }

    async fn bulk(&self, body: Vec<u8>) -> Result<Vec<u8>, SinkError> {
        let req = self
            .http
            .current()
            .post(self.bulk_url())
            .header("Content-Type", "application/x-ndjson")
            .body(body);
        let resp = self
            .with_auth(req)
            .send()
            .await
            .map_err(|e| self.send_err(e))?;
        let code = resp.status();
        if code.is_success() {
            let bytes = resp.bytes().await.map_err(|e| self.send_err(e))?;
            return Ok(bytes.to_vec());
        }
        let text = resp.text().await.unwrap_or_default();
        Err(Self::status_err(code, text))
    }

    async fn send_json(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<&Value>,
    ) -> Result<(u16, Value), SinkError> {
        let mut req = self
            .http
            .current()
            .request(method, format!("{}/{path}", self.base));
        if let Some(b) = body {
            req = req.json(b);
        }
        let resp = self
            .with_auth(req)
            .send()
            .await
            .map_err(|e| self.send_err(e))?;
        let code = resp.status().as_u16();
        let bytes = resp.bytes().await.map_err(|e| self.send_err(e))?;
        Ok((code, serde_json::from_slice(&bytes).unwrap_or(json!({}))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_config::EsVersionSource;

    fn cfg() -> ElasticsearchSinkCfg {
        ElasticsearchSinkCfg {
            id: "e".into(),
            url: "http://es:9200".into(),
            index: "t".into(),
            auto_create_index: true,
            id_fields: vec![],
            id_separator: "_".into(),
            version_source: EsVersionSource::SourcePosition,
            auth: Some(deltaforge_config::EsAuth::Basic {
                username: Some("elastic".into()),
                password: Some("pw".into()),
                username_ref: None,
                password_ref: None,
            }),
            tls: None,
            send_timeout_secs: 30,
            required: Some(true),
        }
    }

    #[test]
    fn builds_client_and_urls() {
        let c = ElasticsearchClient::new(&cfg(), EsAuthResolved::None).unwrap();
        assert_eq!(c.bulk_url(), "http://es:9200/_bulk?require_alias=true");
        assert_eq!(c.index_url("orders"), "http://es:9200/orders");
    }

    #[test]
    fn trims_trailing_slash_from_base() {
        let mut cf = cfg();
        cf.url = "http://es:9200/".into();
        let c = ElasticsearchClient::new(&cf, EsAuthResolved::None).unwrap();
        assert_eq!(c.bulk_url(), "http://es:9200/_bulk?require_alias=true");
    }
}
