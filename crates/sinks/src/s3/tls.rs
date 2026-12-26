//! TLS for the S3 object store: the `df-tls` client config of every
//! DeltaForge client (trusted CAs, `tls` block, `--tls-ca-file`), and a
//! TLS failure that stops the sink instead of being retried.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use deltaforge_core::{SinkError, SinkResult};
use object_store::client::{
    ClientOptions, HttpClient, HttpConnector, HttpError, HttpErrorKind,
    HttpRequest, HttpResponse, HttpService,
};

/// The object store client defaults (`ClientOptions`).
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// The first TLS failure of one object store, shared by the store's HTTP
/// client and the sink that uses the store.
#[derive(Clone, Debug, Default)]
pub struct TlsWatch(Arc<Mutex<Option<String>>>);

impl TlsWatch {
    fn record(&self, why: String) {
        let mut slot = self.0.lock().expect("tls watch lock");
        slot.get_or_insert(why);
    }

    /// The recorded TLS failure, if any.
    pub fn failure(&self) -> Option<String> {
        self.0.lock().expect("tls watch lock").clone()
    }

    /// After a TLS failure, an error of the sink is fatal and names the
    /// TLS cause.
    pub fn gate<T>(&self, result: SinkResult<T>) -> SinkResult<T> {
        match (result, self.failure()) {
            (Err(e), Some(why)) => Err(SinkError::Fatal {
                details: format!("s3 TLS failure: {why} ({e})").into(),
            }),
            (result, _) => result,
        }
    }

    /// The same for an `anyhow` error at startup.
    pub fn gate_startup<T>(
        &self,
        result: anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        match (result, self.failure()) {
            (Err(e), Some(why)) => {
                Err(anyhow::anyhow!("s3 TLS failure: {why} ({e:#})"))
            }
            (result, _) => result,
        }
    }
}

/// Builds the store's HTTP client from the `tls` block.
#[derive(Debug)]
pub(crate) struct Connector {
    /// The component name of the expiry metric, for example `sink s3-main`.
    pub(crate) component: String,
    pub(crate) tls: df_tls::TlsCfg,
    pub(crate) watch: TlsWatch,
}

impl Connector {
    /// The rustls config, also to refuse a bad certificate file at startup.
    pub(crate) fn rustls_config(
        &self,
    ) -> Result<rustls::ClientConfig, df_tls::Error> {
        let mut config =
            df_tls::client_config_of(&self.component, &self.tls.client_tls())?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(config)
    }
}

/// The rustls config of the store's HTTP client, for the connection
/// check of `deltaforge preflight`.
pub(crate) fn preflight_config(
    component: &str,
    tls: &df_tls::TlsCfg,
) -> Result<rustls::ClientConfig, df_tls::Error> {
    Connector {
        component: component.to_string(),
        tls: tls.clone(),
        watch: TlsWatch::default(),
    }
    .rustls_config()
}

impl HttpConnector for Connector {
    fn connect(
        &self,
        _options: &ClientOptions,
    ) -> object_store::Result<HttpClient> {
        let generic = |e: Box<dyn std::error::Error + Send + Sync>| {
            object_store::Error::Generic {
                store: "S3",
                source: e,
            }
        };
        // Built again when a file of the `tls` block changes.
        let this = Connector {
            component: self.component.clone(),
            tls: self.tls.clone(),
            watch: self.watch.clone(),
        };
        let client = df_tls::reload::Reloading::every(
            self.component.clone(),
            self.tls.files(),
            df_tls::reload::CLIENT_CHECK_EVERY,
            move || {
                let config = this.rustls_config().map_err(|e| e.to_string())?;
                reqwest::Client::builder()
                    .use_preconfigured_tls(config)
                    .timeout(REQUEST_TIMEOUT)
                    .connect_timeout(CONNECT_TIMEOUT)
                    .build()
                    .map_err(|e| e.to_string())
            },
        )
        .map_err(|e| generic(e.into()))?;
        Ok(HttpClient::new(Service {
            client: Arc::new(client),
            watch: self.watch.clone(),
        }))
    }
}

#[derive(Debug)]
struct Service {
    client: Arc<df_tls::reload::Reloading<reqwest::Client>>,
    watch: TlsWatch,
}

#[async_trait]
impl HttpService for Service {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let client = self.client.current();
        match client.call(req).await {
            Err(e) => match df_tls::tls_failure(&e) {
                // Not retried: the object store retries only connect,
                // request and timeout errors.
                Some(why) => {
                    self.watch.record(why);
                    Err(HttpError::new(HttpErrorKind::Unknown, e))
                }
                None => Err(e),
            },
            ok => ok,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_after_a_tls_failure_is_fatal_and_names_the_cause() {
        let watch = TlsWatch::default();
        let io = || -> SinkResult<()> {
            Err(SinkError::Io(std::io::Error::other("upload failed")))
        };
        assert!(matches!(watch.gate(io()), Err(SinkError::Io(_))));
        assert!(watch.gate(Ok(())).is_ok());

        watch.record("invalid peer certificate: UnknownIssuer".into());
        watch.record("a later failure".into());
        let Err(SinkError::Fatal { details }) = watch.gate(io()) else {
            panic!("not fatal");
        };
        assert!(details.contains("s3 TLS failure: invalid peer certificate"));
        assert!(details.contains("upload failed"));
        assert!(!details.contains("a later failure"));
        assert!(watch.gate(Ok(())).is_ok());
    }
}
