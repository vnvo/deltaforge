//! Kubernetes: mark the pod of the active server (HA mode).
//!
//! A standby pod is ready (its readiness probe accepts a standby), so that a
//! rollout or a node drain does not wait for it to become active. The API
//! Service must then select the active pod by another means: the server that
//! holds the store gate puts the label `deltaforge.io/role=active` on its own
//! pod, and removes it from the other pods of the deployment that have it.
//!
//! The label only routes API calls. It never decides which server runs the
//! pipelines: the store gate does. A wrong label for a short time sends API
//! calls to a standby (503 `standby`) or to no pod. The labeler checks the
//! labels again every [`RECONCILE`], so a label that a late write or an
//! operator changed is corrected.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

/// The label that marks the pod of the active server.
pub const ROLE_LABEL: &str = "deltaforge.io/role";
/// The value of [`ROLE_LABEL`] on the active server's pod.
pub const ACTIVE: &str = "active";
/// Time between two checks of the labels after a success.
pub const RECONCILE: Duration = Duration::from_secs(30);
/// Longest wait between two tries after a failure.
const MAX_BACKOFF: Duration = Duration::from_secs(30);
const SERVICE_ACCOUNT: &str = "/var/run/secrets/kubernetes.io/serviceaccount";

/// Labels the pod of this server through the Kubernetes API.
pub struct PodLabeler {
    http: reqwest::Client,
    /// Base URL of the Kubernetes API.
    api: String,
    /// Bearer token file, read for every request (the kubelet rotates it).
    token_file: Option<PathBuf>,
    namespace: String,
    /// The name of this server's pod.
    pod: String,
    /// Label selector of the pods of this deployment.
    peers: String,
}

impl PodLabeler {
    /// A labeler that uses the service account of the pod: the API address
    /// from `KUBERNETES_SERVICE_HOST` and `KUBERNETES_SERVICE_PORT`, and the
    /// namespace, CA and token files of the service account.
    pub fn in_cluster(pod: String, peers: String) -> Result<Self> {
        let host = std::env::var("KUBERNETES_SERVICE_HOST")
            .context("KUBERNETES_SERVICE_HOST is not set: not in a pod")?;
        let port = std::env::var("KUBERNETES_SERVICE_PORT")
            .context("KUBERNETES_SERVICE_PORT is not set: not in a pod")?;
        let host = if host.contains(':') {
            format!("[{host}]")
        } else {
            host
        };
        Self::from_service_account(
            Path::new(SERVICE_ACCOUNT),
            format!("https://{host}:{port}"),
            pod,
            peers,
        )
    }

    /// A labeler for the API at `api` that uses the service account files
    /// in `dir` (`namespace`, `ca.crt`, `token`).
    pub fn from_service_account(
        dir: &Path,
        api: String,
        pod: String,
        peers: String,
    ) -> Result<Self> {
        let read = |name: &str| {
            std::fs::read(dir.join(name)).with_context(|| {
                format!("read the service account file {name}")
            })
        };
        let namespace = String::from_utf8(read("namespace")?)
            .context("the service account namespace is not UTF-8")?
            .trim()
            .to_string();
        let cas = reqwest::Certificate::from_pem_bundle(&read("ca.crt")?)
            .context("read the service account ca.crt")?;
        if cas.is_empty() {
            bail!("the service account ca.crt has no PEM certificate");
        }
        let http = cas
            .into_iter()
            .fold(reqwest::Client::builder(), |b, ca| {
                b.add_root_certificate(ca)
            })
            .timeout(Duration::from_secs(10))
            .build()
            .context("build the Kubernetes API client")?;
        Ok(Self::new(
            http,
            api,
            Some(dir.join("token")),
            namespace,
            pod,
            peers,
        ))
    }

    pub fn new(
        http: reqwest::Client,
        api: String,
        token_file: Option<PathBuf>,
        namespace: String,
        pod: String,
        peers: String,
    ) -> Self {
        Self {
            http,
            api: api.trim_end_matches('/').to_string(),
            token_file,
            namespace,
            pod,
            peers,
        }
    }

    fn authorized(
        &self,
        req: reqwest::RequestBuilder,
    ) -> Result<reqwest::RequestBuilder> {
        let Some(file) = &self.token_file else {
            return Ok(req);
        };
        let token = std::fs::read_to_string(file)
            .context("read the service account token")?;
        Ok(req.bearer_auth(token.trim()))
    }

    fn pods_url(&self) -> String {
        format!("{}/api/v1/namespaces/{}/pods", self.api, self.namespace)
    }

    /// The pods of this deployment that have the active label.
    async fn labeled(&self) -> Result<Vec<String>> {
        let selector = if self.peers.is_empty() {
            format!("{ROLE_LABEL}={ACTIVE}")
        } else {
            format!("{},{ROLE_LABEL}={ACTIVE}", self.peers)
        };
        let resp = self
            .authorized(
                self.http
                    .get(self.pods_url())
                    .query(&[("labelSelector", selector)]),
            )?
            .send()
            .await
            .context("list the pods")?;
        let status = resp.status();
        if !status.is_success() {
            bail!(
                "list the pods: {status}: {}",
                resp.text().await.unwrap_or_default()
            );
        }
        let list: serde_json::Value =
            resp.json().await.context("read the pod list")?;
        Ok(list["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|p| p["metadata"]["name"].as_str())
            .map(str::to_string)
            .collect())
    }

    /// Set (`Some`) or remove (`None`) the role label of the pod `name`. A
    /// pod that no longer exists needs no removal.
    async fn set_label(&self, name: &str, value: Option<&str>) -> Result<()> {
        let body = serde_json::json!({
            "metadata": { "labels": { ROLE_LABEL: value } }
        });
        let resp = self
            .authorized(
                self.http
                    .patch(format!("{}/{name}", self.pods_url()))
                    .header("content-type", "application/merge-patch+json")
                    .body(body.to_string()),
            )?
            .send()
            .await
            .with_context(|| format!("label the pod {name}"))?;
        let status = resp.status();
        if status.is_success()
            || (value.is_none() && status == reqwest::StatusCode::NOT_FOUND)
        {
            return Ok(());
        }
        bail!(
            "label the pod {name}: {status}: {}",
            resp.text().await.unwrap_or_default()
        )
    }

    /// Remove the active label from this server's pod. A server calls it
    /// when it starts, before it waits for the gate: a pod restarted after a
    /// crash keeps the label of its earlier process, and a Service would
    /// send API calls to it while it is a standby, until the new active
    /// server moves the label.
    pub async fn clear_own(&self) -> Result<()> {
        self.set_label(&self.pod, None).await
    }

    /// Make this server's pod the only pod of the deployment with the
    /// active label: remove the label from the others first, so that API
    /// calls never go to two pods.
    pub async fn mark_active(&self) -> Result<()> {
        let labeled = self.labeled().await?;
        for other in labeled.iter().filter(|p| **p != self.pod) {
            self.set_label(other, None).await?;
            info!(pod = %other, "kubernetes: removed the active label");
        }
        if !labeled.contains(&self.pod) {
            self.set_label(&self.pod, Some(ACTIVE)).await?;
            info!(pod = %self.pod, "kubernetes: labeled this pod active");
        }
        Ok(())
    }

    /// Run [`Self::mark_active`] now, then every [`RECONCILE`], until
    /// `stop`. A failure is logged and tried again with a backoff; it never
    /// stops the server.
    pub fn spawn(self, stop: CancellationToken) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut backoff = Duration::from_secs(1);
            loop {
                let wait = match self.mark_active().await {
                    Ok(()) => {
                        backoff = Duration::from_secs(1);
                        RECONCILE
                    }
                    Err(e) => {
                        warn!(
                            error = %format!("{e:#}"),
                            retry_in = ?backoff,
                            "kubernetes: cannot set the active pod label; \
                             API calls through the Service can miss the \
                             active server until it is set"
                        );
                        let wait = backoff;
                        backoff = (backoff * 2).min(MAX_BACKOFF);
                        wait
                    }
                };
                tokio::select! {
                    _ = stop.cancelled() => return,
                    _ = tokio::time::sleep(wait) => {}
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::extract::{Path as UrlPath, Query, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::get;
    use std::collections::{BTreeMap, HashMap};
    use std::sync::Arc;

    type Labels = BTreeMap<String, String>;

    /// A Kubernetes API with pods in the namespace `ns`: list by label
    /// selector (`k=v` terms only) and merge-patch of labels.
    #[derive(Clone, Default)]
    struct Api {
        pods: Arc<parking_lot::Mutex<BTreeMap<String, Labels>>>,
        patches: Arc<parking_lot::Mutex<Vec<String>>>,
        tokens: Arc<parking_lot::Mutex<Vec<String>>>,
        refuse: Arc<std::sync::atomic::AtomicBool>,
    }

    fn token(h: &HeaderMap) -> String {
        h.get("authorization")
            .map(|v| v.to_str().unwrap().to_string())
            .unwrap_or_default()
    }

    async fn list(
        State(api): State<Api>,
        headers: HeaderMap,
        Query(q): Query<HashMap<String, String>>,
    ) -> Result<axum::Json<serde_json::Value>, StatusCode> {
        api.tokens.lock().push(token(&headers));
        if api.refuse.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(StatusCode::FORBIDDEN);
        }
        let terms: Vec<(String, String)> = q["labelSelector"]
            .split(',')
            .map(|t| {
                let (k, v) = t.split_once('=').unwrap();
                (k.to_string(), v.to_string())
            })
            .collect();
        let items: Vec<_> = api
            .pods
            .lock()
            .iter()
            .filter(|(_, l)| terms.iter().all(|(k, v)| l.get(k) == Some(v)))
            .map(|(n, _)| serde_json::json!({"metadata": {"name": n}}))
            .collect();
        Ok(axum::Json(serde_json::json!({ "items": items })))
    }

    async fn patch(
        State(api): State<Api>,
        UrlPath(name): UrlPath<String>,
        headers: HeaderMap,
        body: String,
    ) -> StatusCode {
        api.tokens.lock().push(token(&headers));
        assert_eq!(
            headers["content-type"], "application/merge-patch+json",
            "a merge patch"
        );
        let mut pods = api.pods.lock();
        let Some(labels) = pods.get_mut(&name) else {
            return StatusCode::NOT_FOUND;
        };
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        for (k, val) in v["metadata"]["labels"].as_object().unwrap() {
            match val.as_str() {
                Some(s) => labels.insert(k.clone(), s.to_string()),
                None => labels.remove(k),
            };
        }
        api.patches.lock().push(name);
        StatusCode::OK
    }

    async fn serve(api: Api) -> String {
        let app = Router::new()
            .route("/api/v1/namespaces/ns/pods", get(list))
            .route(
                "/api/v1/namespaces/ns/pods/{name}",
                axum::routing::patch(patch),
            )
            .with_state(api);
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
        format!("http://{addr}")
    }

    fn pod(api: &Api, name: &str, labels: &[(&str, &str)]) {
        api.pods.lock().insert(
            name.into(),
            labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
        );
    }

    fn role(api: &Api, name: &str) -> Option<String> {
        api.pods.lock()[name].get(ROLE_LABEL).cloned()
    }

    fn labeler(url: String, token: Option<PathBuf>, me: &str) -> PodLabeler {
        PodLabeler::new(
            reqwest::Client::new(),
            url,
            token,
            "ns".into(),
            me.into(),
            "app=df,release=a".into(),
        )
    }

    #[tokio::test]
    async fn the_active_pod_is_the_only_labeled_pod_of_its_deployment() {
        let api = Api::default();
        pod(
            &api,
            "a-0",
            &[("app", "df"), ("release", "a"), (ROLE_LABEL, ACTIVE)],
        );
        pod(&api, "a-1", &[("app", "df"), ("release", "a")]);
        // Another release in the namespace keeps its own active pod.
        pod(
            &api,
            "b-0",
            &[("app", "df"), ("release", "b"), (ROLE_LABEL, ACTIVE)],
        );
        let url = serve(api.clone()).await;

        labeler(url.clone(), None, "a-1")
            .mark_active()
            .await
            .unwrap();
        assert_eq!(role(&api, "a-0"), None);
        assert_eq!(role(&api, "a-1").as_deref(), Some(ACTIVE));
        assert_eq!(role(&api, "b-0").as_deref(), Some(ACTIVE));
        // The old label is removed before the new one is set.
        assert_eq!(*api.patches.lock(), ["a-0", "a-1"]);
        // Its other labels stay.
        assert_eq!(api.pods.lock()["a-0"].len(), 2);

        // A second check changes nothing.
        labeler(url, None, "a-1").mark_active().await.unwrap();
        assert_eq!(api.patches.lock().len(), 2);
    }

    #[tokio::test]
    async fn a_starting_server_removes_the_label_of_its_own_pod() {
        let api = Api::default();
        pod(
            &api,
            "a-0",
            &[("app", "df"), ("release", "a"), (ROLE_LABEL, ACTIVE)],
        );
        let url = serve(api.clone()).await;
        labeler(url.clone(), None, "a-0").clear_own().await.unwrap();
        assert_eq!(role(&api, "a-0"), None);
        assert_eq!(api.pods.lock()["a-0"].len(), 2);
        // A pod that the API does not know needs no removal.
        labeler(url, None, "gone").clear_own().await.unwrap();
    }

    #[tokio::test]
    async fn each_request_reads_the_token_file_again() {
        let api = Api::default();
        pod(&api, "a-0", &[("app", "df"), ("release", "a")]);
        let url = serve(api.clone()).await;
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("token");
        std::fs::write(&file, "one\n").unwrap();
        let l = labeler(url, Some(file.clone()), "a-0");
        l.mark_active().await.unwrap();
        std::fs::write(&file, "two\n").unwrap();
        l.mark_active().await.unwrap();
        assert_eq!(
            *api.tokens.lock(),
            ["Bearer one", "Bearer one", "Bearer two"]
        );
    }

    #[tokio::test]
    async fn a_refused_request_is_an_error_that_names_the_status() {
        let api = Api::default();
        api.refuse.store(true, std::sync::atomic::Ordering::Relaxed);
        let url = serve(api.clone()).await;
        let err = labeler(url, None, "a-0").mark_active().await.unwrap_err();
        assert!(format!("{err:#}").contains("403"), "{err:#}");
    }

    #[tokio::test]
    async fn the_labeler_tries_again_after_a_failure_until_it_stops() {
        let api = Api::default();
        pod(&api, "a-0", &[("app", "df"), ("release", "a")]);
        api.refuse.store(true, std::sync::atomic::Ordering::Relaxed);
        let url = serve(api.clone()).await;
        let stop = CancellationToken::new();
        let task = labeler(url, None, "a-0").spawn(stop.clone());
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(role(&api, "a-0"), None);
        api.refuse
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while role(&api, "a-0").is_none() {
            assert!(std::time::Instant::now() < deadline, "never labeled");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        stop.cancel();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("stops on cancel")
            .unwrap();
    }

    #[test]
    fn service_account_files_give_the_namespace() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("namespace"), "prod\n").unwrap();
        std::fs::write(dir.path().join("ca.crt"), TEST_CA).unwrap();
        let l = PodLabeler::from_service_account(
            dir.path(),
            "https://10.0.0.1:443/".into(),
            "p".into(),
            "".into(),
        )
        .unwrap();
        assert_eq!(l.namespace, "prod");
        assert_eq!(
            l.pods_url(),
            "https://10.0.0.1:443/api/v1/namespaces/prod/pods"
        );
        assert_eq!(l.token_file, Some(dir.path().join("token")));
        std::fs::write(dir.path().join("ca.crt"), "not a pem").unwrap();
        assert!(
            PodLabeler::from_service_account(
                dir.path(),
                "https://x".into(),
                "p".into(),
                "".into()
            )
            .is_err()
        );
    }

    /// A self-signed certificate (no key kept): only its PEM form matters.
    const TEST_CA: &str = "\
-----BEGIN CERTIFICATE-----\n\
MIIBejCCASGgAwIBAgIUcxV6a6azzHeYanPnb6tY3HmZiiQwCgYIKoZIzj0EAwIw\n\
EjEQMA4GA1UEAwwHdGVzdC1jYTAgFw0yNjEyMTgxOTE2MjJaGA8yMTI2MTEyNDE5\n\
MTYyMlowEjEQMA4GA1UEAwwHdGVzdC1jYTBZMBMGByqGSM49AgEGCCqGSM49AwEH\n\
A0IABH2daLKqlsshwYkD9pFCqtYNqGur+1bSvW8EJC9lvHsIZeLtpzuchXNICQQg\n\
tINOhSMp8xXpJ87DcdmsWWJTzsejUzBRMB0GA1UdDgQWBBSezPRCHDj/WC1xYVrF\n\
CLzQBfhpSDAfBgNVHSMEGDAWgBSezPRCHDj/WC1xYVrFCLzQBfhpSDAPBgNVHRMB\n\
Af8EBTADAQH/MAoGCCqGSM49BAMCA0cAMEQCIGFVbgokpTb7LSle/lFKH/RxINdQ\n\
u+n1tcsms56FrzQQAiBiNSIll0HaVV3hOtIRh7yWGvkeyoRhds8QmRrpF1uApQ==\n\
-----END CERTIFICATE-----\n";
}
