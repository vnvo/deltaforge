//! The Google Cloud Pub/Sub sink (`docs/src/sinks/pubsub.md`): messages by
//! the official publisher client. With `ordering` (the default) every
//! message has the message key as its ordering key: the client sends one
//! batch at a time per key and, after a failure, pauses the key; the sink
//! resumes the key and sends the whole call again.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use deltaforge_config::PubsubSinkCfg;
use deltaforge_core::encoding::avro::SourceSchemaProvider;
use deltaforge_core::{SinkError, SinkResult};
use tokio_util::sync::CancellationToken;
use zeroize::Zeroizing;

use crate::cloud::deliver::{
    CallError, CallOutcome, CloudClient, CloudMessage,
};
use crate::cloud::sink::{Backend, CloudOpts, CloudSink};
use crate::cloud::{AttrKind, Shape};

pub type PubsubSink = CloudSink<PubsubBackend>;

/// One message to publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Outgoing {
    pub data: Vec<u8>,
    pub attributes: Vec<(String, String)>,
    /// Empty: no ordering key.
    pub ordering_key: String,
}

/// What happened to one published message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Published {
    Ok,
    /// A fault worth a resend (throttling, unavailable, a timeout).
    Retry(String),
    /// The client paused the message's ordering key after an earlier
    /// failure of that key.
    Paused,
    /// A fault a resend cannot fix (missing topic, permission, invalid).
    Fatal(String),
}

/// The publisher client, behind a seam for tests.
#[async_trait]
pub(crate) trait Publish: Send + Sync {
    async fn publish(&self, topic: &str, msgs: Vec<Outgoing>)
    -> Vec<Published>;
    fn resume(&self, topic: &str, ordering_key: &str);
}

/// What the backend is made from.
pub struct PubsubConnect {
    id: String,
    endpoint: Option<String>,
    credentials_json: Option<Zeroizing<String>>,
    ordering: bool,
    retry_limit: Duration,
}

pub struct PubsubBackend {
    client: Box<dyn Publish>,
    ordering: bool,
}

impl CloudSink<PubsubBackend> {
    pub fn from_cfg(
        cfg: &PubsubSinkCfg,
        cancel: CancellationToken,
        pipeline: &str,
        source_schemas: Option<Arc<dyn SourceSchemaProvider>>,
        creds: &crate::ResolvedSinkCreds,
        table_resolver: Option<crate::elasticsearch::EsSchemaResolver>,
    ) -> anyhow::Result<Self> {
        let target = topic_path(&cfg.project, &cfg.topic);
        let opts = CloudOpts {
            key: cfg.key.as_deref(),
            message_group: None,
            envelope: &cfg.envelope,
            encoding: &cfg.encoding,
            json_wide_integers: cfg.json_wide_integers,
            max_in_flight: cfg.max_in_flight,
            max_message_bytes: cfg.max_message_bytes,
            send_timeout_secs: cfg.send_timeout_secs,
            required: cfg.required,
            target_prefix: Some(format!("projects/{}/topics/", cfg.project)),
        };
        let connect = PubsubConnect {
            id: cfg.id.clone(),
            endpoint: cfg.endpoint.clone(),
            credentials_json: creds
                .get("credentials_json")
                .map(|v| Zeroizing::new(v.to_string())),
            ordering: cfg.ordering.unwrap_or(true),
            retry_limit: Duration::from_secs(u64::from(
                cfg.send_timeout_secs.unwrap_or(30),
            )),
        };
        Self::new(
            &cfg.id,
            &target,
            opts,
            connect,
            cancel,
            pipeline,
            source_schemas,
            creds,
            table_resolver,
        )
    }
}

/// `projects/{project}/topics/{topic}`.
pub(crate) fn topic_path(project: &str, topic: &str) -> String {
    format!("projects/{project}/topics/{topic}")
}

#[async_trait]
impl Backend for PubsubBackend {
    const KIND: &'static str = "pubsub";
    const MAX_COUNT: usize = 1000;
    const SHAPE: Shape = Shape::Message;
    // Headroom under the 10 MB request limit for the topic name and the
    // request framing.
    const MAX_CALL_BYTES: Option<usize> = Some(9_500_000);
    const DEFAULT_MESSAGE_BYTES: usize = 9_000_000;
    const ATTR_KIND: AttrKind = AttrKind::Pubsub;
    const MAX_ATTRIBUTES: usize = 100;
    type Connect = PubsubConnect;

    async fn connect(c: &Self::Connect) -> SinkResult<Self> {
        let client = GcpPublisher::connect(c).await?;
        Ok(Self {
            client: Box::new(client),
            ordering: c.ordering,
        })
    }
}

#[async_trait]
impl CloudClient for PubsubBackend {
    async fn call(
        &self,
        target: &str,
        msgs: &[&CloudMessage],
    ) -> Result<CallOutcome, CallError> {
        let keys: Vec<String> = msgs
            .iter()
            .map(|m| {
                if self.ordering {
                    m.partition_key.clone().unwrap_or_default()
                } else {
                    String::new()
                }
            })
            .collect();
        let out = msgs
            .iter()
            .zip(&keys)
            .map(|(m, k)| Outgoing {
                data: m.body.clone(),
                attributes: m.attributes.clone(),
                ordering_key: k.clone(),
            })
            .collect();
        let results = self.client.publish(target, out).await;
        let mut refused = Vec::new();
        let mut paused: BTreeSet<&str> = BTreeSet::new();
        for (i, r) in results.iter().enumerate() {
            match r {
                Published::Ok => {}
                Published::Fatal(e) => {
                    return Err(CallError::Fatal(format!(
                        "the topic refused a message: {e}"
                    )));
                }
                Published::Retry(_) | Published::Paused => {
                    refused.push(i);
                    if !keys[i].is_empty() {
                        paused.insert(&keys[i]);
                    }
                }
            }
        }
        // The client pauses a key after a failure: resume it, so the whole
        // call can be sent again in order.
        for k in paused {
            self.client.resume(target, k);
        }
        if refused.is_empty() {
            Ok(CallOutcome::All)
        } else {
            Ok(CallOutcome::Some { refused })
        }
    }
}

/// The most distinct ordering keys one `Publisher` serves before the next
/// call gets a new one: the client keeps a task per key it has seen, so a
/// publisher per topic for the life of the sink would grow without bound
/// under per-row keys. A key's calls run one after another, each fully
/// resolved, so a new publisher never reorders a key.
const MAX_KEYS_PER_PUBLISHER: usize = 10_000;

/// One publisher per topic, replaced after `limit` distinct ordering keys
/// (checked at the start of a call) or when it is evicted.
struct PublisherCache<P> {
    limit: usize,
    map: HashMap<String, (P, std::collections::HashSet<u64>)>,
}

impl<P: Clone> PublisherCache<P> {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            map: HashMap::new(),
        }
    }

    /// The publisher of `topic` for a call with these ordering keys.
    fn get<'k>(
        &mut self,
        topic: &str,
        keys: impl Iterator<Item = &'k str>,
        make: impl FnOnce() -> P,
    ) -> P {
        use std::hash::{Hash, Hasher};
        if self
            .map
            .get(topic)
            .is_some_and(|(_, seen)| seen.len() >= self.limit)
        {
            self.map.remove(topic);
        }
        let (p, seen) = self
            .map
            .entry(topic.to_string())
            .or_insert_with(|| (make(), Default::default()));
        for k in keys.filter(|k| !k.is_empty()) {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            k.hash(&mut h);
            seen.insert(h.finish());
        }
        p.clone()
    }

    fn peek(&self, topic: &str) -> Option<P> {
        self.map.get(topic).map(|(p, _)| p.clone())
    }

    fn evict(&mut self, topic: &str) {
        self.map.remove(topic);
    }
}

/// The official publisher: publishers per topic from one `BasePublisher`
/// (shared connections), each batching up to a whole call.
struct GcpPublisher {
    base: google_cloud_pubsub::client::BasePublisher,
    publishers: Mutex<PublisherCache<google_cloud_pubsub::client::Publisher>>,
}

impl GcpPublisher {
    async fn connect(c: &PubsubConnect) -> SinkResult<Self> {
        use google_cloud_gax::retry_policy::RetryPolicyExt;
        df_tls::install_default_provider();
        let fatal = |what: &str, e: &dyn std::fmt::Display| SinkError::Fatal {
            details: format!("pubsub sink {}: {what}: {e}", c.id).into(),
        };
        let mut b = google_cloud_pubsub::client::BasePublisher::builder()
            .with_retry_policy(
                google_cloud_pubsub::retry_policy::RetryableErrors
                    .with_time_limit(c.retry_limit),
            );
        let emulator = std::env::var("PUBSUB_EMULATOR_HOST").ok();
        let endpoint = c
            .endpoint
            .clone()
            .or_else(|| emulator.as_ref().map(|h| format!("http://{h}")));
        if let Some(e) = &endpoint {
            b = b.with_endpoint(e.clone());
        }
        if let Some(json) = &c.credentials_json {
            let v: serde_json::Value =
                serde_json::from_str(json).map_err(|e| {
                    fatal("the service account key is not JSON", &e)
                })?;
            let creds =
                google_cloud_auth::credentials::service_account::Builder::new(
                    v,
                )
                .build()
                .map_err(|e| fatal("the service account key", &e))?;
            b = b.with_credentials(creds);
        } else if endpoint
            .as_deref()
            .is_some_and(|e| e.starts_with("http://"))
        {
            // A plaintext endpoint is an emulator: no credentials.
            b = b.with_credentials(
                google_cloud_auth::credentials::anonymous::Builder::new()
                    .build(),
            );
        }
        let base = b
            .build()
            .await
            .map_err(|e| fatal("the publisher client", &e))?;
        Ok(Self {
            base,
            publishers: Mutex::new(PublisherCache::new(MAX_KEYS_PER_PUBLISHER)),
        })
    }

    fn publisher<'k>(
        &self,
        topic: &str,
        keys: impl Iterator<Item = &'k str>,
    ) -> google_cloud_pubsub::client::Publisher {
        let mut cache =
            self.publishers.lock().unwrap_or_else(|p| p.into_inner());
        cache.get(topic, keys, || {
            // One request per key and call: a call holds at most 1,000
            // messages and fewer bytes than this.
            self.base
                .publisher(topic.to_string())
                .set_message_count_threshold(1000)
                .set_byte_threshold(9_500_000)
                .set_delay_threshold(Duration::from_millis(1))
                .build()
        })
    }
}

#[async_trait]
impl Publish for GcpPublisher {
    async fn publish(
        &self,
        topic: &str,
        msgs: Vec<Outgoing>,
    ) -> Vec<Published> {
        let p =
            self.publisher(topic, msgs.iter().map(|m| m.ordering_key.as_str()));
        let futures: Vec<_> = msgs
            .into_iter()
            .map(|m| {
                let mut msg = google_cloud_pubsub::model::Message::new()
                    .set_data(m.data)
                    .set_attributes(m.attributes);
                if !m.ordering_key.is_empty() {
                    msg = msg.set_ordering_key(m.ordering_key);
                }
                p.publish(msg)
            })
            .collect();
        let results = futures::future::join_all(futures).await;
        // A publisher whose background task stopped answers every publish
        // with `Shutdown`: the next call gets a new one.
        if results.iter().any(|r| {
            matches!(r, Err(google_cloud_pubsub::error::PublishError::Shutdown))
        }) {
            self.publishers
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .evict(topic);
        }
        results
            .into_iter()
            .map(|r| match r {
                Ok(_) => Published::Ok,
                Err(e) => classify(&e),
            })
            .collect()
    }

    fn resume(&self, topic: &str, ordering_key: &str) {
        let p = self
            .publishers
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .peek(topic);
        if let Some(p) = p {
            p.resume_publish(ordering_key);
        }
    }
}

/// The class of a publish error (as the client's own retry rules).
fn classify(e: &google_cloud_pubsub::error::PublishError) -> Published {
    use google_cloud_gax::error::rpc::Code;
    use google_cloud_pubsub::error::PublishError;
    match e {
        PublishError::OrderingKeyPaused => Published::Paused,
        PublishError::Rpc(err) => {
            let text = err.to_string();
            if let Some(status) = err.status() {
                let retry = matches!(
                    status.code,
                    Code::Aborted
                        | Code::DeadlineExceeded
                        | Code::Internal
                        | Code::ResourceExhausted
                        | Code::Unavailable
                        | Code::Unknown
                );
                return if retry {
                    Published::Retry(text)
                } else {
                    Published::Fatal(text)
                };
            }
            if let Some(s) = err.http_status_code() {
                // As the client's own retry rules.
                return if matches!(s, 429 | 500 | 502 | 503 | 504) {
                    Published::Retry(text)
                } else {
                    Published::Fatal(text)
                };
            }
            // The client's own retry loop ran out of time on a retryable
            // fault; a token fetch that failed before the call is transient.
            if err.is_exhausted()
                || err.is_transient_and_before_rpc()
                || err.is_timeout()
                || err.is_io()
                || err.is_connect()
                || err.is_transport()
            {
                Published::Retry(text)
            } else {
                Published::Fatal(text)
            }
        }
        // The client stops only when it is dropped; a resend makes a new
        // attempt within the deadline.
        _ => Published::Retry(e.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::deliver::CloudMessage;

    /// Records publishes; refuses as scripted per call number.
    #[derive(Default)]
    struct Fake {
        calls: Mutex<Vec<Vec<Outgoing>>>,
        resumed: Mutex<Vec<String>>,
        /// For call n: the result of each message (missing: Ok).
        script: Mutex<HashMap<usize, Vec<Published>>>,
    }

    #[async_trait]
    impl Publish for Fake {
        async fn publish(
            &self,
            _topic: &str,
            msgs: Vec<Outgoing>,
        ) -> Vec<Published> {
            let n = {
                let mut c = self.calls.lock().unwrap();
                c.push(msgs.clone());
                c.len() - 1
            };
            let script =
                self.script.lock().unwrap().remove(&n).unwrap_or_default();
            (0..msgs.len())
                .map(|i| script.get(i).cloned().unwrap_or(Published::Ok))
                .collect()
        }
        fn resume(&self, _topic: &str, key: &str) {
            self.resumed.lock().unwrap().push(key.to_string());
        }
    }

    fn msg(i: usize, key: &str) -> CloudMessage {
        CloudMessage {
            index: i,
            target: "projects/p/topics/t".into(),
            lane_key: Some(key.into()),
            group: None,
            body: format!("m{i}").into_bytes(),
            attributes: vec![("df-event-id".into(), format!("e{i}"))],
            dedup_id: format!("d{i}"),
            partition_key: Some(key.into()),
        }
    }

    #[tokio::test]
    async fn a_paused_key_is_resumed_and_the_call_sent_again() {
        let fake = Arc::new(Fake::default());
        fake.script.lock().unwrap().insert(
            0,
            vec![
                Published::Retry("unavailable".into()),
                Published::Paused,
                Published::Ok,
            ],
        );
        struct Shared(Arc<Fake>);
        #[async_trait]
        impl Publish for Shared {
            async fn publish(
                &self,
                t: &str,
                m: Vec<Outgoing>,
            ) -> Vec<Published> {
                self.0.publish(t, m).await
            }
            fn resume(&self, t: &str, k: &str) {
                self.0.resume(t, k)
            }
        }
        let backend = PubsubBackend {
            client: Box::new(Shared(fake.clone())),
            ordering: true,
        };
        let msgs = [msg(0, "k"), msg(1, "k"), msg(2, "j")];
        let refs: Vec<&CloudMessage> = msgs.iter().collect();
        let out = backend.call("projects/p/topics/t", &refs).await.unwrap();
        assert_eq!(
            out,
            CallOutcome::Some {
                refused: vec![0, 1]
            }
        );
        assert_eq!(*fake.resumed.lock().unwrap(), vec!["k".to_string()]);
        // Through the delivery loop: the call is sent again whole, so per
        // key the first delivery of each message keeps its order.
        let out = backend.call("projects/p/topics/t", &refs).await.unwrap();
        assert_eq!(out, CallOutcome::All);
        let calls = fake.calls.lock().unwrap().clone();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1], calls[0], "the whole call again");
        let keys: Vec<&str> =
            calls[0].iter().map(|m| m.ordering_key.as_str()).collect();
        assert_eq!(keys, ["k", "k", "j"]);
    }

    #[tokio::test]
    async fn ordering_off_sets_no_key() {
        let fake = Arc::new(Fake::default());
        struct Shared(Arc<Fake>);
        #[async_trait]
        impl Publish for Shared {
            async fn publish(
                &self,
                t: &str,
                m: Vec<Outgoing>,
            ) -> Vec<Published> {
                self.0.publish(t, m).await
            }
            fn resume(&self, t: &str, k: &str) {
                self.0.resume(t, k)
            }
        }
        fake.script
            .lock()
            .unwrap()
            .insert(0, vec![Published::Retry("x".into())]);
        let backend = PubsubBackend {
            client: Box::new(Shared(fake.clone())),
            ordering: false,
        };
        let msgs = [msg(0, "k"), msg(1, "k")];
        let refs: Vec<&CloudMessage> = msgs.iter().collect();
        backend.call("t", &refs).await.unwrap();
        let calls = fake.calls.lock().unwrap().clone();
        assert!(calls[0].iter().all(|m| m.ordering_key.is_empty()));
        assert!(fake.resumed.lock().unwrap().is_empty(), "nothing to resume");
    }

    #[tokio::test]
    async fn a_fatal_message_stops_the_call() {
        let fake = Fake::default();
        fake.script.lock().unwrap().insert(
            0,
            vec![Published::Ok, Published::Fatal("NOT_FOUND".into())],
        );
        let backend = PubsubBackend {
            client: Box::new(fake),
            ordering: true,
        };
        let msgs = [msg(0, "k"), msg(1, "j")];
        let refs: Vec<&CloudMessage> = msgs.iter().collect();
        let e = backend.call("t", &refs).await.unwrap_err();
        assert!(matches!(e, CallError::Fatal(_)), "{e:?}");
    }

    #[test]
    fn error_codes_are_classed() {
        use google_cloud_gax::error::rpc::{Code, Status};
        use google_cloud_pubsub::error::PublishError;
        let rpc = |c: Code| {
            PublishError::Rpc(Arc::new(google_cloud_pubsub::Error::service(
                Status::default().set_code(c).set_message("m"),
            )))
        };
        for c in [
            Code::Unavailable,
            Code::DeadlineExceeded,
            Code::ResourceExhausted,
            Code::Internal,
            Code::Aborted,
            Code::Unknown,
        ] {
            assert!(matches!(classify(&rpc(c)), Published::Retry(_)), "{c:?}");
        }
        for c in [
            Code::NotFound,
            Code::PermissionDenied,
            Code::InvalidArgument,
            Code::Cancelled,
        ] {
            assert!(matches!(classify(&rpc(c)), Published::Fatal(_)), "{c:?}");
        }
        assert_eq!(
            classify(&PublishError::OrderingKeyPaused),
            Published::Paused
        );
        assert!(matches!(
            classify(&PublishError::Shutdown),
            Published::Retry(_)
        ));
    }

    #[test]
    fn a_publisher_is_replaced_after_many_keys_and_on_eviction() {
        let made = std::cell::Cell::new(0usize);
        let mut cache = PublisherCache::new(10);
        let get = |cache: &mut PublisherCache<usize>,
                   keys: std::ops::Range<u32>| {
            let keys: Vec<String> = keys.map(|k| format!("k{k}")).collect();
            cache.get("t", keys.iter().map(String::as_str), || {
                made.set(made.get() + 1);
                made.get()
            })
        };
        assert_eq!(get(&mut cache, 0..6), 1);
        // Under the limit at the start of the call: the same publisher,
        // even when this call takes it over the limit.
        assert_eq!(get(&mut cache, 6..12), 1);
        // Over the limit: a new publisher for the next call.
        assert_eq!(get(&mut cache, 0..3), 2);
        // Repeated keys do not count again.
        assert_eq!(get(&mut cache, 0..3), 2);
        cache.evict("t");
        assert_eq!(get(&mut cache, 0..1), 3);
    }

    #[test]
    fn exhausted_retries_and_auth_before_rpc_are_retryable() {
        use google_cloud_gax::error::rpc::{Code, Status};
        use google_cloud_pubsub::error::PublishError;
        let wrap =
            |e: google_cloud_pubsub::Error| PublishError::Rpc(Arc::new(e));
        let unavailable = google_cloud_pubsub::Error::service(
            Status::default().set_code(Code::Unavailable),
        );
        assert!(matches!(
            classify(&wrap(google_cloud_pubsub::Error::exhausted(unavailable))),
            Published::Retry(_)
        ));
        let http = |s: u16| {
            google_cloud_pubsub::Error::http(
                s,
                Default::default(),
                Default::default(),
            )
        };
        assert!(matches!(classify(&wrap(http(503))), Published::Retry(_)));
        assert!(matches!(classify(&wrap(http(429))), Published::Retry(_)));
        assert!(matches!(classify(&wrap(http(501))), Published::Fatal(_)));
    }

    #[test]
    fn from_cfg_builds_the_topic_path() {
        let cfg: PubsubSinkCfg = serde_yaml::from_str(
            "id: g\nproject: proj\ntopic: \"t-${source.table}\"\n",
        )
        .unwrap();
        let s = PubsubSink::from_cfg(
            &cfg,
            CancellationToken::new(),
            "p",
            None,
            &crate::ResolvedSinkCreds::default(),
            None,
        );
        assert!(s.is_ok());
        assert_eq!(topic_path("proj", "t"), "projects/proj/topics/t");
    }
}
