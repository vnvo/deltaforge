//! Events into cloud messages: the target, key and group (routing override
//! first, then the templates), the payload (the configured envelope and
//! encoding; Avro and Protobuf as base64 text), the attributes and the
//! per-event limits.

use base64::Engine as _;
use common::CompiledTemplate;
use deltaforge_core::encoding::avro::AvroEncoder;
use deltaforge_core::envelope::Envelope;
use deltaforge_core::incident::{
    CauseCode, Component, EvidenceKey as K, ReasonCode, Retryability,
    SafetyState,
};
use deltaforge_core::{
    Event, IncidentDraft, NativeOpts, SinkError, SinkResult,
};

use super::deliver::CloudMessage;
use super::ids::{dedup_id, unique_ids};
use crate::row_key::DefaultKey;

/// The form of a service's messages.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
    /// SQS, SNS: a text body (binary payloads as base64) and message
    /// attributes.
    Attributes,
    /// Kinesis: the payload bytes as they are, no attributes, a partition
    /// key.
    Record,
    /// Pub/Sub: the payload bytes as they are, message attributes, an
    /// ordering key.
    Message,
}

/// The attribute rules of a service.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttrKind {
    /// SQS and SNS message attributes.
    Aws,
    /// Pub/Sub attributes: a name of 1 to 256 bytes, not starting with
    /// `goog`; a value of at most 1,024 bytes.
    Pubsub,
}

/// How a sink turns events into messages.
pub(crate) struct Prepare {
    pub sink_id: String,
    /// The queue, topic or stream (a `${path}` template).
    pub target: CompiledTemplate,
    pub key: Option<CompiledTemplate>,
    /// The FIFO message group (default: the key).
    pub group: Option<CompiledTemplate>,
    pub fifo: bool,
    pub envelope: Box<dyn Envelope>,
    pub json_opts: NativeOpts,
    /// The registry encoder (Avro or Protobuf), if any.
    pub avro: Option<AvroEncoder>,
    /// The `content-type` attribute.
    pub content_type: &'static str,
    pub max_message_bytes: usize,
    pub max_attributes: usize,
    pub shape: Shape,
    /// The table lookup (`namespace.table` to its primary key) for the
    /// default key of a record: the table and the row's primary key values.
    pub default_key: Option<crate::row_key::TableResolver>,
    pub attr_kind: AttrKind,
    /// Put before a routing topic override that is not a full name
    /// (Pub/Sub: `projects/{project}/topics/`).
    pub target_prefix: Option<String>,
}

/// An event in progress: its target, key and payload.
struct Ready {
    index: usize,
    target: String,
    key: Option<String>,
    group: Option<String>,
    payload: Vec<u8>,
    binary: bool,
}

impl Prepare {
    /// The messages of `events` (in order) and the events that failed on
    /// their own (DLQ-eligible).
    /// An error that is not DLQ-eligible (a registry that cannot be
    /// reached, a schema the registry rejects) fails the whole batch.
    pub(crate) async fn prepare(
        &self,
        events: &[Event],
    ) -> SinkResult<(Vec<CloudMessage>, Vec<(usize, SinkError)>)> {
        let mut failed = Vec::new();
        if let Some(encoder) = &self.avro {
            encoder
                .resolve_ahead(events.iter().filter(|e| !raw(e)).filter_map(
                    |e| {
                        self.target_of(e)
                            .ok()
                            .map(|t| (registry_topic(&t).to_string(), e))
                    },
                ))
                .await;
        }
        let mut ready = Vec::with_capacity(events.len());
        let dk = DefaultKey::new(self.default_key.clone());
        for (index, e) in events.iter().enumerate() {
            match self.ready(index, e, &dk).await {
                Ok(r) => ready.push(r),
                Err(err) if err.is_dlq_eligible() => failed.push((index, err)),
                Err(err) => return Err(err),
            }
        }
        let evs: Vec<&Event> = ready.iter().map(|r| &events[r.index]).collect();
        let payloads: Vec<&[u8]> =
            ready.iter().map(|r| r.payload.as_slice()).collect();
        let ids = unique_ids(&evs, &payloads);
        let mut msgs = Vec::with_capacity(ready.len());
        for (r, unique_id) in ready.into_iter().zip(ids) {
            let e = &events[r.index];
            if self.shape == Shape::Record {
                let pk = r.key.as_deref().map(super::ids::partition_key);
                let m = CloudMessage {
                    index: r.index,
                    target: r.target,
                    lane_key: pk.clone(),
                    group: None,
                    body: r.payload,
                    attributes: Vec::new(),
                    dedup_id: dedup_id(&unique_id),
                    partition_key: pk,
                };
                if m.size() > self.max_message_bytes {
                    failed.push((
                        m.index,
                        self.too_large(
                            "message_too_large",
                            &format!(
                                "a record of {} bytes (data and partition key), the most is {}",
                                m.size(),
                                self.max_message_bytes
                            ),
                        ),
                    ));
                } else {
                    msgs.push(m);
                }
                continue;
            }
            let message = self.shape == Shape::Message;
            let body = if message {
                r.payload
            } else if r.binary {
                base64::engine::general_purpose::STANDARD
                    .encode(&r.payload)
                    .into_bytes()
            } else {
                match String::from_utf8(r.payload) {
                    Ok(s) => s.into_bytes(),
                    Err(_) => {
                        failed.push((
                            r.index,
                            self.too_large(
                                "payload_not_text",
                                "the payload is not UTF-8 text",
                            ),
                        ));
                        continue;
                    }
                }
            };
            let routing_headers =
                e.routing.as_ref().and_then(|r| r.headers.as_ref());
            // The event id a processor chose (the outbox `event_id`
            // column) is the message's `df-event-id`; the deduplication id
            // stays the event's own.
            let event_id = routing_headers
                .and_then(|h| h.get("df-event-id"))
                .cloned()
                .unwrap_or_else(|| unique_id.clone());
            // A raw payload (the outbox `raw_payload`) is JSON, whatever
            // the sink's encoding.
            let content_type = if raw(e) {
                "application/json"
            } else {
                self.content_type
            };
            let mut attributes = vec![
                ("df-event-id".to_string(), event_id),
                ("content-type".to_string(), content_type.to_string()),
            ];
            if let Some(k) = &r.key {
                // Pub/Sub: the key as the ordering key (hashed when over the
                // attribute value limit).
                let v = if self.attr_kind == AttrKind::Pubsub {
                    super::ids::ordering_key(k)
                } else {
                    k.clone()
                };
                attributes.push(("df-key".to_string(), v));
            }
            if r.binary && !message {
                attributes
                    .push(("df-encoding".to_string(), "base64".to_string()));
            }
            if let Some(h) = routing_headers {
                let mut h: Vec<_> = h
                    .iter()
                    .filter(|(k, _)| k.as_str() != "df-event-id")
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                h.sort();
                attributes.extend(h);
            }
            let lane_key = if r.group.is_some() {
                r.group.clone()
            } else {
                r.key.clone()
            };
            let m = CloudMessage {
                index: r.index,
                target: r.target,
                lane_key,
                group: r.group,
                body,
                attributes,
                dedup_id: dedup_id(&unique_id),
                partition_key: if message {
                    r.key.as_deref().map(super::ids::ordering_key)
                } else {
                    None
                },
            };
            let reserved = e
                .routing
                .as_ref()
                .and_then(|r| r.headers.as_ref())
                .and_then(|h| {
                    h.keys()
                        .find(|k| {
                            k.as_str() != "df-event-id"
                                && RESERVED.contains(&k.as_str())
                        })
                        .cloned()
                });
            if let Some(name) = reserved {
                failed.push((m.index, self.too_large(
                    "invalid_attribute",
                    &format!("the routing header {name} has a name the sink sets itself"),
                )));
            } else if let Some(why) =
                m.attributes.iter().find_map(|(k, v)| match self.attr_kind {
                    AttrKind::Aws => invalid_attribute(k, v),
                    AttrKind::Pubsub => invalid_pubsub_attribute(k, v),
                })
            {
                failed
                    .push((m.index, self.too_large("invalid_attribute", &why)));
            } else if m.attributes.len() > self.max_attributes {
                failed.push((
                    m.index,
                    self.too_large(
                        "too_many_attributes",
                        &format!(
                            "{} message attributes, the most is {}",
                            m.attributes.len(),
                            self.max_attributes
                        ),
                    ),
                ));
            } else if m.size() > self.max_message_bytes {
                failed.push((
                    m.index,
                    self.too_large(
                        "message_too_large",
                        &format!(
                            "a message of {} bytes, the most is {}",
                            m.size(),
                            self.max_message_bytes
                        ),
                    ),
                ));
            } else {
                msgs.push(m);
            }
        }
        failed.sort_by_key(|(i, _)| *i);
        Ok((msgs, failed))
    }

    /// The target of `e`: the routing override, else the template.
    pub(crate) fn target_of(&self, e: &Event) -> SinkResult<String> {
        if let Some(t) = e.routing.as_ref().and_then(|r| r.effective_topic()) {
            return Ok(match &self.target_prefix {
                Some(p) if !t.starts_with("projects/") => format!("{p}{t}"),
                _ => t.to_string(),
            });
        }
        let t = self
            .target
            .resolve_strict(&crate::payload::RouteView::new(e))
            .map_err(|err| SinkError::Routing {
                details: err.to_string().into(),
            })?;
        if t.is_empty() {
            return Err(SinkError::Routing {
                details: "the target resolved to an empty name".into(),
            });
        }
        Ok(t)
    }

    async fn ready(
        &self,
        index: usize,
        e: &Event,
        dk: &DefaultKey,
    ) -> SinkResult<Ready> {
        let target = self.target_of(e)?;
        let mut key = match e.routing.as_ref().and_then(|r| r.key.clone()) {
            Some(k) if !k.is_empty() => Some(k),
            _ => self
                .key
                .as_ref()
                .map(|t| t.resolve_lenient(&crate::payload::RouteView::new(e)))
                .filter(|k| !k.is_empty()),
        };
        if key.is_none() {
            key = Some(self.default_key_of(e, dk)?);
        }
        // FIFO by the resolved target (a template or a routing override can
        // name a FIFO queue or topic), or by the configured one.
        let fifo = self.shape == Shape::Attributes
            && (self.fifo || target.ends_with(".fifo"));
        let group = fifo.then(|| {
            self.group
                .as_ref()
                .map(|t| t.resolve_lenient(&crate::payload::RouteView::new(e)))
                .filter(|g| !g.is_empty())
                .or_else(|| key.clone())
                .unwrap_or_else(|| e.source.full_table_name())
        });
        let (payload, binary) = self.payload(e, &target).await?;
        Ok(Ready {
            index,
            target,
            key,
            group,
            payload,
            binary,
        })
    }

    /// The default key: the table and the row's primary key values
    /// (`crate::row_key`). A table the lookup does not know yet fails the
    /// batch (it replays); a row without a primary key value fails only
    /// that event.
    fn default_key_of(&self, e: &Event, dk: &DefaultKey) -> SinkResult<String> {
        dk.key(e)
            .map_err(|err| crate::row_key::key_error(&self.sink_id, err))
    }

    /// The payload, and whether it is binary (base64 in the body).
    async fn payload(
        &self,
        e: &Event,
        target: &str,
    ) -> SinkResult<(Vec<u8>, bool)> {
        if raw(e) {
            return crate::payload::raw_payload(
                e,
                self.json_opts,
                &self.sink_id,
            )
            .map(|p| (p, false));
        }
        let Some(encoder) = &self.avro else {
            return crate::payload::native_json(
                self.envelope.as_ref(),
                e,
                self.json_opts,
                &self.sink_id,
            )
            .map(|p| (p, false));
        };
        let topic = registry_topic(target);
        if e.ddl.is_some() {
            let bytes = encoder
                .encode_ddl(topic, e)
                .await
                .map_err(|err| err.into_sink_error_for(&self.sink_id))?;
            return Ok((bytes.to_vec(), true));
        }
        let env = self.envelope.wrap(e, self.json_opts).map_err(|err| {
            deltaforge_core::encoding::EncodingError::from(err)
                .into_sink_error_for(&self.sink_id)
        })?;
        let bytes = encoder
            .encode_event(topic, e, &env)
            .await
            .map_err(|err| err.into_sink_error_for(&self.sink_id))?;
        Ok((bytes.to_vec(), true))
    }

    /// A message the service cannot take: a `sink_conversion_failed`
    /// incident over a serialization error (DLQ-eligible).
    fn too_large(&self, class: &str, details: &str) -> SinkError {
        let draft = IncidentDraft::new(
            ReasonCode::SinkConversionFailed,
            Component::Sink {
                id: self.sink_id.clone(),
            },
            Retryability::OperatorAction,
            SafetyState::HaltedSafe,
            CauseCode::SinkSerialization,
        )
        .discriminate("class", class)
        .with_evidence(|ev| {
            ev.text(K::SinkId, &self.sink_id)
                .text(K::ReasonClass, class);
        });
        SinkError::incident(
            draft,
            SinkError::Serialization {
                details: format!("sink {}: {details}", self.sink_id).into(),
            },
        )
    }
}

/// The attribute names the sink sets itself.
const RESERVED: [&str; 4] =
    ["df-event-id", "content-type", "df-key", "df-encoding"];

/// Why an SQS/SNS message attribute is not valid, if it is not: a name of
/// 1 to 256 characters from `A-Z a-z 0-9 _ - .`, not starting or ending
/// with `.`, without `..`, not starting with `AWS.` or `Amazon.`; a value
/// that is not empty, of the characters the services take.
fn invalid_attribute(name: &str, value: &str) -> Option<String> {
    let lower = name.to_ascii_lowercase();
    let name_ok = (1..=256).contains(&name.len())
        && name.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.')
        })
        && !name.starts_with('.')
        && !name.ends_with('.')
        && !name.contains("..")
        && !lower.starts_with("aws.")
        && !lower.starts_with("amazon.");
    if !name_ok {
        return Some(format!(
            "the message attribute name {name:?} is not valid"
        ));
    }
    let value_ok = !value.is_empty()
        && value.chars().all(|c| {
            matches!(c, '\u{9}' | '\u{A}' | '\u{D}' | '\u{20}'..='\u{D7FF}' | '\u{E000}'..='\u{FFFD}' | '\u{10000}'..='\u{10FFFF}')
        });
    (!value_ok).then(|| {
        format!("the message attribute {name} has an empty or invalid value")
    })
}

/// Why a Pub/Sub attribute is not valid, if it is not: a name of 1 to 256
/// bytes that does not start with `goog`; a value of at most 1,024 bytes.
fn invalid_pubsub_attribute(name: &str, value: &str) -> Option<String> {
    if !(1..=256).contains(&name.len()) || name.starts_with("goog") {
        return Some(format!("the attribute name {name:?} is not valid"));
    }
    (value.len() > 1024).then(|| {
        format!(
            "the attribute {name} has a value of {} bytes, the most is 1024",
            value.len()
        )
    })
}

/// The registry topic of a target: an SQS queue URL's last path segment
/// (the queue name), an ARN's last field (the topic name), else the target.
pub(crate) fn registry_topic(target: &str) -> &str {
    if target.starts_with("arn:") {
        let last = target.rsplit(':').next().unwrap_or(target);
        return last.rsplit('/').next().unwrap_or(last);
    }
    if let Some(rest) = target.strip_prefix("projects/")
        && let Some((_, topic)) = rest.split_once("/topics/")
    {
        return topic;
    }
    if target.contains("://") {
        return target
            .trim_end_matches('/')
            .rsplit('/')
            .next()
            .unwrap_or(target);
    }
    target
}

fn raw(e: &Event) -> bool {
    e.routing.as_ref().is_some_and(|r| r.raw_payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    use deltaforge_core::envelope::EnvelopeType;

    fn prep(fifo: bool, key: Option<&str>) -> Prepare {
        Prepare {
            sink_id: "s".into(),
            target: CompiledTemplate::parse("orders-q").unwrap(),
            key: key.map(|k| CompiledTemplate::parse(k).unwrap()),
            group: None,
            fifo,
            envelope: EnvelopeType::Native.build(),
            json_opts: Default::default(),
            avro: None,
            content_type: "application/json",
            max_message_bytes: 262_144,
            max_attributes: 10,
            shape: Shape::Attributes,
            default_key: None,
            attr_kind: AttrKind::Aws,
            target_prefix: None,
        }
    }

    /// A Pub/Sub-shaped `Prepare` (raw bytes, attributes, ordering key).
    fn message_prep(key: Option<&str>) -> Prepare {
        let mut p = prep(false, key);
        p.shape = Shape::Message;
        p.attr_kind = AttrKind::Pubsub;
        p.max_attributes = 100;
        p.max_message_bytes = 10_000_000;
        p
    }

    #[tokio::test]
    async fn message_shape_has_raw_bytes_and_attributes() {
        let e = row();
        let (msgs, failed) = message_prep(Some("${source.table}"))
            .prepare(std::slice::from_ref(&e))
            .await
            .unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let m = &msgs[0];
        let want = crate::payload::native_json(
            EnvelopeType::Native.build().as_ref(),
            &e,
            Default::default(),
            "s",
        )
        .unwrap();
        assert_eq!(m.body, want);
        let names: Vec<&str> =
            m.attributes.iter().map(|(k, _)| k.as_str()).collect();
        assert_eq!(names, ["df-event-id", "content-type", "df-key"]);
        assert_eq!(m.partition_key.as_deref(), Some("orders"));
        assert_eq!(m.lane_key.as_deref(), Some("orders"));
        assert_eq!(m.group, None);

        let (url, _seen) = crate::test_registry::start().await;
        let mut p = avro_prep(&url, "projects/p/topics/orders");
        p.shape = Shape::Message;
        p.attr_kind = AttrKind::Pubsub;
        p.max_attributes = 100;
        let (msgs, failed) = p.prepare(&[row()]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(msgs[0].body[0], 0, "raw wire format, not base64");
        assert!(msgs[0].attributes.iter().all(|(k, _)| k != "df-encoding"));
    }

    #[tokio::test]
    async fn pubsub_attribute_rules() {
        let with = |h: Vec<(String, String)>| {
            let mut e = row();
            e.routing = Some(deltaforge_core::EventRouting {
                headers: Some(h.into_iter().collect()),
                ..Default::default()
            });
            e
        };
        let events = [
            with(vec![("goog-x".into(), "v".into())]),
            with(vec![("n".repeat(257), "v".into())]),
            with(vec![("big".into(), "v".repeat(1025))]),
            with(
                (0..98)
                    .map(|i| (format!("h{i}"), "v".to_string()))
                    .collect(),
            ),
            with(vec![
                ("empty".into(), String::new()),
                ("trace id".into(), "x".into()),
            ]),
        ];
        let (msgs, failed) = message_prep(None).prepare(&events).await.unwrap();
        let idx: Vec<usize> = failed.iter().map(|(i, _)| *i).collect();
        assert_eq!(idx, [0, 1, 2, 3]);
        assert!(failed.iter().all(|(_, e)| e.is_dlq_eligible()));
        assert_eq!(msgs.iter().map(|m| m.index).collect::<Vec<_>>(), [4]);
    }

    #[tokio::test]
    async fn a_long_pubsub_key_is_hashed_in_the_key_attribute_too() {
        let long = "x".repeat(1100);
        let (msgs, failed) =
            message_prep(Some(&long)).prepare(&[row()]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let pk = msgs[0].partition_key.clone().unwrap();
        assert_eq!(pk.len(), 64);
        assert!(msgs[0].attributes.contains(&("df-key".into(), pk)));
    }

    #[tokio::test]
    async fn a_topic_override_gets_the_project_path() {
        let mut p = message_prep(None);
        p.target_prefix = Some("projects/p/topics/".into());
        let with = |t: &str| {
            let mut e = row();
            e.routing = Some(deltaforge_core::EventRouting {
                topic: Some(t.into()),
                ..Default::default()
            });
            e
        };
        let (msgs, _) = p
            .prepare(&[with("orders"), with("projects/q/topics/x")])
            .await
            .unwrap();
        assert_eq!(msgs[0].target, "projects/p/topics/orders");
        assert_eq!(msgs[1].target, "projects/q/topics/x");
    }

    #[tokio::test]
    async fn a_resolved_fifo_target_gets_a_group() {
        // The template does not end in `.fifo`; the routing override does.
        let mut e = row();
        e.routing = Some(deltaforge_core::EventRouting {
            topic: Some(
                "https://sqs.us-east-1.amazonaws.com/1/orders.fifo".into(),
            ),
            ..Default::default()
        });
        let (msgs, failed) =
            prep(false, None).prepare(&[e, row()]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert!(msgs[0].group.is_some(), "a FIFO target gets a group");
        assert_eq!(msgs[0].lane_key, msgs[0].group);
        assert_eq!(msgs[1].group, None, "a standard target gets none");
    }

    #[test]
    fn registry_topic_of_a_pubsub_topic_path() {
        assert_eq!(registry_topic("projects/p/topics/orders"), "orders");
    }

    /// A Kinesis-shaped `Prepare` (raw bytes, no attributes).
    fn record_prep(key: Option<&str>) -> Prepare {
        let mut p = prep(false, key);
        p.shape = Shape::Record;
        p.max_message_bytes = 1_048_576;
        p
    }

    /// A table lookup that gives `pk` as every table's primary key.
    fn lookup(pk: &[&str]) -> crate::elasticsearch::EsSchemaResolver {
        let pk: Vec<String> = pk.iter().map(|s| s.to_string()).collect();
        std::sync::Arc::new(move |_t: &str| {
            Ok(Some(crate::clickhouse::TableColumns {
                columns: vec![],
                primary_key: pk.clone(),
            }))
        })
    }

    fn body_text(m: &CloudMessage) -> &str {
        std::str::from_utf8(&m.body).unwrap()
    }

    #[tokio::test]
    async fn record_shape_has_raw_bytes_and_no_attributes() {
        let e = row();
        let (msgs, failed) = record_prep(Some("${source.table}"))
            .prepare(std::slice::from_ref(&e))
            .await
            .unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let m = &msgs[0];
        assert!(m.attributes.is_empty());
        let want = crate::payload::native_json(
            EnvelopeType::Native.build().as_ref(),
            &e,
            Default::default(),
            "s",
        )
        .unwrap();
        assert_eq!(m.body, want);
        assert_eq!(m.partition_key.as_deref(), Some("orders"));
        assert_eq!(m.lane_key.as_deref(), Some("orders"));
    }

    #[tokio::test]
    async fn record_shape_keeps_avro_bytes_raw() {
        let (url, _seen) = crate::test_registry::start().await;
        let mut p = avro_prep(&url, "orders-stream");
        p.shape = Shape::Record;
        let (msgs, failed) = p.prepare(&[row()]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(msgs[0].body[0], 0, "raw wire format, not base64");
        assert!(msgs[0].attributes.is_empty());
    }

    #[tokio::test]
    async fn no_key_uses_the_table_and_primary_key() {
        let mut p = record_prep(None);
        p.default_key = Some(lookup(&["id", "name"]));
        let ins = row();
        let mut del = row();
        del.op = deltaforge_core::Op::Delete;
        del.before = del.after.take();
        let (msgs, failed) = p.prepare(&[ins, del]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        for m in &msgs {
            assert_eq!(m.partition_key.as_deref(), Some("shop.orders|7|Ada"));
            assert_eq!(m.lane_key.as_deref(), Some("shop.orders|7|Ada"));
        }
    }

    #[tokio::test]
    async fn a_table_without_a_primary_key_uses_the_table() {
        let mut p = record_prep(None);
        p.default_key = Some(lookup(&[]));
        let (msgs, _) = p.prepare(&[row()]).await.unwrap();
        assert_eq!(msgs[0].partition_key.as_deref(), Some("shop.orders"));
    }

    #[tokio::test]
    async fn no_lookup_uses_the_table() {
        let (msgs, _) = record_prep(None).prepare(&[row()]).await.unwrap();
        assert_eq!(msgs[0].partition_key.as_deref(), Some("shop.orders"));
        assert_eq!(msgs[0].lane_key.as_deref(), Some("shop.orders"));
    }

    #[tokio::test]
    async fn a_table_with_no_schema_yet_is_retryable() {
        let mut p = record_prep(None);
        p.default_key = Some(std::sync::Arc::new(|_t: &str| Ok(None)));
        let e = p.prepare(&[row()]).await.unwrap_err();
        assert!(!e.is_dlq_eligible(), "{e}");
        let mut p = record_prep(None);
        p.default_key =
            Some(std::sync::Arc::new(|_t: &str| Err(anyhow::anyhow!("down"))));
        assert!(!p.prepare(&[row()]).await.unwrap_err().is_dlq_eligible());
    }

    #[tokio::test]
    async fn a_missing_primary_key_value_is_a_per_event_failure() {
        let mut p = record_prep(None);
        p.default_key = Some(lookup(&["id", "region"]));
        let (msgs, failed) = p.prepare(&[row()]).await.unwrap();
        assert!(msgs.is_empty());
        assert_eq!(failed.len(), 1);
        assert!(failed[0].1.is_dlq_eligible());
        let dbg = format!("{:?}", failed[0].1);
        assert!(
            dbg.contains("region") && dbg.contains("key_missing"),
            "{dbg}"
        );
    }

    #[tokio::test]
    async fn ddl_and_truncate_events_use_the_table() {
        use deltaforge_core::canonical::TypeMapping;
        // MySQL DDL: table `_ddl`, no row; the lookup knows no such table.
        let mut mysql_ddl = row();
        mysql_ddl.source.table = "_ddl".into();
        let mysql_ddl = Event::new_ddl(
            deltaforge_core::EventId::mysql_row_server(
                1,
                "binlog.000001",
                9,
                0,
            ),
            mysql_ddl.source,
            serde_json::json!({"sql": "ALTER TABLE shop.orders ADD COLUMN x INT"}),
            TypeMapping::V2,
            1,
            0,
        );
        let mut p = record_prep(None);
        p.default_key = Some(std::sync::Arc::new(|_t: &str| Ok(None)));
        let (msgs, failed) = p.prepare(&[mysql_ddl]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(msgs[0].partition_key.as_deref(), Some("shop._ddl"));
        // PostgreSQL TRUNCATE (a DDL event on the table) and a MongoDB drop
        // (Op::Truncate, no row) on a table with a primary key.
        let pg_truncate = Event::new_ddl(
            deltaforge_core::EventId::mysql_row_server(
                1,
                "binlog.000001",
                10,
                0,
            ),
            row().source,
            serde_json::json!({"sql": "TRUNCATE shop.orders"}),
            TypeMapping::V2,
            1,
            0,
        );
        let mut mongo_drop = row();
        mongo_drop.op = deltaforge_core::Op::Truncate;
        mongo_drop.after = None;
        let mut p = record_prep(None);
        p.default_key = Some(lookup(&["id"]));
        let (msgs, failed) =
            p.prepare(&[pg_truncate, mongo_drop]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        for m in &msgs {
            assert_eq!(m.partition_key.as_deref(), Some("shop.orders"));
        }
    }

    #[tokio::test]
    async fn a_minimal_image_update_takes_the_key_from_the_before_image() {
        use deltaforge_core::canonical::{
            CanonicalRow, CanonicalValue, DbValue,
        };
        let mut e = row();
        e.op = deltaforge_core::Op::Update;
        e.before = e.after.clone();
        e.after = Some(
            CanonicalRow::new(vec![
                ("id".to_string(), CanonicalValue::Unchanged),
                (
                    "name".to_string(),
                    CanonicalValue::Db(DbValue::Text("x".into())),
                ),
            ])
            .unwrap(),
        );
        let mut p = record_prep(None);
        p.default_key = Some(lookup(&["id"]));
        let (msgs, failed) = p.prepare(&[e]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(msgs[0].partition_key.as_deref(), Some("shop.orders|7"));
    }

    #[tokio::test]
    async fn a_processor_event_without_a_key_uses_the_table() {
        let mut p = prep(true, None);
        p.default_key = Some(lookup(&["id"]));
        let mut e = row();
        e.synthetic = Some("tx".into());
        e.after = Some(deltaforge_core::canonical::fixture::row(
            serde_json::json!({"transaction": {"id": "1"}}),
        ));
        let (msgs, failed) = p.prepare(&[e]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert_eq!(msgs[0].group.as_deref(), Some("shop.orders"));
    }

    #[tokio::test]
    async fn record_shape_drops_routing_headers() {
        let mut e = row();
        e.routing = Some(deltaforge_core::EventRouting {
            headers: Some(
                [
                    ("df-key".to_string(), "x".to_string()),
                    ("bad name".to_string(), String::new()),
                ]
                .into(),
            ),
            ..Default::default()
        });
        let (msgs, failed) = record_prep(None).prepare(&[e]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        assert!(msgs[0].attributes.is_empty());
    }

    #[tokio::test]
    async fn a_record_target_ending_in_fifo_is_not_fifo() {
        let mut p = record_prep(None);
        p.target = CompiledTemplate::parse("orders.fifo").unwrap();
        p.fifo = true;
        let (msgs, _) = p.prepare(&[row()]).await.unwrap();
        assert_eq!(msgs[0].group, None);
    }

    #[test]
    fn registry_topic_of_a_stream_arn() {
        assert_eq!(
            registry_topic(
                "arn:aws:kinesis:us-east-1:000000000000:stream/orders"
            ),
            "orders"
        );
        assert_eq!(registry_topic("arn:aws:sns:us-east-1:1:events"), "events");
    }

    fn row() -> Event {
        crate::test_registry::row_event()
    }

    fn avro_prep(url: &str, target: &str) -> Prepare {
        let mut p = prep(false, None);
        p.target = CompiledTemplate::parse(target).unwrap();
        p.content_type = "avro/binary";
        p.avro = Some(
            AvroEncoder::with_source_schemas(
                url,
                deltaforge_core::encoding::avro::SubjectStrategy::TopicName,
                None,
                None,
                None,
                None,
            )
            .unwrap(),
        );
        p
    }

    #[tokio::test]
    async fn a_registry_failure_fails_the_batch_not_the_event() {
        let p = avro_prep("http://127.0.0.1:1", "q");
        assert!(p.prepare(&[row()]).await.is_err());
    }

    #[tokio::test]
    async fn the_registry_subject_is_the_queue_or_topic_name() {
        let (url, seen) = crate::test_registry::start().await;
        for target in [
            "https://sqs.us-east-1.amazonaws.com/1/orders.fifo",
            "arn:aws:sns:us-east-1:1:events",
        ] {
            let (msgs, failed) =
                avro_prep(&url, target).prepare(&[row()]).await.unwrap();
            assert!(failed.is_empty(), "{failed:?}");
            assert_eq!(msgs[0].target, target);
        }
        let subjects: Vec<String> = seen
            .lock()
            .unwrap()
            .iter()
            .map(|(s, _, _)| s.clone())
            .collect();
        // The registry subject is the queue name (the encoder adds its own
        // suffix), never the URL.
        assert!(
            subjects.iter().any(|s| s.starts_with("orders.fifo-value")),
            "{subjects:?}"
        );
        assert!(subjects.iter().all(|s| !s.contains("://")), "{subjects:?}");
        assert_eq!(registry_topic("arn:aws:sns:us-east-1:1:events"), "events");
        assert_eq!(
            registry_topic("https://sqs.us-east-1.amazonaws.com/1/orders.fifo"),
            "orders.fifo"
        );
        assert_eq!(registry_topic("orders-q"), "orders-q");
    }

    #[tokio::test]
    async fn invalid_or_reserved_attributes_fail_only_that_event() {
        let with = |h: &[(&str, &str)]| {
            let mut e = row();
            e.routing = Some(deltaforge_core::EventRouting {
                headers: Some(
                    h.iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                ),
                ..Default::default()
            });
            e
        };
        let events = [
            row(),
            with(&[("trace id", "x")]),
            with(&[("empty", "")]),
            with(&[("content-type", "forged")]),
            with(&[("AWS.trace", "x")]),
            with(&[("ok.name-1_x", "fine")]),
            with(&[("df-key", "forged")]),
        ];
        let (msgs, failed) = prep(false, None).prepare(&events).await.unwrap();
        let idx: Vec<usize> = failed.iter().map(|(i, _)| *i).collect();
        assert_eq!(idx, [1, 2, 3, 4, 6]);
        assert!(failed.iter().all(|(_, e)| e.is_dlq_eligible()));
        assert_eq!(msgs.iter().map(|m| m.index).collect::<Vec<_>>(), [0, 5]);
    }

    /// An outbox event (its `df-event-id` header, a raw JSON payload) is
    /// delivered: the header is the message's one `df-event-id`, the
    /// deduplication id stays the event's own, and the content type is
    /// JSON also on an Avro sink.
    #[tokio::test]
    async fn an_outbox_event_id_and_raw_payload_are_delivered() {
        let mut e = row();
        e.routing = Some(deltaforge_core::EventRouting {
            headers: Some(
                [
                    ("df-event-id".to_string(), "evt-1".to_string()),
                    ("df-source-kind".to_string(), "outbox".to_string()),
                ]
                .into(),
            ),
            raw_payload: true,
            ..Default::default()
        });
        let plain = prep(false, None);
        let (json_msgs, failed) =
            plain.prepare(std::slice::from_ref(&e)).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let mut avro = prep(false, None);
        avro.content_type = "avro/binary";
        let (avro_msgs, failed) =
            avro.prepare(std::slice::from_ref(&e)).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let mut plain_row = prep(false, None);
        plain_row.content_type = "avro/binary";
        let (row_msgs, _) = plain_row
            .prepare(std::slice::from_ref(&row()))
            .await
            .unwrap();
        for m in json_msgs.iter().chain(&avro_msgs) {
            let ids: Vec<_> = m
                .attributes
                .iter()
                .filter(|(k, _)| k == "df-event-id")
                .collect();
            assert_eq!(
                ids,
                [&("df-event-id".to_string(), "evt-1".to_string())]
            );
            let ct = m.attributes.iter().find(|(k, _)| k == "content-type");
            assert_eq!(ct.map(|(_, v)| v.as_str()), Some("application/json"));
            assert_eq!(m.dedup_id, dedup_id(&e.idempotency_key()));
        }
        let ct = row_msgs[0]
            .attributes
            .iter()
            .find(|(k, _)| k == "content-type");
        assert_eq!(ct.map(|(_, v)| v.as_str()), Some("avro/binary"));
    }

    #[tokio::test]
    async fn json_messages_carry_the_event_id_and_key() {
        let e = row();
        let (msgs, failed) = prep(false, Some("${source.table}"))
            .prepare(std::slice::from_ref(&e))
            .await
            .unwrap();
        assert!(failed.is_empty());
        let m = &msgs[0];
        assert_eq!(m.target, "orders-q");
        assert_eq!(m.lane_key.as_deref(), Some("orders"));
        let attr = |k: &str| {
            m.attributes
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(attr("df-event-id"), Some(e.idempotency_key()));
        assert_eq!(attr("df-key").as_deref(), Some("orders"));
        assert_eq!(attr("content-type").as_deref(), Some("application/json"));
        let body: serde_json::Value =
            serde_json::from_str(body_text(m)).unwrap();
        assert!(body.is_object());
    }

    #[tokio::test]
    async fn a_routing_override_wins() {
        let mut e = row();
        e.routing = Some(deltaforge_core::EventRouting {
            topic: Some("q2".into()),
            key: Some("k".into()),
            headers: Some([("a".to_string(), "b".to_string())].into()),
            ..Default::default()
        });
        let (msgs, _) = prep(false, Some("${source.table}"))
            .prepare(&[e])
            .await
            .unwrap();
        assert_eq!(msgs[0].target, "q2");
        assert_eq!(msgs[0].lane_key.as_deref(), Some("k"));
        assert!(msgs[0].attributes.contains(&("a".into(), "b".into())));
    }

    #[tokio::test]
    async fn avro_bodies_are_base64() {
        use base64::Engine as _;
        let (url, _seen) = crate::test_registry::start().await;
        let mut p = prep(false, None);
        p.content_type = "avro/binary";
        p.avro = Some(
            AvroEncoder::with_source_schemas(
                &url,
                deltaforge_core::encoding::avro::SubjectStrategy::TopicName,
                None,
                None,
                None,
                None,
            )
            .unwrap(),
        );
        let (msgs, failed) = p.prepare(&[row()]).await.unwrap();
        assert!(failed.is_empty(), "{failed:?}");
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(body_text(&msgs[0]))
            .unwrap();
        assert_eq!(bytes[0], 0, "the registry wire format's magic byte");
        assert!(
            msgs[0]
                .attributes
                .contains(&("df-encoding".into(), "base64".into()))
        );
    }

    #[tokio::test]
    async fn a_fifo_message_without_a_key_uses_the_row_key() {
        let mut p = prep(true, None);
        p.default_key = Some(lookup(&["id"]));
        let (msgs, _) = p.prepare(&[row()]).await.unwrap();
        assert_eq!(msgs[0].group.as_deref(), Some("shop.orders|7"));
        assert_eq!(msgs[0].lane_key.as_deref(), Some("shop.orders|7"));
        assert!(
            msgs[0]
                .attributes
                .contains(&("df-key".into(), "shop.orders|7".into()))
        );
        assert_eq!(msgs[0].dedup_id.len(), 64);
        let (msgs, _) = prep(true, None).prepare(&[row()]).await.unwrap();
        assert_eq!(msgs[0].group.as_deref(), Some("shop.orders"));
    }

    #[tokio::test]
    async fn too_many_attributes_or_bytes_fail_only_that_event() {
        let ok = row();
        let mut many = row();
        many.routing = Some(deltaforge_core::EventRouting {
            headers: Some(
                (0..9).map(|i| (format!("h{i}"), "v".to_string())).collect(),
            ),
            ..Default::default()
        });
        let mut big = row();
        big.routing = Some(deltaforge_core::EventRouting {
            headers: Some([("pad".to_string(), "x".repeat(300))].into()),
            ..Default::default()
        });
        let mut p = prep(false, None);
        p.max_message_bytes = 600;
        let (msgs, failed) = p.prepare(&[ok, many, big]).await.unwrap();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].index, 0);
        let idx: Vec<usize> = failed.iter().map(|(i, _)| *i).collect();
        assert_eq!(idx, [1, 2]);
        assert!(failed.iter().all(|(_, e)| e.is_dlq_eligible()));
    }
}
