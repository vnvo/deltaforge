use deltaforge_config::{
    CollisionPolicy, CommitPolicy, ConfigError, EmptyListPolicy,
    EmptyObjectPolicy, EncodingCfg, EnvelopeCfg, JsLimits, ListPolicy,
    ProcessorCfg, SinkCfg, SourceCfg, WasmLimits, load_from_path,
    validate_wasm_sha256,
};
use pretty_assertions::assert_eq;
use serial_test::serial;
use std::io::Write;

fn write_temp(contents: &str) -> tempfile::TempPath {
    let mut f = tempfile::NamedTempFile::new().expect("temp file");
    f.write_all(contents.as_bytes()).expect("write");
    f.into_temp_path()
}

// ============================================================================
// Core Pipeline Parsing
// ============================================================================

#[test]
#[serial]
#[allow(unsafe_code)]
fn parses_postgres_pipeline_with_env_expansion() {
    unsafe {
        std::env::set_var(
            "PG_ORDERS_DSN",
            "postgres://pgu:pgpass@localhost:5432/orders",
        );
    }

    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata:
  name: unit
  tenant: test
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: ${PG_ORDERS_DSN}
      publication: df_pub
      slot: df_slot
      tables: [public.t1]
      start_position: latest
  processors:
    - type: javascript
      id: js
      inline: |
        return [event];
  sinks:
    - type: kafka
      config:
        id: k
        brokers: localhost:9092
        topic: unit.events
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse yaml");

    assert_eq!(spec.metadata.name, "unit");
    assert_eq!(spec.metadata.tenant, "test");

    match &spec.spec.source {
        SourceCfg::Postgres(pc) => {
            assert_eq!(
                pc.dsn.as_deref(),
                Some("postgres://pgu:pgpass@localhost:5432/orders")
            );
            assert!(matches!(
                pc.start_position,
                deltaforge_config::PostgresStartPosition::Latest
            ));
        }
        _ => panic!("expected postgres source"),
    }

    assert_eq!(spec.spec.processors.len(), 1);
    match &spec.spec.processors[0] {
        ProcessorCfg::Javascript { id, inline, .. } => {
            assert_eq!(id, "js");
            assert!(inline.contains("return [event];"));
        }
        _ => {
            panic!("expected js processor, got something else")
        }
    }

    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => {
            assert_eq!(kc.topic, "unit.events");
            // Verify defaults
            assert_eq!(kc.envelope, EnvelopeCfg::Native);
            assert_eq!(kc.encoding, EncodingCfg::Json);
        }
        _ => panic!("expected kafka sink"),
    }
}

#[test]
#[serial]
#[allow(unsafe_code)]
fn parses_mysql_with_multiple_sinks() {
    unsafe {
        std::env::set_var(
            "MYSQL_ORDERS_DSN",
            "mysql://root:pws@localhost:3306/orders",
        );
    }

    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: unit2, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: ${MYSQL_ORDERS_DSN}
      tables: [orders, order_items]
  processors: []
  sinks:
    - type: kafka
      config:
        id: k
        brokers: localhost:9092
        topic: t.orders
    - type: redis
      config:
        id: r
        uri: redis://127.0.0.1:6379
        stream: s
    - type: nats
      config:
        id: n
        url: nats://localhost:4222
        subject: events
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.source {
        SourceCfg::Mysql(mc) => {
            assert_eq!(mc.tables, vec!["orders", "order_items"]);
        }
        _ => panic!("expected mysql source"),
    }

    assert_eq!(spec.spec.sinks.len(), 3);
    assert!(matches!(&spec.spec.sinks[0], SinkCfg::Kafka(_)));
    assert!(matches!(&spec.spec.sinks[1], SinkCfg::Redis(_)));
    assert!(matches!(&spec.spec.sinks[2], SinkCfg::Nats(_)));
}

#[test]
#[serial]
fn invalid_yaml_returns_parse_error() {
    let yaml = "this is: [ definitely: not: valid: yaml";
    let path = write_temp(yaml);
    let err = load_from_path(path.to_str().unwrap()).expect_err("should fail");
    assert!(matches!(err, ConfigError::Parse { .. }));
}

// ============================================================================
// Batch and Commit Policy
// ============================================================================

#[test]
#[serial]
fn batch_and_commit_policy_parsing() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: batch_test, tenant: t }
spec:
  batch:
    max_events: 1000
    max_bytes: 65536
    max_ms: 250
    respect_source_tx: true
    max_inflight: 4
  commit_policy:
    mode: quorum
    quorum: 2
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://u:p@localhost/db
      publication: pub
      slot: slot
      tables: [t1]
  processors: []
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    let batch = spec.spec.batch.as_ref().expect("batch present");
    assert_eq!(batch.max_events, Some(1000));
    assert_eq!(batch.max_bytes, Some(65536));
    assert_eq!(batch.max_ms, Some(250));
    assert_eq!(batch.respect_source_tx, Some(true));
    assert_eq!(batch.max_inflight, Some(4));

    match spec.spec.commit_policy {
        Some(CommitPolicy::Quorum { quorum }) => assert_eq!(quorum, 2),
        other => panic!("expected Quorum, got {other:?}"),
    }
}

#[test]
#[serial]
fn commit_policy_all_variants() {
    for (mode, expected) in [
        ("all", CommitPolicy::All),
        ("required", CommitPolicy::Required),
    ] {
        let yaml = format!(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{ name: cp_{mode}, tenant: t }}
spec:
  commit_policy:
    mode: {mode}
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://u:p@localhost/db
      publication: pub
      slot: slot
      tables: [t1]
  processors: []
  sinks: []
"#
        );
        let spec = load_from_path(write_temp(&yaml).to_str().unwrap()).unwrap();
        assert_eq!(spec.spec.commit_policy, Some(expected));
    }
}

// ============================================================================
// Schema Sensing
// ============================================================================

#[test]
#[serial]
fn schema_sensing_config_parsing() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: sensing, tenant: t }
spec:
  schema_sensing:
    enabled: true
    deep_inspect:
      enabled: true
      max_depth: 5
      max_sample_size: 500
    sampling:
      warmup_events: 100
      sample_rate: 10
      structure_cache: true
      structure_cache_size: 50
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders]
  processors: []
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    let sensing = &spec.spec.schema_sensing;
    assert!(sensing.enabled);
    assert!(sensing.deep_inspect.enabled);
    assert_eq!(sensing.deep_inspect.max_depth, 5);
    assert_eq!(sensing.sampling.warmup_events, 100);
    assert_eq!(sensing.sampling.sample_rate, 10);
    assert!(sensing.sampling.structure_cache);
}

// ============================================================================
// Envelope and Encoding Configuration
// ============================================================================

#[test]
#[serial]
fn all_envelope_types_across_sinks() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: envelopes, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://u:p@localhost/db
      publication: pub
      slot: slot
      tables: [events]
  processors: []
  sinks:
    # Native envelope (default)
    - type: kafka
      config:
        id: kafka-native
        brokers: localhost:9092
        topic: events.native
    # Debezium envelope
    - type: redis
      config:
        id: redis-debezium
        uri: redis://localhost:6379
        stream: events
        envelope:
          type: debezium
    # CloudEvents envelope
    - type: nats
      config:
        id: nats-cloudevents
        url: nats://localhost:4222
        subject: events
        envelope:
          type: cloudevents
          type_prefix: "com.example.cdc"
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    // Kafka: native (default)
    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => {
            assert_eq!(kc.envelope, EnvelopeCfg::Native);
            assert_eq!(kc.encoding, EncodingCfg::Json);
        }
        _ => panic!("expected kafka"),
    }

    // Redis: debezium
    match &spec.spec.sinks[1] {
        SinkCfg::Redis(rc) => {
            assert_eq!(rc.envelope, EnvelopeCfg::Debezium);
        }
        _ => panic!("expected redis"),
    }

    // NATS: cloudevents
    match &spec.spec.sinks[2] {
        SinkCfg::Nats(nc) => {
            assert_eq!(
                nc.envelope,
                EnvelopeCfg::CloudEvents {
                    type_prefix: "com.example.cdc".to_string()
                }
            );
        }
        _ => panic!("expected nats"),
    }
}

#[test]
#[serial]
fn envelope_and_encoding_conversion_to_core() {
    // Envelope conversions
    let native = EnvelopeCfg::Native.to_envelope_type();
    let debezium = EnvelopeCfg::Debezium.to_envelope_type();
    let cloudevents = EnvelopeCfg::CloudEvents {
        type_prefix: "com.test".to_string(),
    }
    .to_envelope_type();

    assert!(matches!(
        native,
        deltaforge_core::envelope::EnvelopeType::Native
    ));
    assert!(matches!(
        debezium,
        deltaforge_core::envelope::EnvelopeType::Debezium
    ));
    match cloudevents {
        deltaforge_core::envelope::EnvelopeType::CloudEvents {
            type_prefix,
        } => {
            assert_eq!(type_prefix, "com.test");
        }
        _ => panic!("expected CloudEvents"),
    }

    // Encoding conversion
    let json = EncodingCfg::Json.to_encoding_type();
    assert!(matches!(
        json,
        deltaforge_core::encoding::EncodingType::Json
    ));
}

// ============================================================================
// Full Sink Configuration (timeouts, auth, client_conf)
// ============================================================================

#[test]
#[serial]
fn kafka_sink_full_configuration() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: kafka_full, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders]
  processors: []
  sinks:
    - type: kafka
      config:
        id: kafka-prod
        brokers: broker1:9092,broker2:9092
        topic: orders.events
        envelope:
          type: cloudevents
          type_prefix: "com.example.shop"
        encoding: json
        required: true
        exactly_once: false
        send_timeout_secs: 60
        client_conf:
          security.protocol: SASL_SSL
          sasl.mechanism: PLAIN
          linger.ms: "10"
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => {
            assert_eq!(kc.brokers, "broker1:9092,broker2:9092");
            assert_eq!(
                kc.envelope,
                EnvelopeCfg::CloudEvents {
                    type_prefix: "com.example.shop".to_string()
                }
            );
            assert_eq!(kc.required, Some(true));
            assert_eq!(kc.exactly_once, Some(false));
            assert_eq!(kc.send_timeout_secs, Some(60));
            assert_eq!(
                kc.client_conf.get("security.protocol").map(String::as_str),
                Some("SASL_SSL")
            );
        }
        _ => panic!("expected kafka"),
    }
}

#[test]
#[serial]
fn nats_sink_with_jetstream_and_auth() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: nats_full, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders]
  processors: []
  sinks:
    - type: nats
      config:
        id: nats-prod
        url: nats://nats1:4222,nats://nats2:4222
        subject: orders.>
        stream: ORDERS
        envelope:
          type: cloudevents
          type_prefix: "io.nats.orders"
        required: true
        send_timeout_secs: 5
        credentials_file: /etc/nats/user.creds
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.sinks[0] {
        SinkCfg::Nats(nc) => {
            assert_eq!(nc.url, "nats://nats1:4222,nats://nats2:4222");
            assert_eq!(nc.stream, Some("ORDERS".to_string()));
            assert_eq!(
                nc.envelope,
                EnvelopeCfg::CloudEvents {
                    type_prefix: "io.nats.orders".to_string()
                }
            );
            assert_eq!(
                nc.credentials_file.as_deref(),
                Some("/etc/nats/user.creds")
            );
        }
        _ => panic!("expected nats"),
    }
}

// ============================================================================
// Dynamic Routing Configuration (key + template topics)
// ============================================================================

/// Verifies `key` field and template strings parse for all sink types.
/// Template vars like `${source.table}` pass through env expansion
/// (they're compiled later by the sink at runtime).
#[test]
#[serial]
fn sink_key_and_template_topic_parsing() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: routing_cfg, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders, users]
  processors: []
  sinks:
    - type: kafka
      config:
        id: kafka-routed
        brokers: localhost:9092
        topic: "cdc.${source.table}"
        key: "${after.customer_id}"
        envelope:
          type: debezium
    - type: redis
      config:
        id: redis-routed
        uri: redis://localhost:6379
        stream: "events.${source.db}.${source.table}"
        key: "${after.id}"
    - type: nats
      config:
        id: nats-routed
        url: nats://localhost:4222
        subject: "cdc.${source.db}.${source.table}"
        key: "${after.order_id}"
        stream: CDC
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    // Kafka: template topic + key preserved
    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => {
            assert_eq!(kc.topic, "cdc.${source.table}");
            assert_eq!(kc.key.as_deref(), Some("${after.customer_id}"));
        }
        _ => panic!("expected kafka"),
    }

    // Redis: template stream + key preserved
    match &spec.spec.sinks[1] {
        SinkCfg::Redis(rc) => {
            assert_eq!(rc.stream, "events.${source.db}.${source.table}");
            assert_eq!(rc.key.as_deref(), Some("${after.id}"));
        }
        _ => panic!("expected redis"),
    }

    // NATS: template subject + key preserved
    match &spec.spec.sinks[2] {
        SinkCfg::Nats(nc) => {
            assert_eq!(nc.subject, "cdc.${source.db}.${source.table}");
            assert_eq!(nc.key.as_deref(), Some("${after.order_id}"));
        }
        _ => panic!("expected nats"),
    }
}

/// key defaults to None when omitted (existing configs unaffected).
#[test]
#[serial]
fn sink_key_defaults_to_none() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: no_key, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders]
  processors: []
  sinks:
    - type: kafka
      config:
        id: k
        brokers: localhost:9092
        topic: orders
    - type: redis
      config:
        id: r
        uri: redis://localhost:6379
        stream: orders
    - type: nats
      config:
        id: n
        url: nats://localhost:4222
        subject: orders
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => assert!(kc.key.is_none()),
        _ => panic!("expected kafka"),
    }
    match &spec.spec.sinks[1] {
        SinkCfg::Redis(rc) => assert!(rc.key.is_none()),
        _ => panic!("expected redis"),
    }
    match &spec.spec.sinks[2] {
        SinkCfg::Nats(nc) => assert!(nc.key.is_none()),
        _ => panic!("expected nats"),
    }
}

// ============================================================================
// Flatten Processor Config Parsing
// ============================================================================

#[test]
#[serial]
fn flatten_processor_defaults() {
    // All policy fields omitted - verify serde defaults kick in correctly.
    // This is the most important test: #[serde(flatten)] + #[serde(default)]
    // on the config struct is the most likely place for a silent deserialization bug.
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: flatten_defaults, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost/db
      tables: [orders]
  processors:
    - type: flatten
      id: flat
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.processors[0] {
        ProcessorCfg::Flatten { config } => {
            assert_eq!(config.id, "flat");
            assert_eq!(config.separator, "__");
            assert!(config.max_depth.is_none());
            assert_eq!(config.on_collision, CollisionPolicy::Last);
            assert_eq!(config.empty_object, EmptyObjectPolicy::Preserve);
            assert_eq!(config.lists, ListPolicy::Preserve);
            assert_eq!(config.empty_list, EmptyListPolicy::Preserve);
        }
        other => panic!("expected flatten processor, got {other:?}"),
    }
}

#[test]
#[serial]
fn flatten_processor_all_policies_explicit() {
    // Every policy field explicitly set - verifies rename_all = "lowercase"
    // is applied correctly on all enum variants.
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: flatten_explicit, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost/db
      tables: [orders]
  processors:
    - type: flatten
      id: flat
      separator: "."
      max_depth: 3
      on_collision: error
      empty_object: "null"
      lists: index
      empty_list: drop
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.processors[0] {
        ProcessorCfg::Flatten { config } => {
            assert_eq!(config.separator, ".");
            assert_eq!(config.max_depth, Some(3));
            assert_eq!(config.on_collision, CollisionPolicy::Error);
            assert_eq!(config.empty_object, EmptyObjectPolicy::Null);
            assert_eq!(config.lists, ListPolicy::Index);
            assert_eq!(config.empty_list, EmptyListPolicy::Drop);
        }
        other => panic!("expected flatten processor, got {other:?}"),
    }
}

#[test]
#[serial]
fn flatten_default_id_when_omitted() {
    // id field omitted - should default to "flatten"
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: flatten_id, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost/db
      tables: [orders]
  processors:
    - type: flatten
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.processors[0] {
        ProcessorCfg::Flatten { config } => {
            assert_eq!(config.id, "flatten");
        }
        other => panic!("expected flatten processor, got {other:?}"),
    }
}

#[test]
#[serial]
fn flatten_chained_after_outbox() {
    // Common real-world pattern: outbox extracts payload, flatten normalizes it.
    // Verifies both processors parse correctly in sequence.
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: outbox_then_flatten, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost/db
      tables: [outbox]
  processors:
    - type: outbox
      topic: "${aggregate_type}.${event_type}"
    - type: flatten
      id: flat
      empty_list: drop
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    assert_eq!(spec.spec.processors.len(), 2);
    assert!(matches!(
        &spec.spec.processors[0],
        ProcessorCfg::Outbox { .. }
    ));
    assert!(matches!(
        &spec.spec.processors[1],
        ProcessorCfg::Flatten { .. }
    ));
}

#[test]
#[serial]
fn filter_processor_parses() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: filter_proc_test, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost/db
      tables: [orders]
  processors:
    - type: filter
      id: only-active
      ops: [create, update]
      tables:
        include: ["shop.orders"]
      fields:
        - path: status
          op: eq
          value: "active"
    - type: filter   # bare filter: ops/tables/fields all omitted (defaults)
  sinks: []
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    assert_eq!(spec.spec.processors.len(), 2);
    match &spec.spec.processors[0] {
        ProcessorCfg::Filter { config } => {
            assert_eq!(config.id, "only-active");
            assert_eq!(config.ops.len(), 2);
            assert_eq!(config.fields.len(), 1);
        }
        other => panic!("expected Filter, got {other:?}"),
    }
    // Bare `type: filter` must parse via serde defaults (empty ops/tables/fields).
    match &spec.spec.processors[1] {
        ProcessorCfg::Filter { config } => {
            assert!(config.ops.is_empty() && config.fields.is_empty());
        }
        other => panic!("expected Filter, got {other:?}"),
    }
}

#[test]
#[serial]
fn sink_filter_exclude_synthetic_parses() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: filter_test, tenant: t }
spec:
  source:
    type: mysql
    config:
      id: m
      dsn: mysql://root:pw@localhost:3306/db
      tables: [orders]
  processors: []
  sinks:
    - type: kafka
      config:
        id: business
        brokers: localhost:9092
        topic: cdc.orders
        filter:
          exclude_synthetic: true
    - type: kafka
      config:
        id: metrics
        brokers: localhost:9092
        topic: _deltaforge.metrics
        filter:
          synthetic_only: true
          producers: ["analytics"]
    - type: redis
      config:
        id: all-events
        uri: redis://localhost:6379
        stream: events
        # no filter - gets everything
"#;

    let path = write_temp(yaml);
    let spec = load_from_path(path.to_str().unwrap()).expect("parse ok");

    match &spec.spec.sinks[0] {
        SinkCfg::Kafka(kc) => {
            let f = kc.filter.as_ref().expect("filter present");
            assert!(f.exclude_synthetic);
            assert!(!f.synthetic_only);
            assert!(f.producers.is_empty());
        }
        _ => panic!("expected kafka"),
    }

    match &spec.spec.sinks[1] {
        SinkCfg::Kafka(kc) => {
            let f = kc.filter.as_ref().expect("filter present");
            assert!(f.synthetic_only);
            assert_eq!(f.producers, vec!["analytics"]);
        }
        _ => panic!("expected kafka"),
    }

    match &spec.spec.sinks[2] {
        SinkCfg::Redis(rc) => {
            assert!(rc.filter.is_none(), "no filter on all-events sink");
        }
        _ => panic!("expected redis"),
    }
}

// ============================================================================
// Credential redaction (status serialization + Debug)
// ============================================================================

fn postgres_cfg_with_inline_dsn(
    dsn: &str,
) -> deltaforge_config::PostgresSrcCfg {
    deltaforge_config::PostgresSrcCfg {
        id: "pg".to_string(),
        dsn: Some(dsn.to_string()),
        dsn_secret: None,
        credentials: None,
        publication: "pub".to_string(),
        slot: "slot".to_string(),
        tables: vec![],
        table_options: Default::default(),
        start_position: Default::default(),
        outbox: None,
        snapshot: Default::default(),
        on_schema_drift: Default::default(),
        rotation: None,
        type_mapping: Default::default(),
        max_message_bytes: None,
        activation_capture_concurrency: 0,
        max_stream_relations: deltaforge_config::DEFAULT_MAX_STREAM_RELATIONS,
        idle_checkpoint_secs: deltaforge_config::DEFAULT_IDLE_CHECKPOINT_SECS,
    }
}

fn sanitized_spec_json(spec: &deltaforge_config::PipelineSpec) -> String {
    let mut buf = Vec::new();
    let mut ser = serde_json::Serializer::new(&mut buf);
    deltaforge_config::serialize_sanitized_spec(spec, &mut ser).unwrap();
    String::from_utf8(buf).unwrap()
}

#[test]
fn status_serialization_redacts_inline_dsn_password() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: redact, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://user:supersecret@db.internal:5432/orders
      publication: pub
      slot: slot
      tables: [public.t1]
  processors: []
  sinks: []
"#;
    let spec = load_from_path(write_temp(yaml).to_str().unwrap()).unwrap();

    // Lossless persistence/round-trip still contains the password.
    let raw = serde_json::to_string(&spec).unwrap();
    assert!(raw.contains("supersecret"), "persistence must be lossless");

    // The sanitized status/API serialization must never expose it.
    let shown = sanitized_spec_json(&spec);
    assert!(
        !shown.contains("supersecret"),
        "status serialization leaked password: {shown}"
    );
    assert!(shown.contains("db.internal"), "host must survive: {shown}");
}

#[test]
fn sanitized_and_normal_json_match_except_source_dsn() {
    // Credential-less libpq key=value DSN: redaction is identity, so the sanitized
    // JSON must be structurally identical to the normal JSON. A Spec (or source
    // config) field dropped from the sanitized serializer would break this - the
    // regression guard for the borrowed sanitizer, which the type system does not
    // enforce (SanitizedSpec is a separate struct from Spec).
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: shape, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: host=db.internal dbname=orders
      publication: pub
      slot: slot
      tables: [public.t1]
  processors: []
  sinks: []
"#;
    let spec = load_from_path(write_temp(yaml).to_str().unwrap()).unwrap();
    let normal: serde_json::Value = serde_json::to_value(&spec).unwrap();
    let sanitized: serde_json::Value =
        serde_json::from_str(&sanitized_spec_json(&spec)).unwrap();
    assert_eq!(
        normal, sanitized,
        "sanitized JSON shape diverged from normal (a field may be missing from \
         the sanitized serializer)"
    );
}

#[test]
fn sanitized_serialization_preserves_secret_references() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: refs, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://db.internal/orders
      credentials:
        username: { provider: env, location: DF_PG_USER }
        password: { provider: file, location: /run/secrets/pg/password }
      publication: pub
      slot: slot
      tables: [public.t1]
  processors: []
  sinks: []
"#;
    let spec = load_from_path(write_temp(yaml).to_str().unwrap()).unwrap();
    let shown = sanitized_spec_json(&spec);
    // References remain visible and usable in sanitized output.
    assert!(shown.contains("DF_PG_USER"), "{shown}");
    assert!(shown.contains("/run/secrets/pg/password"), "{shown}");
}

#[test]
fn config_debug_does_not_reveal_dsn_password() {
    let src = postgres_cfg_with_inline_dsn(
        "postgres://user:supersecret@db.internal/orders",
    );
    let shown = format!("{src:?}");
    assert!(
        !shown.contains("supersecret"),
        "config Debug leaked password: {shown}"
    );
}

// --- sink credential redaction (Slice 1) ---

/// Every current sink type, each secret field set to a unique sentinel, so a leak is
/// unambiguous and a newly-added sink secret can be caught by adding it here.
const ALL_SINKS_YAML: &str = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: sinks, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: host=db dbname=o
      publication: pub
      slot: s
      tables: [public.t]
  processors: []
  sinks:
    - type: clickhouse
      config:
        id: ch
        url: "http://ch:8123"
        database: db
        table: t
        user: chuser
        password: SENTINEL_CH_PW
    - type: elasticsearch
      config:
        id: es
        url: "http://es:9200"
        index: idx
        auth: { type: basic, username: esuser, password: SENTINEL_ES_PW }
    - type: kafka
      config:
        id: k
        brokers: "b:9092"
        topic: t
        client_conf:
          "sasl.username": SENTINEL_KAFKA_USER
          "sasl.password": SENTINEL_KAFKA_PW
          "security.protocol": SASL_SSL
        encoding:
          type: avro
          schema_registry_url: "http://sr:8081"
          username: sruser
          password: SENTINEL_SR_PW
    - type: redis
      config:
        id: r
        uri: "redis://:SENTINEL_REDIS_PW@localhost:6379/0"
        stream: st
    - type: nats
      config:
        id: n
        url: "nats://localhost:4222"
        subject: sub
        username: natsuser
        password: SENTINEL_NATS_PW
        token: SENTINEL_NATS_TOKEN
    - type: http
      config:
        id: h
        url: "http://x/y"
        headers:
          "Authorization": "Bearer SENTINEL_HTTP_TOKEN"
    - type: s3
      config:
        id: s3
        bucket: b
        access_key_id: SENTINEL_S3_AKID
        secret_access_key: SENTINEL_S3_SECRET
"#;

const SINK_SENTINELS: &[&str] = &[
    "SENTINEL_CH_PW",
    "SENTINEL_ES_PW",
    "SENTINEL_KAFKA_USER",
    "SENTINEL_KAFKA_PW",
    "SENTINEL_SR_PW",
    "SENTINEL_REDIS_PW",
    "SENTINEL_NATS_PW",
    "SENTINEL_NATS_TOKEN",
    "SENTINEL_HTTP_TOKEN",
    "SENTINEL_S3_AKID",
    "SENTINEL_S3_SECRET",
];

#[test]
fn sink_credentials_never_leak_in_sanitized_output() {
    let spec =
        load_from_path(write_temp(ALL_SINKS_YAML).to_str().unwrap()).unwrap();

    // Persistence/round-trip stays lossless (the fixture really sets each secret).
    let raw = serde_json::to_string(&spec).unwrap();
    for s in SINK_SENTINELS {
        assert!(raw.contains(s), "fixture must set sentinel {s}");
    }

    // The sanitized status/API serialization must expose none of them.
    let shown = sanitized_spec_json(&spec);
    for s in SINK_SENTINELS {
        assert!(
            !shown.contains(s),
            "sanitized output leaked sink secret {s}: {shown}"
        );
    }
    // Non-secret fields still survive (host/port, message topic).
    assert!(shown.contains("ch:8123"), "non-secret host must survive");
    assert!(shown.contains("localhost:6379"), "redis host must survive");
}

/// Shape guard: the sanitized sinks must differ from the normal serialization ONLY by
/// redaction (a `***REDACTED***` value or a `***`-masked URL password). A new sink field
/// that is silently dropped, or altered to anything other than a redaction, fails here;
/// a new *secret* field is additionally caught by the sentinel leak test above.
#[test]
fn sanitized_sinks_differ_from_normal_only_by_redaction() {
    let spec =
        load_from_path(write_temp(ALL_SINKS_YAML).to_str().unwrap()).unwrap();
    let normal: serde_json::Value = serde_json::to_value(&spec).unwrap();
    let sanitized: serde_json::Value =
        serde_json::from_str(&sanitized_spec_json(&spec)).unwrap();

    let n_sinks = normal["spec"]["sinks"].as_array().unwrap();
    let s_sinks = sanitized["spec"]["sinks"].as_array().unwrap();
    assert_eq!(n_sinks.len(), s_sinks.len(), "sink count changed");
    assert_eq!(n_sinks.len(), 7, "expected all 7 sink types in the fixture");

    let mut redactions = 0usize;
    for (n, s) in n_sinks.iter().zip(s_sinks) {
        assert_leaf_diffs_are_redactions(n, s, &mut redactions);
    }
    assert!(redactions > 0, "expected sink redactions but found none");
}

fn assert_leaf_diffs_are_redactions(
    normal: &serde_json::Value,
    sanitized: &serde_json::Value,
    redactions: &mut usize,
) {
    use serde_json::Value;
    match (normal, sanitized) {
        (Value::Object(n), Value::Object(s)) => {
            assert_eq!(
                n.keys().collect::<Vec<_>>(),
                s.keys().collect::<Vec<_>>(),
                "sanitized object dropped/added a key (normal={n:?})"
            );
            for (k, nv) in n {
                assert_leaf_diffs_are_redactions(nv, &s[k], redactions);
            }
        }
        (Value::Array(n), Value::Array(s)) => {
            assert_eq!(n.len(), s.len(), "sanitized array length changed");
            for (nv, sv) in n.iter().zip(s) {
                assert_leaf_diffs_are_redactions(nv, sv, redactions);
            }
        }
        (n, s) if n == s => {} // unchanged non-secret leaf
        (_, Value::String(s)) => {
            assert!(
                s == "***REDACTED***" || s.contains("***"),
                "a leaf changed to a non-redaction value: {s}"
            );
            *redactions += 1;
        }
        (n, s) => panic!("unexpected non-redaction change: {n:?} -> {s:?}"),
    }
}

#[test]
fn postgres_max_message_bytes_is_bounded() {
    let parse = |extra: &str| {
        serde_json::from_str::<deltaforge_config::PostgresSrcCfg>(&format!(
            r#"{{"id":"pg","dsn":"postgres://h/db","publication":"p","slot":"s","tables":[]{extra}}}"#
        ))
    };
    assert_eq!(parse("").unwrap().max_message_bytes, None);
    assert_eq!(
        parse(r#","max_message_bytes":1"#)
            .unwrap()
            .max_message_bytes,
        Some(1)
    );
    let max = deltaforge_config::POSTGRES_MAX_MESSAGE_BYTES;
    assert_eq!(
        parse(&format!(r#","max_message_bytes":{max}"#))
            .unwrap()
            .max_message_bytes,
        Some(max)
    );
    for bad in [0, max + 1] {
        let err = parse(&format!(r#","max_message_bytes":{bad}"#))
            .err()
            .unwrap_or_else(|| panic!("{bad} must be refused"));
        assert!(err.to_string().contains("max_message_bytes"), "{err}");
    }
}

/// `max_stream_relations`: 100,000 when absent; `0` (never recycle) and any
/// other value as given.
#[test]
fn postgres_max_stream_relations_defaults_to_100k() {
    let parse = |extra: &str| {
        serde_json::from_str::<deltaforge_config::PostgresSrcCfg>(&format!(
            r#"{{"id":"pg","dsn":"postgres://h/db","publication":"p","slot":"s","tables":[]{extra}}}"#
        ))
        .unwrap()
        .max_stream_relations
    };
    assert_eq!(parse(""), 100_000);
    assert_eq!(parse(r#","max_stream_relations":0"#), 0);
    assert_eq!(parse(r#","max_stream_relations":250000"#), 250_000);
}

/// `activation_capture_concurrency` (PostgreSQL): 0 when absent; 0 or 1
/// as given; anything else refused.
#[test]
fn postgres_activation_capture_concurrency_is_0_or_1() {
    let parse = |extra: &str| {
        serde_json::from_str::<deltaforge_config::PostgresSrcCfg>(&format!(
            r#"{{"id":"pg","dsn":"postgres://h/db","publication":"p","slot":"s","tables":[]{extra}}}"#
        ))
    };
    let got =
        |extra: &str| parse(extra).unwrap().activation_capture_concurrency;
    assert_eq!(got(""), 0);
    assert_eq!(got(r#","activation_capture_concurrency":0"#), 0);
    assert_eq!(got(r#","activation_capture_concurrency":1"#), 1);
    let err = parse(r#","activation_capture_concurrency":2"#)
        .expect_err("2 must be refused");
    assert!(
        err.to_string().contains("activation_capture_concurrency"),
        "{err}"
    );
}

/// `proofs` (MySQL): defaults when absent, every bound enforced, unknown
/// fields refused.
#[test]
fn mysql_proof_bounds_are_validated() {
    use deltaforge_config::{
        MYSQL_PROOF_CAPTURE_CONCURRENCY, MYSQL_PROOF_CAPTURE_WAIT_SECS,
        MYSQL_PROOF_CONTROL_CONNECTIONS, MYSQL_PROOF_MAX_SEEK_MS,
        MYSQL_PROOF_WINDOW_BYTES, MYSQL_PROOF_WINDOW_EVENTS,
        MYSQL_PROOF_WINDOW_MS, MysqlProofCfg,
    };
    let parse = |json: &str| serde_json::from_str::<MysqlProofCfg>(json);
    let d = parse("{}").unwrap();
    assert_eq!(d, MysqlProofCfg::default());
    assert_eq!(
        (
            d.activation_window_ms,
            d.activation_window_events,
            d.activation_window_bytes,
            d.max_seek_ms,
            d.capture_wait_secs,
            d.control_connections,
            d.activation_capture_concurrency
        ),
        (50, 10_000, 16 * 1024 * 1024, 10_000, 30, 4, 2)
    );
    let fields: [(&str, u64, u64); 6] = [
        (
            "activation_window_ms",
            *MYSQL_PROOF_WINDOW_MS.start(),
            *MYSQL_PROOF_WINDOW_MS.end(),
        ),
        (
            "activation_window_events",
            *MYSQL_PROOF_WINDOW_EVENTS.start() as u64,
            *MYSQL_PROOF_WINDOW_EVENTS.end() as u64,
        ),
        (
            "activation_window_bytes",
            *MYSQL_PROOF_WINDOW_BYTES.start(),
            *MYSQL_PROOF_WINDOW_BYTES.end(),
        ),
        (
            "max_seek_ms",
            *MYSQL_PROOF_MAX_SEEK_MS.start(),
            *MYSQL_PROOF_MAX_SEEK_MS.end(),
        ),
        (
            "capture_wait_secs",
            u64::from(*MYSQL_PROOF_CAPTURE_WAIT_SECS.start()),
            u64::from(*MYSQL_PROOF_CAPTURE_WAIT_SECS.end()),
        ),
        (
            "control_connections",
            *MYSQL_PROOF_CONTROL_CONNECTIONS.start() as u64,
            *MYSQL_PROOF_CONTROL_CONNECTIONS.end() as u64,
        ),
    ];
    for (name, min, max) in fields {
        for ok in [min, max] {
            parse(&format!("{{\"{name}\": {ok}}}"))
                .unwrap_or_else(|e| panic!("{name}={ok}: {e}"));
        }
        for bad in [min - 1, max + 1] {
            let e = parse(&format!("{{\"{name}\": {bad}}}"))
                .unwrap_err()
                .to_string();
            assert!(e.contains(name), "{name}={bad}: {e}");
        }
    }
    // The earlier name is still read, and bounded alike.
    assert_eq!(
        parse(r#"{"capture_lock_wait_secs": 7}"#)
            .unwrap()
            .capture_wait_secs,
        7
    );
    assert!(parse(r#"{"capture_lock_wait_secs": 0}"#).is_err());
    let (min, max) = (
        *MYSQL_PROOF_CAPTURE_CONCURRENCY.start(),
        *MYSQL_PROOF_CAPTURE_CONCURRENCY.end(),
    );
    let with = |k: usize| {
        parse(&format!(
            r#"{{"control_connections": 16, "activation_capture_concurrency": {k}}}"#
        ))
    };
    for ok in [min, max] {
        assert_eq!(with(ok).unwrap().activation_capture_concurrency, ok);
    }
    for bad in [min - 1, max + 1] {
        let e = with(bad).unwrap_err().to_string();
        assert!(e.contains("activation_capture_concurrency"), "{bad}: {e}");
    }
    // The decided window's own capture needs one more connection: the
    // default follows a smaller pool, an explicit value must fit it.
    let small = parse(r#"{"control_connections": 2}"#).unwrap();
    assert_eq!(small.activation_capture_concurrency, 1);
    let e = parse(
        r#"{"control_connections": 3, "activation_capture_concurrency": 3}"#,
    )
    .unwrap_err()
    .to_string();
    assert!(e.contains("below proofs.control_connections"), "{e}");
    let fits = parse(
        r#"{"control_connections": 5, "activation_capture_concurrency": 4}"#,
    )
    .unwrap();
    assert_eq!(fits.activation_capture_concurrency, 4);
    assert_eq!(
        parse(&serde_json::to_string(&fits).unwrap()).unwrap(),
        fits,
        "round trip"
    );
    assert!(parse(r#"{"activation_window": 5}"#).is_err());
    assert!(parse(r#"{"max_seek_ms": -1}"#).is_err());
}

/// `decode_workers` (MySQL): absent derives the count from the cores, `0`
/// decodes on the source task, above the maximum is refused.
#[test]
fn mysql_decode_workers_are_bounded() {
    let parse = |extra: &str| {
        serde_json::from_str::<deltaforge_config::MysqlSrcCfg>(&format!(
            r#"{{"id":"m","dsn":"mysql://h/db","tables":[]{extra}}}"#
        ))
    };
    assert_eq!(parse("").unwrap().decode_workers, None);
    let max = deltaforge_config::MYSQL_DECODE_WORKERS_MAX;
    for ok in [0, 1, max] {
        assert_eq!(
            parse(&format!(r#","decode_workers":{ok}"#))
                .unwrap()
                .decode_workers,
            Some(ok)
        );
    }
    let err = parse(&format!(r#","decode_workers":{}"#, max + 1))
        .expect_err("above the maximum must be refused");
    assert!(err.to_string().contains("decode_workers"), "{err}");
}

/// `selection_cache_bytes` (MySQL): absent keeps the default, a value
/// within the bounds is taken and round-trips, one outside them is refused.
#[test]
fn mysql_selection_cache_bytes_are_bounded() {
    let parse = |extra: &str| {
        serde_json::from_str::<deltaforge_config::MysqlSrcCfg>(&format!(
            r#"{{"id":"m","dsn":"mysql://h/db","tables":[]{extra}}}"#
        ))
    };
    assert_eq!(parse("").unwrap().selection_cache_bytes, None);
    let range = deltaforge_config::MYSQL_SELECTION_CACHE_BYTES;
    for ok in [*range.start(), 1 << 30, *range.end()] {
        let cfg = parse(&format!(r#","selection_cache_bytes":{ok}"#)).unwrap();
        assert_eq!(cfg.selection_cache_bytes, Some(ok));
        let again: deltaforge_config::MysqlSrcCfg =
            serde_json::from_str(&serde_json::to_string(&cfg).unwrap())
                .unwrap();
        assert_eq!(again.selection_cache_bytes, Some(ok), "round trip");
    }
    for bad in [*range.start() - 1, *range.end() + 1] {
        let err = parse(&format!(r#","selection_cache_bytes":{bad}"#))
            .expect_err("outside the bounds must be refused");
        assert!(err.to_string().contains("selection_cache_bytes"), "{err}");
    }
}

// --- inline secrets a pipeline store must not save in clear text ---

#[test]
fn inline_secret_fields_names_every_inline_secret_but_user_names() {
    let spec =
        load_from_path(write_temp(ALL_SINKS_YAML).to_str().unwrap()).unwrap();
    let found = deltaforge_config::inline_secret_fields(&spec);
    let raw = serde_json::to_value(&spec).unwrap();
    // Every sentinel but the Kafka user name sits at a reported path.
    for s in SINK_SENTINELS
        .iter()
        .filter(|s| **s != "SENTINEL_KAFKA_USER")
    {
        assert!(
            found.iter().any(|p| value_at(&raw, p).contains(s)),
            "{s} not reported: {found:?}"
        );
    }
    assert!(
        !found.iter().any(|p| p.ends_with("sasl.username")),
        "a user name is not a secret: {found:?}"
    );
    assert!(
        !found.iter().any(|p| p.contains("source")),
        "the source DSN has no password: {found:?}"
    );
}

#[test]
fn inline_secret_fields_reports_a_source_dsn_password() {
    for dsn in [
        "postgres://user:supersecret@db.internal:5432/orders",
        "host=db user=u password=supersecret dbname=o",
    ] {
        let yaml = format!(
            r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{ name: p, tenant: t }}
spec:
  source:
    type: postgres
    config: {{ id: pg, dsn: "{dsn}", publication: pub, slot: s, tables: [public.t] }}
  processors: []
  sinks: []
"#
        );
        let spec = load_from_path(write_temp(&yaml).to_str().unwrap()).unwrap();
        assert_eq!(
            deltaforge_config::inline_secret_fields(&spec),
            vec!["spec.source.config.dsn".to_string()],
            "{dsn}"
        );
    }
}

#[test]
fn inline_secret_fields_accepts_references() {
    let yaml = r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: { name: refs, tenant: t }
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://user@db.internal:5432/orders
      credentials:
        password: { provider: file, location: /run/secrets/pg/password }
      publication: pub
      slot: s
      tables: [public.t]
  processors: []
  sinks:
    - type: kafka
      config:
        id: k
        brokers: "b:9092"
        topic: t
        client_conf:
          "sasl.username": user
          "security.protocol": SASL_SSL
        secret_refs:
          "sasl.password": { provider: env, location: KAFKA_PW }
    - type: nats
      config:
        id: n
        url: "nats://localhost:4222"
        subject: sub
        password_ref: { provider: vault, location: secret/nats, selector: password }
"#;
    let spec = load_from_path(write_temp(yaml).to_str().unwrap()).unwrap();
    assert_eq!(
        deltaforge_config::inline_secret_fields(&spec),
        Vec::<String>::new()
    );
}

/// The string form of the value at a dotted path (`a.b.0.c`; a key with a
/// dot is matched whole as the last segment).
fn value_at(v: &serde_json::Value, path: &str) -> String {
    let mut cur = v;
    let mut rest = path;
    while !rest.is_empty() {
        if let Some(next) = cur.as_object().and_then(|m| m.get(rest)) {
            return next.to_string();
        }
        let (head, tail) = rest.split_once('.').unwrap_or((rest, ""));
        cur = match head.parse::<usize>() {
            Ok(i) => &cur[i],
            Err(_) => &cur[head],
        };
        rest = tail;
    }
    cur.to_string()
}

// ============================================================================
// WASM processor
// ============================================================================

const WASM_HASH: &str =
    "9f2c4b1e0a7d3f6c8e5b2a9d4c7f1e3b6a8d0c2e4f6a8b0d2c4e6f8a0b2c4e41";

fn wasm_pipeline(processor: &str) -> String {
    format!(
        r#"
apiVersion: deltaforge/v1
kind: Pipeline
metadata: {{ name: wasm_test, tenant: t }}
spec:
  source:
    type: postgres
    config:
      id: pg
      dsn: postgres://u:p@localhost/db
      publication: pub
      slot: slot
      tables: [t1]
  processors:
{processor}
  sinks: []
"#
    )
}

fn load_wasm(processor: &str) -> Result<ProcessorCfg, String> {
    let path = write_temp(&wasm_pipeline(processor));
    load_from_path(path.to_str().unwrap())
        .map(|spec| spec.spec.processors.into_iter().next().unwrap())
        .map_err(|e| format!("{e:?}"))
}

#[test]
fn wasm_processor_parses() {
    let p = load_wasm(&format!(
        r#"    - type: wasm
      id: mask-pii
      module: /etc/deltaforge/processors/mask_pii.wasm
      sha256: {WASM_HASH}
      limits:
        fuel: 2000
        mem_mb: 32
        timeout_ms: 700"#
    ))
    .expect("parse ok");
    let ProcessorCfg::Wasm {
        id,
        module,
        sha256,
        limits,
    } = p
    else {
        panic!("not a wasm processor: {p:?}");
    };
    assert_eq!(id, "mask-pii");
    assert_eq!(
        module,
        std::path::PathBuf::from("/etc/deltaforge/processors/mask_pii.wasm")
    );
    assert_eq!(sha256, WASM_HASH);
    let limits = limits.expect("limits");
    assert_eq!(
        (limits.fuel(), limits.mem_mb(), limits.timeout_ms()),
        (2000, 32, 700)
    );
    assert_eq!(limits.validate(), Ok(()));

    // Without `limits`, the defaults of the design apply.
    let p = load_wasm(&format!(
        r#"    - type: wasm
      id: m
      module: m.wasm
      sha256: {WASM_HASH}"#
    ))
    .expect("parse ok");
    let ProcessorCfg::Wasm { limits: None, .. } = p else {
        panic!("limits present: {p:?}");
    };
    let d = WasmLimits::default();
    assert_eq!(
        (d.fuel(), d.mem_mb(), d.timeout_ms()),
        (1_000_000_000, 64, 5000)
    );
}

#[test]
fn wasm_fuel_per_kib_defaults_and_allows_zero() {
    let parse = |extra: &str| {
        let p = load_wasm(&format!(
            r#"    - type: wasm
      id: m
      module: m.wasm
      sha256: {WASM_HASH}
      limits:
        fuel: 10{extra}"#
        ))
        .expect("parse ok");
        let ProcessorCfg::Wasm { limits, .. } = p else {
            panic!("not wasm");
        };
        limits.expect("limits")
    };
    assert_eq!(parse("").fuel_per_kib(), 1_000_000);
    // 0: only the base fuel (no fuel for the input size).
    let zero = parse("\n        fuel_per_kib: 0");
    assert_eq!(zero.fuel_per_kib(), 0);
    assert!(zero.validate().is_ok());
    assert_eq!(parse("\n        fuel_per_kib: 5").fuel_per_kib(), 5);
}

#[test]
fn wasm_limits_refuse_zero() {
    for field in ["fuel", "mem_mb", "timeout_ms"] {
        let err = load_wasm(&format!(
            r#"    - type: wasm
      id: m
      module: m.wasm
      sha256: {WASM_HASH}
      limits:
        {field}: 0"#
        ))
        .expect_err(field);
        assert!(err.contains(field), "{field}: {err}");
        let mut limits = WasmLimits::default();
        match field {
            "fuel" => limits.fuel = Some(0),
            "mem_mb" => limits.mem_mb = Some(0),
            _ => limits.timeout_ms = Some(0),
        }
        assert!(limits.validate().unwrap_err().contains(field), "{field}");
    }
}

#[test]
fn wasm_sha256_must_be_64_hex() {
    for bad in ["abc", &"g".repeat(64), &"a".repeat(63)] {
        let err = load_wasm(&format!(
            r#"    - type: wasm
      id: m
      module: m.wasm
      sha256: "{bad}""#
        ))
        .expect_err(bad);
        assert!(err.contains("sha256"), "{bad}: {err}");
        assert!(validate_wasm_sha256(bad).is_err(), "{bad}");
    }
    assert_eq!(validate_wasm_sha256(WASM_HASH), Ok(()));
    let err = load_wasm(
        r#"    - type: wasm
      id: m
      module: m.wasm"#,
    )
    .expect_err("missing sha256");
    assert!(err.contains("sha256"), "{err}");
}

#[test]
fn partial_wasm_limits_survive_a_save_and_reload() {
    let p = load_wasm(&format!(
        r#"    - type: wasm
      id: m
      module: m.wasm
      sha256: {WASM_HASH}
      limits:
        mem_mb: 32"#
    ))
    .expect("parse ok");
    // The pipeline store saves the spec as JSON and reads it back.
    let saved = serde_json::to_string(&p).unwrap();
    let back: ProcessorCfg =
        serde_json::from_str(&saved).unwrap_or_else(|e| panic!("{saved}: {e}"));
    let ProcessorCfg::Wasm {
        limits: Some(l), ..
    } = back
    else {
        panic!("{back:?}");
    };
    assert_eq!((l.fuel, l.mem_mb, l.timeout_ms), (None, Some(32), None));
}

#[test]
fn javascript_limits_parse_and_cpu_ms_is_refused() {
    let js = |limits: &str| {
        load_wasm(&format!(
            r#"    - type: javascript
      id: j
      inline: "function processBatch(e) {{ return e; }}"
      limits:
{limits}"#
        ))
    };
    let p =
        js("        mem_mb: 32\n        timeout_ms: 700").expect("parse ok");
    let ProcessorCfg::Javascript { limits, .. } = p else {
        panic!("not a javascript processor: {p:?}");
    };
    let limits = limits.expect("limits");
    assert_eq!((limits.mem_mb(), limits.timeout_ms()), (32, 700));
    let d = JsLimits::default();
    assert_eq!((d.mem_mb(), d.timeout_ms()), (64, 5000));

    // QuickJS has no CPU-time limit: `cpu_ms` is refused, not ignored.
    let err = js("        cpu_ms: 50").unwrap_err();
    assert!(err.contains("cpu_ms"), "{err}");
    for zero in ["mem_mb: 0", "timeout_ms: 0"] {
        let err = js(&format!("        {zero}")).unwrap_err();
        assert!(err.contains("must be greater than 0"), "{zero}: {err}");
    }
}
