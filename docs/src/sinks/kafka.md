<p align="center">
  <img src="https://cdn.jsdelivr.net/gh/devicons/devicon/icons/apachekafka/apachekafka-original.svg" width="80" height="80" alt="Kafka">
</p>

# Kafka sink

The Kafka sink publishes batches to a Kafka topic using `rdkafka`.

## When to use Kafka

Kafka excels as the backbone for event-driven architectures where durability, ordering, and replay capabilities are critical.

### Real-world applications

| Use Case | Description |
|----------|-------------|
| **Event sourcing** | Store all state changes as an immutable log; rebuild application state by replaying events |
| **Microservices integration** | Decouple services with async messaging; each service consumes relevant topics |
| **Real-time analytics pipelines** | Feed CDC events to Spark, Flink, or ksqlDB for streaming transformations |
| **Data lake ingestion** | Stream database changes to S3/HDFS via Kafka Connect for analytics and ML |
| **Audit logging** | Capture every database mutation for compliance, debugging, and forensics |
| **Cross-datacenter replication** | Use MirrorMaker 2 to replicate topics across regions for DR |

### Pros and cons

| Pros | Cons |
|------|------|
| ✅ **Durability** - Configurable replication ensures no data loss | ❌ **Operational complexity** - Requires ZooKeeper/KRaft, careful tuning |
| ✅ **Ordering guarantees** - Per-partition ordering with consumer groups | ❌ **Latency** - Batching and replication add milliseconds of delay |
| ✅ **Replay capability** - Configurable retention allows reprocessing | ❌ **Resource intensive** - High disk I/O and memory requirements |
| ✅ **Ecosystem** - Connect, Streams, Schema Registry, ksqlDB | ❌ **Learning curve** - Partitioning, offsets, consumer groups to master |
| ✅ **Throughput** - Handles millions of messages per second | ❌ **Cold start** - Cluster setup and topic configuration overhead |
| ✅ **Transactional atomic-batch delivery** - Transactions for critical workloads | ❌ **Cost** - Managed services can be expensive at scale |

## Configuration

<table>
<tr>
<td>

```yaml
sinks:
  - type: kafka
    config:
      id: orders-kafka
      brokers: ${KAFKA_BROKERS}
      topic: orders
      required: true
      exactly_once: false
      client_conf:
        message.timeout.ms: "5000"
        acks: "all"
```

</td>
<td>

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | — | Sink identifier |
| `brokers` | string | — | Comma-separated broker list |
| `topic` | string | — | Destination topic |
| `key` | string | table and primary key | The record key (`${path}` template). Without it: the table and the row's primary key values (`db.table\|v1\|v2`), the same for a row's insert, updates and delete; the table name for a table without a primary key, for DDL and TRUNCATE, and for events built by a processor. After an update of primary key values, order between the old and the new key is not kept |
| `required` | bool | `true` | Gates checkpoints |
| `exactly_once` | bool | `false` | Exactly-once delivery for `read_committed` consumers (see below) |
| `progress_topic` | string | `deltaforge.progress` | Compacted topic holding each exactly-once sink's committed position |
| `encode_workers` | int | `1` | Threads that encode an Avro or Protobuf batch, 1 to 64 (see [Avro encoding threads](#avro-encoding-threads)) |
| `client_conf` | map | `{}` | librdkafka settings. The default is TLS with verification (see [TLS and authentication](#tls-and-authentication)) |

</td>
</tr>
</table>

## TLS and authentication

DeltaForge connects to Kafka with TLS and verifies the broker certificate and host name by default. The settings are the standard librdkafka keys in `client_conf`. Put passwords and private keys in `secret_refs`, not in `client_conf`.

| Setting | Default | Description |
|---------|---------|-------------|
| `security.protocol` | `ssl` | `ssl`, `sasl_ssl`, `plaintext` or `sasl_plaintext`. DeltaForge uses plaintext only when you set it. |
| `ssl.ca.location` / `ssl.ca.pem` | system CAs | The CA certificates that DeltaForge trusts. If you do not set one, DeltaForge uses the trusted CAs of the system (`probe`). With `--tls-ca-file`, DeltaForge sets `ssl.ca.pem` to one bundle of the system CAs and that file ([TLS](../configuration.md#tls)). |
| `ssl.certificate.location` / `ssl.certificate.pem` | none | The client certificate, for brokers that require one. |
| `ssl.key.location` / `ssl.key.pem` | none | The client private key. Put `ssl.key.pem` and `ssl.key.password` in `secret_refs`. |
| `ssl.endpoint.identification.algorithm` | `https` | The host name check. `none` turns it off: the connection is encrypted, but DeltaForge does not verify the broker name. |
| `sasl.mechanism` | none | `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` or `OAUTHBEARER`. Kerberos (`GSSAPI`) is not available. |
| `sasl.username` / `sasl.password` | none | `PLAIN` and SCRAM credentials. Put `sasl.password` in `secret_refs`. |
| `sasl.oauthbearer.method` | `default` | `oidc` gets tokens from `sasl.oauthbearer.token.endpoint.url` with `sasl.oauthbearer.client.id` and `sasl.oauthbearer.client.secret` (client credentials). |

SCRAM over TLS:

```yaml
client_conf:
  security.protocol: sasl_ssl
  sasl.mechanism: SCRAM-SHA-512
  sasl.username: deltaforge
  ssl.ca.location: /etc/deltaforge/kafka-ca.pem
secret_refs:
  sasl.password: {provider: file, location: /run/secrets/kafka-password}
```

OAUTHBEARER with an OIDC token endpoint:

```yaml
client_conf:
  security.protocol: sasl_ssl
  sasl.mechanism: OAUTHBEARER
  sasl.oauthbearer.method: oidc
  sasl.oauthbearer.token.endpoint.url: https://idp.example.com/oauth2/token
  sasl.oauthbearer.client.id: deltaforge
secret_refs:
  sasl.oauthbearer.client.secret: {provider: env, location: KAFKA_CLIENT_SECRET}
```

A local broker without TLS:

```yaml
client_conf:
  security.protocol: plaintext
```

If the TLS handshake or the SASL authentication fails, the sink stops with the cause, for example `certificate verify failed` or `invalid credentials`. DeltaForge does not try the connection again. Correct the configuration, then resume the pipeline.

## Exactly-once delivery (`exactly_once: true`)

With `exactly_once: true`, a consumer reading with `isolation.level=read_committed` sees every source change exactly once, across DeltaForge crashes and restarts, without deduplicating.

```yaml
sinks:
  - type: kafka
    config:
      id: orders-kafka
      brokers: ${KAFKA_BROKERS}
      topic: orders
      exactly_once: true
      # progress_topic: deltaforge.progress   # the default
```

### How it works

1. DeltaForge assigns a stable `transactional.id` per pipeline-sink pair (`deltaforge-{pipeline}-{sink_id}`). On startup, `init_transactions()` fences any producer left from a previous instance and ends its open transaction.
2. The sink then reads its last committed **progress record** (key `{pipeline}/{sink_id}`) from the progress topic. If the state store's position is behind it (a crash after a Kafka commit, before the store write), the store is raised to it before the source resumes.
3. Each batch is one transaction: `begin_transaction()`, the batch's records, one progress record with the source position the batch covers, `commit_transaction()`. The records and the position become visible together or not at all.
4. The source replays from the lowest sink's position, so the sink can receive transactions it already committed. It skips every batch at or before its committed position; batches always end at that position.
5. A commit whose outcome stays unknown is a `sink_ack_uncertain` incident; the progress record settles it on the next start.

### Requirements

- Kafka 2.5+ (transaction support)
- `isolation.level=read_committed` on consumers (otherwise they see aborted transactions)
- Transaction-aligned batching (`batch.respect_source_tx: true`, the default)
- A source with a durable position (MySQL with GTIDs, PostgreSQL)
- The progress topic: created when missing (compacted, replication up to 3, `min.insync.replicas` up to 2). An existing one must be `cleanup.policy=compact` only, or the sink refuses to start. Do not delete it: a sink that committed through it refuses to start without its record rather than deliver again.
- Only one DeltaForge instance per pipeline at a time (the broker fences duplicates)

### What it does not cover

- The dead-letter queue stays at-least-once (it is written outside the transaction).
- An [Event Replay](../replay.md) into the sink is refused unless the request sets `allow_duplicates: true`; it is then written under its own `transactional.id` as deliberate duplicates and never moves the sink's position.

### Transactional overrides

When `exactly_once: true`, DeltaForge automatically configures:

| Setting | Value | Why |
|---------|-------|-----|
| `transactional.id` | `deltaforge-{pipeline}-{sink_id}` | Broker fencing |
| `transaction.timeout.ms` | `60000` | Max transaction duration |
| `enable.idempotence` | `true` | Required for transactions |
| `acks` | `all` | Required for transactions |
| `message.timeout.ms` | `30000` | Must be ≤ transaction.timeout.ms |
| `delivery.timeout.ms` | `30000` | Must be ≤ transaction.timeout.ms |

You do **not** need to set these — they are applied automatically as defaults. Your `client_conf` is merged last, so any value you set there takes precedence (override at your own risk; these defaults are chosen for correct transactional behavior).

### Fatal errors

If the broker fences the producer (another instance started with the same `transactional.id`), DeltaForge treats this as a **fatal error** and stops the pipeline. This is not retryable — resolve the duplicate instance before restarting.

### Performance impact

Transactions add ~1-3ms overhead per batch for the two-phase commit. With properly sized batches (`max_events=16000, max_bytes=16MB`), throughput impact is **~7-11%**. See the [Performance guide](../performance.md#transactional-producer-overhead) for tuning details and benchmark results.

## Avro encoding threads

An Avro sink (and a Protobuf sink) encodes each batch in full before it enqueues any record, so a
batch whose schema cannot be resolved publishes nothing. With
`encode_workers: N` (N > 1) the batch is split into N contiguous slices,
encoded on N threads, and enqueued in its original order: the records, their
order, the batch's failure behavior and its acknowledgement are the same as
with one thread. A record whose schema is not registered yet (a table's
first batch, a new schema version) is encoded on the delivery task, which
registers the schema once. A record that cannot be encoded is handled as
with one thread. Only one batch is encoded at a time, so memory holds one
batch's encoded records whatever the thread count; the threads exist only
while a batch is encoded. JSON sinks ignore the setting.

One thread (the default) keeps encoding on the delivery task and uses the
least CPU. More threads are a capacity option for saturated Avro streams on
hosts with free cores. Measured on one host (a 15 W laptop CPU, MySQL to
Kafka, saturated backlog, five interleaved repetitions):

| `encode_workers` | Narrow rows (4 columns) | CPU | RSS | Wide rows (50 columns) | CPU | RSS |
|---|---|---|---|---|---|---|
| 1 (default) | 82-85k rows/s | 1.2 cores | 235-242 MiB | 29.0k rows/s | 1.2 cores | 473 MiB |
| 2 | 97k rows/s | 1.8 cores | 240 MiB | 35.0k rows/s | 1.6 cores | 527 MiB |
| 4 | 120k rows/s | 2.9 cores | 253 MiB | 38.0k rows/s | 2.2 cores | 525 MiB |

The extra CPU per row with more threads (1.45 to 2.44 CPU seconds per 100k
narrow rows at four) is mostly lower clock speed on a power-limited CPU
running more cores: the instructions per row do not grow. Records per Kafka
request stay the same (about 970-980 narrow, 660 wide).

### Linger defaults by format

| Encoding | Default `linger.ms` | Why |
|---|---|---|
| Avro, Protobuf | 1 | A batch is encoded in full before any record is enqueued, so linger gathers nothing more: records per request are unchanged at 1 ms (about 980 per request for narrow rows at 1, 2, 3 and 5 ms), and a longer linger only delays the batch's last request, which the batch's acknowledgement waits for. |
| JSON | 5 | Records are enqueued as they are encoded; linger gathers them into full requests (about 975 records per request at 5 ms, 310 at 1 ms). |

`client_conf` overrides both.

## Azure Event Hubs

The Kafka sink writes to Azure Event Hubs through its Kafka endpoint: see
[Azure Event Hubs](event-hubs.md) for the settings (`SASL_SSL` on port 9093,
`compression.type: none`) and the limits.

## Recommended client_conf settings

| Setting | Recommended | Description |
|---------|-------------|-------------|
| `acks` | `all` | Wait for all replicas for durability |
| `message.timeout.ms` | `30000` | Total time to deliver a message |
| `retries` | `2147483647` | Retry indefinitely (with backoff) |
| `enable.idempotence` | `true` | Prevent duplicates on retry |
| `compression.type` | `lz4` | Balance between CPU and bandwidth |

## Consuming events

### Kafka CLI

```bash
# Consume from beginning
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning

# Consume with consumer group
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --group deltaforge-consumers
```

### Go consumer example

```go
config := sarama.NewConfig()
config.Consumer.Group.Rebalance.Strategy = sarama.BalanceStrategyRoundRobin
config.Consumer.Offsets.Initial = sarama.OffsetOldest

group, _ := sarama.NewConsumerGroup([]string{"localhost:9092"}, "my-group", config)

for {
    err := group.Consume(ctx, []string{"orders"}, &handler{})
    if err != nil {
        log.Printf("Consumer error: %v", err)
    }
}

type handler struct{}

func (h *handler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
    for msg := range claim.Messages() {
        var event Event
        json.Unmarshal(msg.Value, &event)
        process(event)
        session.MarkMessage(msg, "")
    }
    return nil
}
```

### Rust consumer example

```rust
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::Message;

let consumer: StreamConsumer = ClientConfig::new()
    .set("bootstrap.servers", "localhost:9092")
    .set("group.id", "my-group")
    .set("auto.offset.reset", "earliest")
    .create()?;

consumer.subscribe(&["orders"])?;

loop {
    match consumer.recv().await {
        Ok(msg) => {
            let payload = msg.payload_view::<str>().unwrap()?;
            let event: Event = serde_json::from_str(payload)?;
            process(event);
            consumer.commit_message(&msg, CommitMode::Async)?;
        }
        Err(e) => eprintln!("Kafka error: {}", e),
    }
}
```

### Python consumer example

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'orders',
    bootstrap_servers=['localhost:9092'],
    group_id='my-group',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    event = message.value
    process(event)
    consumer.commit()
```

## Failure modes

In the table below, "retries" means a **bounded in-sink retry** (exponential backoff, finite attempts) inside a single `send_batch` call. DeltaForge does not run an unbounded pipeline-level retry loop: once in-sink attempts are exhausted on a required sink, the checkpoint is held and the batch is recovered by source replay on the next restart. "Blocks checkpoint" means the source backpressures until the sink recovers.

| Failure | Symptoms | DeltaForge behavior | Resolution |
|---------|----------|---------------------|------------|
| **Broker unavailable** | Connection refused, timeout | Retries with backoff; blocks checkpoint | Restore broker; check network |
| **Topic not found** | `UnknownTopicOrPartition` | Fails batch; retries | Create topic or enable auto-create |
| **Authentication failure** | `SaslAuthenticationFailed`, invalid credentials | **Fatal**: the sink stops with the cause, no retry | Correct the credentials |
| **Authorization failure** | `TopicAuthorizationFailed`, `ClusterAuthorizationFailed` | **Fatal** (`broker_refused`): the sink stops, no retry | Grant ACLs for producer |
| **Message too large** | A record over `message.max.bytes` (checked before send), or `MessageSizeTooLarge` from the broker (the topic's `max.message.bytes`) | That record fails on its own: it goes to the dead letter queue when one is set, else the pipeline stops (`sink_conversion_failed`, class `message_too_large`); the other records are delivered. When the broker refuses a record batch, the records from the first refused one to the end of the batch are sent again one at a time, in order (repeats are possible; counter `deltaforge_sink_kafka_records_resent_alone_total`). With `exactly_once: true`, a record over the topic's limit (not one over `message.max.bytes`, which fails before it is sent) aborts the batch's transaction and stops the sink (fatal, `message_too_large`) | Keep `message.max.bytes` at or below the topic's `max.message.bytes`: then a large record fails before it is sent, and no batch is refused |
| **Broker refusal** | `UnsupportedForMessageFormat`, `UnsupportedCompressionType`, `InvalidRecord`, `InvalidMessage`, `InvalidRequiredAcks`, `InvalidTopic`, `PolicyViolation` | **Fatal** (`broker_refused`): the sink stops, no retry | Change the setting the broker refuses (for example `compression.type`) |
| **Leader election** | `NotLeaderForPartition` | Automatic retry after metadata refresh | Wait for election; usually transient |
| **Disk full** | `KafkaStorageException` | Bounded in-sink retry, then holds checkpoint and backpressures | Add disk space; purge old segments |
| **Network partition** | Timeouts, partial failures | Retries; may produce duplicates | Restore network; idempotence prevents dups |
| **Producer fenced** | `ProducerFenced` error | **Fatal** — pipeline stops immediately | Ensure only one instance per pipeline; restart after resolving |
| **Transaction timeout** | `transaction.timeout.ms` exceeded | Transaction aborted; batch retried | Increase timeout or reduce batch size |
| **Default key: table schema not known yet** | A table of the batch is not in the schema lookup | Fails the batch before any record is sent (no transaction begins); retried | Wait for the source to load the schema |
| **Default key: no primary key value** | A row lacks a value in a primary key column | That event goes to the DLQ when one is set, else the pipeline stops (`key_missing`) | Set `key`, or fix the row source |
| **TLS errors** | `certificate verify failed`, handshake failure | **Fatal**: the sink stops with the cause, no retry | Correct the CA, the certificate or the host name |

### Failure scenarios and data guarantees

**Broker failure during batch delivery**

1. DeltaForge sends batch of 100 events
2. 50 events delivered, broker crashes
3. rdkafka detects failure, retries remaining 50
4. If idempotence enabled: no duplicates
5. If not: possible duplicates of events near failure point
6. Checkpoint only saved after ALL events acknowledged

**DeltaForge crash after Kafka ack, before checkpoint**

1. Batch delivered to Kafka successfully
2. DeltaForge crashes before saving checkpoint
3. On restart: replays from last checkpoint
4. Without `exactly_once`: duplicate events in Kafka (at-least-once); consumer must handle idempotently
5. With `exactly_once`: the progress record committed with the batch; the restarted sink skips the replayed batch, and `read_committed` consumers see it once

### Monitoring recommendations

DeltaForge exposes these metrics for Kafka sink monitoring:

```yaml
# DeltaForge sink metrics (exposed at /metrics on port 9000)
deltaforge_sink_events_total{pipeline,sink}      # Events delivered
deltaforge_sink_batch_total{pipeline,sink}       # Batches delivered
deltaforge_sink_latency_seconds{pipeline,sink}   # Delivery latency histogram
deltaforge_stage_latency_seconds{pipeline,stage="sink"}  # Stage timing
```

For deeper Kafka broker visibility, monitor your Kafka cluster directly:
- Broker metrics via JMX or Kafka's built-in metrics
- Consumer lag via `kafka-consumer-groups.sh`
- Topic throughput via broker dashboards

> **Note**: Internal `rdkafka` producer statistics (message queues, broker RTT, etc.) are not currently exposed by DeltaForge. This is a potential future enhancement.

## Notes

- Combine Kafka with other sinks to fan out data; use commit policy to control checkpoint behavior
- For exactly-once delivery, set `exactly_once: true`, ensure your Kafka cluster supports transactions (2.5+), and read with `isolation.level=read_committed`
- With `exactly_once: false` (default), idempotent production is still enabled — duplicates are prevented during retries but not across DeltaForge restarts
- Adjust `client_conf` for durability (`acks=all`) or performance based on your requirements
- Consider partitioning strategy for ordering guarantees within partitions