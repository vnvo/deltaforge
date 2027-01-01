# Azure Event Hubs (through the Kafka sink)

Azure Event Hubs has a Kafka endpoint. DeltaForge writes to it with the
[Kafka sink](kafka.md) (`type: kafka`); there is no separate sink type. An
event hub is a Kafka topic.

DeltaForge's tests use the Event Hubs emulator (2.2.1). The settings for the
real service below come from Microsoft's Event Hubs documentation.

## Delivery promise

- **At least once.** After a restart or a failed batch, records can arrive
  again. A record sent again carries the same `event_id` (native envelope)
  or `id` (CloudEvents envelope): consumers drop repeats by it.
- **In order per key.** The record key selects the partition. With no `key`,
  the key is the table and the row's primary key values (as on Kafka).
- **Exactly-once (`exactly_once: true`) is not tested on Event Hubs.** Event
  Hubs has Kafka transactions only as a preview on the Premium and Dedicated
  tiers, and the emulator has none.

## Configuration

```yaml
sinks:
  - type: kafka
    config:
      id: orders-hub
      brokers: "my-namespace.servicebus.windows.net:9093"
      topic: orders
      client_conf:
        security.protocol: SASL_SSL
        sasl.mechanism: PLAIN
        sasl.username: "$ConnectionString"
        compression.type: none
        request.timeout.ms: "60000"
        metadata.max.age.ms: "180000"
        connections.max.idle.ms: "180000"
        socket.keepalive.enable: "true"
        message.max.bytes: "1000000"
      secret_refs:
        sasl.password: {provider: env, location: EVENTHUBS_CONNECTION_STRING}
```

- `sasl.password` is the namespace (or event hub) connection string, from a
  secret reference.
- `compression.type: none` is required on the Standard tier: the sink's
  default (`lz4`) is not accepted, and the sink stops with a fatal error
  (`broker_refused`, `UnsupportedForMessageFormat`). Premium and Dedicated accept `gzip` only.
- The timeouts follow Microsoft's guidance: a request timeout of at least
  20 s, and metadata and idle connections renewed before Azure closes idle
  connections (240 s).

## Tiers and limits

| Item | Value |
|------|-------|
| Tiers with Kafka | Standard, Premium, Dedicated (not Basic) |
| Largest record | 1 MB (Standard, Premium); 20 MB (Dedicated) |
| Compression | none on Standard; `gzip` only on Premium and Dedicated |
| Topics | create the event hubs first: Kafka topic creation is not available |
| Idempotent producer | supported (the sink's default) |

Set `message.max.bytes: "1000000"`: a larger record then fails on its own
before it is sent (dead letter queue, else the pipeline stops; see
[failure modes](kafka.md#failure-modes)).

## Local tests with the Event Hubs emulator

Microsoft's Event Hubs emulator (with Azurite) has a Kafka endpoint on port
9092, without TLS:

```yaml
client_conf:
  security.protocol: SASL_PLAINTEXT
  sasl.mechanism: PLAIN
  sasl.username: "$ConnectionString"
  sasl.password: "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
  compression.type: none
```

- The event hubs and consumer groups come from the emulator's `Config.json`
  (namespace `emulatorNs1`); they cannot be created at run time.
- The emulator advertises its Kafka listener as port 9092: map host port
  9092 to it. Another host port fails.
- The emulator accepts neither `lz4` nor `gzip` (the sink stops with
  `broker_refused`): set `compression.type: none`.
- It has no Kafka transactions. A sink with `exactly_once: true` fails at
  start, but only after about 8 minutes of retries (`init_transactions`).

DeltaForge's release tests run the Kafka sink against the emulator
(`sinks/event_hubs_kafka_tests`): order per key, the default key, the same
event ids on a resend, the default `lz4` stopping the sink, and a record
over `message.max.bytes` failing on its own.
