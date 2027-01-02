# Google Cloud Pub/Sub sink

The `pubsub` sink publishes each event as a message to a Google Cloud
Pub/Sub topic. A batch is acknowledged (and the pipeline's checkpoint moves)
only after the topic accepted every message of it.

## Delivery promise

- **At least once.** After a restart or a failed call, messages can arrive
  again. Every message carries the attribute `df-event-id`, the event's
  idempotency key: consumers drop repeats by it.
- **In order per ordering key** (with `ordering`, the default). The sink
  sets the message key as the ordering key. The client sends one batch at a
  time per key; after a failure it pauses the key, so later messages of
  that key are not sent. The sink resumes the key and sends the whole call
  again; the repeats carry the same event id.
- **Subscribers get the order only when the subscription has message
  ordering on** (`enable_message_ordering`), and only when every publisher
  of a key uses one region (one endpoint).
- With `ordering: false` the messages have no ordering key: no order, and
  more messages in flight at the same time.

## Ordering key

- The `key` template, when it is set (for example `"${source.table}"`).
- Else the table and the row's primary key values: `db.table|v1|v2`, from
  the after image, else the before image. The insert, the updates and the
  delete of a row get the same key.
- A table without a primary key, a DDL event, a TRUNCATE and an event built
  by a processor use the table name. All events of such a table share one
  key, so they are sent one batch at a time.
- An update that changes the primary key values moves the row to a new key;
  the order between the old and the new key is not kept.
- A key over 1,024 bytes is replaced by its SHA-256 (64 hex characters),
  in the ordering key and in the `df-key` attribute.

## Configuration

```yaml
sinks:
  - type: pubsub
    config:
      id: orders-topic
      project: my-project
      topic: orders
      encoding: json
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | required | The sink id |
| `project` | string | required | The Google Cloud project |
| `topic` | string | required | The topic name; a `${path}` template, so events can go to different topics |
| `endpoint` | string | none | An endpoint override (a private endpoint, or an emulator with `http://`) |
| `credentials_json_ref` | secret reference | none | A service account key (JSON) from a secret store; without it, the application default credentials |
| `ordering` | bool | `true` | Set the ordering key on every message |
| `key` | string | table and primary key | The message key (`${path}` template): the ordering key and the `df-key` attribute |
| `envelope` | object | `native` | `native`, `debezium` or `cloudevents` |
| `encoding` | string or object | `json` | `json`, `avro` or `protobuf` (with a schema registry) |
| `json_wide_integers` | string | `string` | Native JSON only: 64-bit integers as exact decimal strings (`string`) or JSON numbers (`number`); see [Data Types](../types.md) |
| `max_in_flight` | integer | 8 | Calls at the same time (never two for one key) |
| `max_message_bytes` | integer | 9000000 | The largest message: data, attributes and ordering key (below the 10 MB request limit, for the request framing) |
| `send_timeout_secs` | integer | 30 | How long a batch may take, resends included: a hard limit, also for a call that does not answer (also the client's own retry limit) |
| `required` | bool | `true` | Whether the checkpoint waits for this sink |
| `filter` | object | none | Events this sink takes |

No secret goes inline. With an `http://` endpoint and no
`credentials_json_ref`, the sink sends no credentials (the emulator needs
none). Without `endpoint`, the sink uses `PUBSUB_EMULATOR_HOST` when it is
set.

## Messages

- **Data:** the encoded event as it is. JSON as text; Avro and Protobuf in
  the schema registry wire format (no base64). The registry subject uses
  the topic name.
- **Attributes:** `df-event-id`, `content-type`, `df-key`, then the event's
  routing headers. A `df-event-id` routing header (the outbox `event_id`) is
  the `df-event-id` value; another of these names as a routing header fails
  the event (DLQ). A raw payload (outbox `raw_payload`) has
  `content-type: application/json`. At most 100 attributes. A routing header name must have
  1 to 256 bytes and must not start with `goog`; a value can have at most
  1,024 bytes.
- **Calls:** at most 1,000 messages and 9.5 MB; the client sends one
  request per ordering key and call.
- **Routing:** an event's routing override (outbox) sets the topic and key.
  A topic name without `projects/` is a topic of the configured `project`.

## Failures

| Condition | Result |
|-----------|--------|
| A table whose schema is not known yet (default key) | The batch fails and the pipeline retries it |
| A schema registry that cannot be reached | The batch fails and the pipeline retries it (no event goes to the dead letter queue) |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `INTERNAL`, `ABORTED`, `UNKNOWN`, HTTP 429, 500, 502, 503 or 504, a timeout, a connection error, or a failed token fetch | The client retries; then the sink resumes the key and sends the whole call again, with backoff until `send_timeout_secs`; then the pipeline retries the batch |
| A paused ordering key (an earlier message of the key failed) | The key is resumed and the whole call is sent again |
| A missing topic, permission denied, an invalid request | The pipeline stops (fatal) |
| An invalid service account key | The pipeline stops (fatal) at the first batch |
| A message over `max_message_bytes`, more than 100 attributes, an invalid routing header, or a row without a value in a primary key column (default key) | That event goes to the dead letter queue when one is set, else the pipeline stops (`sink_conversion_failed`) |

## Monitoring

`deltaforge_sink_cloud_messages_total`, `deltaforge_sink_bytes_total`,
`deltaforge_sink_routing_errors_total`, and the sink metrics every sink has.
