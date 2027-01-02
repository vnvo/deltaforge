# Amazon SNS sink

The `sns` sink publishes each event as a message to an Amazon SNS topic. A
batch is acknowledged (and the pipeline's checkpoint moves) only after the
topic accepted every message of it.

## Delivery promise

- **At least once.** After a restart or a failed call, messages can arrive
  again. Every message carries the attribute `df-event-id`, the event's
  idempotency key: consumers drop repeats by it.
- **FIFO topic** (the resolved ARN ends in `.fifo`, also through a template or a routing override): order per message group, and
  the topic drops a message whose deduplication id it received in the last
  5 minutes. The sink sets `MessageGroupId` (the `message_group` template,
  else the key) and
  `MessageDeduplicationId` (the SHA-256 of the event id, so a message sent
  again is dropped).
- **Standard topic:** no order and no deduplication by the topic. Use a
  FIFO topic (and FIFO queues as subscribers) when order matters.
- Subscribers get the message attributes; an SQS subscriber gets them as
  message attributes with raw message delivery on.
- A call that the topic accepts in part is sent again whole, so the order
  per group holds; the repeats carry the same event id.

## Configuration

```yaml
sinks:
  - type: sns
    config:
      id: orders-topic
      topic_arn: "arn:aws:sns:us-east-1:123456789012:orders.fifo"
      region: us-east-1
      key: "${source.table}"
      encoding: json
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | required | The sink id |
| `topic_arn` | string | required | The topic ARN; a `${path}` template, so events can go to different topics |
| `region` | string | from the target, else the provider chain | The AWS region; without one the sink stops at its first batch |
| `endpoint` | string | none | An endpoint override (a VPC endpoint or an emulator) |
| `role_arn` | string | none | A role to assume with the resolved credentials |
| `access_key_id_ref`, `secret_access_key_ref`, `session_token_ref` | secret reference | none | Credentials from a secret store (both of the first two, or neither) |
| `key` | string | table and primary key | The message key (`${path}` template): the `df-key` attribute and the default FIFO group. Without it: the table and the row's primary key values (`db.table\|v1\|v2`); the table name for a table without a primary key, for DDL and TRUNCATE, and for events built by a processor. After an update of primary key values, order between the old and the new key is not kept |
| `message_group` | string | the key | The FIFO message group (`${path}` template) |
| `envelope` | object | `native` | `native`, `debezium` or `cloudevents` |
| `encoding` | string or object | `json` | `json`, `avro` or `protobuf` (with a schema registry) |
| `max_in_flight` | integer | 8 | Calls at the same time (never two for one group or key) |
| `max_message_bytes` | integer | 262144 | The largest message, body and attributes |
| `send_timeout_secs` | integer | 30 | How long a batch may take, resends included: a hard limit, also for a call that does not answer |
| `required` | bool | `true` | Whether the checkpoint waits for this sink |
| `filter` | object | none | Events this sink takes |

No secret goes inline. Without `*_ref` fields the sink uses the AWS default
provider chain (environment, profile, web identity, ECS and EC2 roles).

## Messages

- **Body:** the encoded event. JSON as text; Avro and Protobuf (the schema
  registry wire format) as base64, with the attribute `df-encoding: base64`.
  The registry subject uses the topic name (the last part of the topic ARN) as its topic name.
- **Attributes:** `df-event-id`, `content-type`, `df-key`, `df-encoding` (base64 bodies), then the event's routing headers. A `df-event-id` routing header (the outbox `event_id`) is the `df-event-id` value; another of these names as a routing header fails the event (DLQ). A raw payload (outbox `raw_payload`) has `content-type: application/json`.
  SNS takes at most 10 attributes. A routing header must have a valid
  attribute name (`A-Z a-z 0-9 _ - .`, not `AWS.` or `Amazon.`), a value
  that is not empty, and a name the sink does not set itself.
- **Routing:** an event's routing override (outbox) sets the topic and key.

## Failures

| Condition | Result |
|-----------|--------|
| No region, no credentials | The pipeline stops (fatal) at the first batch |
| A schema registry that cannot be reached | The batch fails and the pipeline retries it (no event goes to the dead letter queue) |
| A FIFO topic that accepts a later message of a group after it refused an earlier one | The pipeline stops (fatal): the order would be broken |
| Throttling, a timeout, a server error | The call is sent again with backoff until `send_timeout_secs`, then the batch is retried by the pipeline |
| A message refused in a call | The whole call is sent again |
| A table whose schema is not known yet (default key) | The batch fails and the pipeline retries it |
| A row without a value in a primary key column (default key) | That event goes to the dead letter queue when one is set, else the pipeline stops (`sink_conversion_failed`, class `key_missing`) |
| A missing topic, access denied, an invalid request | The pipeline stops (fatal) |
| A message over `max_message_bytes` (body, attribute names, types and values), more than 10 attributes, or an invalid routing header | That event goes to the dead letter queue when one is set, else the pipeline stops (`sink_conversion_failed`) |

An event made by a processor without an event id gets a unique id from its
key, a hash of its payload and its place among identical events of the
batch. If one source transaction is split over two batches
(`respect_source_tx` off), two identical such events can get the same id,
and a FIFO topic can drop the second.

## Monitoring

`deltaforge_sink_cloud_messages_total`, `deltaforge_sink_bytes_total`,
`deltaforge_sink_routing_errors_total`, and the sink metrics every sink has.
