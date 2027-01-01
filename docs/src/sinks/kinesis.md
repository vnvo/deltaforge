# Amazon Kinesis sink

The `kinesis` sink writes each event as a record to an Amazon Kinesis data
stream. A batch is acknowledged (and the pipeline's checkpoint moves) only
after the stream accepted every record of it.

## Delivery promise

- **At least once.** After a restart or a failed call, records can arrive
  again. A record sent again carries the same event id: consumers drop
  repeats by `event_id` (native envelope) or `id` (CloudEvents envelope).
  The `debezium` envelope carries no event id.
- **In order per partition key.** Records with one partition key go to one
  shard, in event order.
- A call holds at most one record per partition key, because `PutRecords`
  does not keep the order of records inside one call. Records of different
  keys share a call. Many changes to one key therefore go in many calls,
  one after the other.
- A call that the stream accepts in part is sent again whole; the repeats
  carry the same event id.

## Partition key

- The `key` template, when it is set (for example `"${source.table}"`).
- Else the table and the row's primary key values: `db.table|v1|v2`. Each
  row keeps its order, and the rows spread over the shards. A table with
  no primary key uses the table name, so its records keep their order but
  go to one shard. A key value the after image does not carry (a MySQL
  MINIMAL row image) comes from the before image.
- An event without a row (DDL, TRUNCATE, a dropped collection), or an
  event built by a processor (for example a transaction group), uses the
  table name (`db._ddl` for MySQL DDL).
- An update that changes the primary key values moves the row to a new
  key. The order between the old key and the new key is not kept, so a
  consumer can read the change before earlier events of the old key.
- A key over 256 characters is replaced by its SHA-256 (64 hex characters).

## Configuration

```yaml
sinks:
  - type: kinesis
    config:
      id: orders-stream
      stream_name: orders
      region: us-east-1
      encoding: json
```

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `id` | string | required | The sink id |
| `stream_name` | string | one of the two | The stream name; a `${path}` template, so events can go to different streams |
| `stream_arn` | string | one of the two | The stream ARN (a `${path}` template); it names the region |
| `region` | string | from the ARN, else the provider chain | The AWS region; without one the sink stops at its first batch |
| `endpoint` | string | none | An endpoint override (a VPC endpoint or an emulator) |
| `role_arn` | string | none | A role to assume with the resolved credentials |
| `access_key_id_ref`, `secret_access_key_ref`, `session_token_ref` | secret reference | none | Credentials from a secret store (both of the first two, or neither) |
| `key` | string | table and primary key | The partition key (`${path}` template) |
| `envelope` | object | `native` | `native`, `debezium` or `cloudevents` |
| `encoding` | string or object | `json` | `json`, `avro` or `protobuf` (with a schema registry) |
| `json_wide_integers` | string | `string` | Native JSON only: 64-bit integers as exact decimal strings (`string`) or JSON numbers (`number`); see [Data Types](../types.md) |
| `max_in_flight` | integer | 8 | Calls at the same time (never two for one key) |
| `max_message_bytes` | integer | 1048576 | The largest record, data and partition key |
| `send_timeout_secs` | integer | 30 | How long a batch may take, resends included: a hard limit, also for a call that does not answer |
| `required` | bool | `true` | Whether the checkpoint waits for this sink |
| `filter` | object | none | Events this sink takes |

Set exactly one of `stream_name` and `stream_arn`. `message_group` is for
SQS and SNS only; a Kinesis sink with it does not start. No secret goes
inline. Without `*_ref` fields the sink uses the AWS default provider chain
(environment, profile, web identity, ECS and EC2 roles).

A stream can take records larger than 1 MiB when it is configured for
them; set `max_message_bytes` to the stream's limit.

## Records

- **Data:** the encoded event as it is. JSON as text; Avro and Protobuf in
  the schema registry wire format (no base64). The registry subject uses
  the stream name as its topic name.
- **No attributes:** Kinesis records have none, so the event's routing
  headers are not sent.
- **Calls:** `PutRecords` with at most 500 records and 5 MiB (data and
  partition keys).
- **Routing:** an event's routing override (outbox) sets the stream and
  the partition key.

## Failures

| Condition | Result |
|-----------|--------|
| No region, no credentials | The pipeline stops (fatal) at the first batch |
| A table whose schema is not known yet (default key) | The batch fails and the pipeline retries it |
| A DDL or TRUNCATE event (default key) | Sent with the table name as partition key |
| A schema registry that cannot be reached | The batch fails and the pipeline retries it (no event goes to the dead letter queue) |
| Throttling (`ProvisionedThroughputExceededException`), `InternalFailure`, a timeout, a server error | The call is sent again whole, with backoff until `send_timeout_secs`, then the batch is retried by the pipeline |
| Any other per-record error (for example a KMS key the stream cannot use) | The pipeline stops (fatal) |
| A missing stream, access denied, an invalid request | The pipeline stops (fatal) |
| A record over `max_message_bytes` (data and partition key), or a row without a value in a primary key column (default key) | That event goes to the dead letter queue when one is set, else the pipeline stops (`sink_conversion_failed`) |

## Monitoring

`deltaforge_sink_cloud_messages_total`, `deltaforge_sink_bytes_total`,
`deltaforge_sink_routing_errors_total`, and the sink metrics every sink has.
