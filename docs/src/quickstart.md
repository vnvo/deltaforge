# Quickstart

Get DeltaForge running in minutes.

## 1. Prepare a pipeline spec

Create a YAML file that defines your CDC pipeline. Environment variables are expanded at runtime, so secrets stay out of version control.

```yaml
metadata:
  name: orders-mysql-to-kafka
  tenant: acme

spec:
  source:
    type: mysql
    config:
      id: orders-mysql
      dsn: ${MYSQL_DSN}
      tables:
        - shop.orders

  processors:
    - type: javascript
      id: transform
      inline: |
        function processBatch(events) {
          for (const event of events) {
            event.tags = ["processed"];
          }
          return events;
        }

  sinks:
    - type: kafka
      config:
        id: orders-kafka
        brokers: ${KAFKA_BROKERS}
        topic: orders
        required: true
        # DeltaForge uses TLS by default. For a broker without TLS, add:
        # client_conf: {security.protocol: plaintext}

  batch:
    max_events: 500
    max_bytes: 1048576
    max_ms: 1000
```

## 2. Start DeltaForge

**Using Docker (recommended):**

```bash
docker run --rm \
  -p 127.0.0.1:8080:8080 -p 127.0.0.1:9000:9000 \
  -e MYSQL_DSN="mysql://user:pass@host:3306/db" \
  -e KAFKA_BROKERS="kafka:9092" \
  -v $(pwd)/pipeline.yaml:/etc/deltaforge/pipeline.yaml:ro \
  -v deltaforge-checkpoints:/app/data \
  ghcr.io/vnvo/deltaforge:latest \
  --config /etc/deltaforge/pipeline.yaml \
  --api-addr 0.0.0.0:8080 --api-insecure
```

The container must listen on `0.0.0.0` to receive the published port. This
example publishes the ports only on the host's loopback address, so it uses
`--api-insecure` instead of a token file. For any other setup, use a token
file (see [API authentication](apireference.md#authentication)).

**From source:**

```bash
cargo run -p runner -- --config ./pipeline.yaml
```

### Runner options

| Flag | Default | Description |
|------|---------|-------------|
| `--config` | (required) | Path to pipeline spec file or directory |
| `--api-addr` | `127.0.0.1:8080` | REST API address. Another address needs `--api-token-file` or `--api-insecure`. |
| `--api-token-file` | none | Bearer tokens of the REST API (see [Authentication](apireference.md#authentication)) |
| `--metrics-addr` | `0.0.0.0:9000` | Prometheus `/metrics` listener |

## 3. Verify it's running

Check health and pipeline status:

```bash
# Liveness probe
curl http://localhost:8080/health

# Readiness with pipeline status
curl http://localhost:8080/ready

# List all pipelines
curl http://localhost:8080/pipelines
```

## 4. Manage pipelines

Control pipelines via the REST API:

```bash
# Pause a pipeline
curl -X POST http://localhost:8080/pipelines/orders-mysql-to-kafka/pause

# Resume a pipeline
curl -X POST http://localhost:8080/pipelines/orders-mysql-to-kafka/resume

# Stop a pipeline
curl -X POST http://localhost:8080/pipelines/orders-mysql-to-kafka/stop
```

## Next steps

- [CDC Overview](cdc.md) : Understand how Change Data Capture works
- [Configuration](configuration.md) : Full pipeline spec reference
- [Sources](sources/README.md) : MySQL and Postgres setup
- [Sinks](sinks/README.md) : Kafka, Redis, and NATS configuration
- [Dynamic Routing](routing.md) : Route events to per-table destinations
- [Envelopes](envelopes.md) : Native, Debezium, and CloudEvents output formats
- [Development](development.md) : Build from source, run locally