# Deployment

## Docker

```bash
docker run --rm \
  -e MYSQL_USER=cdc_user \
  -e MYSQL_PASSWORD=s3cret \
  -v $(pwd)/pipeline.yaml:/etc/deltaforge/pipeline.yaml:ro \
  ghcr.io/vnvo/deltaforge:latest \
  --config /etc/deltaforge/pipeline.yaml
```

## Docker Compose

See [`docker-compose.dev.yml`](https://github.com/vnvo/deltaforge/blob/main/docker-compose.dev.yml) for a Docker Compose example with MySQL, PostgreSQL, Kafka, Redis and NATS.

## Kubernetes (Helm)

### Install

The REST API listens on the pod network, so the chart needs a token Secret.
Create it first, then install:

```bash
kubectl create secret generic deltaforge-api-tokens \
  --from-literal=tokens="admin $(openssl rand -hex 32)"

helm install deltaforge ./deploy/helm/deltaforge \
  --set api.tokenSecret=deltaforge-api-tokens \
  --set secrets.create=true \
  --set secrets.data.MYSQL_USER=cdc_user \
  --set secrets.data.MYSQL_PASSWORD=s3cret
```

Without `api.tokenSecret`, the install fails with a message. To run the API
without a token (not for production), set `api.insecure=true`.

### What it deploys

| Resource | Purpose |
|----------|---------|
| StatefulSet | DeltaForge pod with stable identity |
| ConfigMap | Pipeline YAML configuration |
| PVC | Persistent storage for checkpoints + DLQ |
| Service | ClusterIP with API (8080) and metrics (9000) ports |
| ServiceAccount | Pod identity |
| ServiceMonitor | Prometheus Operator integration (optional) |
| PodDisruptionBudget | Availability guard during voluntary disruptions |
| Secret | Credentials (optional, dev only) |

### Secrets

Secrets contain **only credentials** (username, password, tokens). Connection details (host, port, topic) stay in the pipeline config. Pipeline config uses `${VAR_NAME}` shell expansion at startup:

```yaml
# Pipeline config (in ConfigMap)
dsn: "mysql://${MYSQL_USER}:${MYSQL_PASSWORD}@mysql-primary:3306/orders"
brokers: "kafka:9093"     # not secret - stays in config
```

For production, create K8s Secrets separately and reference them:

```yaml
secrets:
  existingSecrets:
    - name: mysql-creds           # keys: MYSQL_USER, MYSQL_PASSWORD
    - name: kafka-sasl-creds      # keys: KAFKA_SASL_USER, KAFKA_SASL_PASSWORD
```

### API authentication and TLS

The chart mounts the token Secret (key `tokens`) and passes it with
`--api-token-file`. The file has one token per line, `admin <token>` or
`read <token>`, and each token has at least 32 bytes. A `read` token can use
`GET` and `HEAD`; an `admin` token can use all methods. `/health` and
`/ready` need no token. A change to the Secret takes effect without a
restart, after the kubelet updates the mounted file (about one minute). See
[API authentication](apireference.md#authentication).

| Value | Effect |
|-------|--------|
| `api.tokenSecret` | Secret with the key `tokens`. Required unless `api.insecure=true`. |
| `api.insecure` | Serve the API without a token. Anyone who can reach the pod can control DeltaForge. |
| `api.tls.secretName` | `kubernetes.io/tls` Secret: the API serves HTTPS. |
| `api.tls.clientCaSecret` | Secret with the key `ca.crt`: the API also requires a client certificate signed by this CA (mutual TLS). |
| `metrics.tls.secretName` | `kubernetes.io/tls` Secret: the metrics listener serves HTTPS. |
| `metrics.requireToken` | `/metrics` requires a token from `api.tokenSecret` (either role). |

A certificate or key change in these Secrets also takes effect without a
restart, for new connections.

Kubernetes mounts Secret files as symlinks, owned by root and readable by
the pod's `fsGroup` (mode `0440`). DeltaForge accepts a token file owned by
root with group read; it refuses any access by others and group write. Keep
`securityContext.fsGroup` set (default `10001`): without it, the process
cannot read the mounted Secret files.

### TLS to sources and sinks

Connections to Kafka, PostgreSQL, MySQL and the other sinks use TLS by
default and trust the public and system roots. For a private CA or a client
certificate, mount the files with `extraVolumes` and `extraVolumeMounts`
(they apply to the pipeline and preflight containers), and set the paths in
the pipeline config:

```yaml
extraVolumes:
  - name: kafka-ca
    secret:
      secretName: kafka-ca          # key: ca.crt
extraVolumeMounts:
  - name: kafka-ca
    mountPath: /etc/deltaforge-ca
    readOnly: true
```

```yaml
# Pipeline config
client_conf:
  ssl.ca.location: /etc/deltaforge-ca/ca.crt
```

Do not mount below `/etc/deltaforge`: the pipeline ConfigMap is mounted
there read-only.

### Health probes

The chart configures liveness and readiness probes automatically:

- **Liveness** (`/health`): returns 200 while the process and its API are alive, whatever the pipelines' state (a failed or starting pipeline is a readiness concern). Kubernetes restarts the pod only when this fails.
- **Readiness** (`/ready`): returns 200 with pipeline status JSON; 503 while a pipeline is failed, blocked by an incident, held by a recovery, or `starting` (its capture boundary not yet fixed, including for the whole of an initial snapshot). A 503 removes the pod from the Service's endpoints and never restarts it: while an initial snapshot runs, the API and metrics are not reachable through the Service (use the pod directly, for example `kubectl port-forward`). The chart defines no startup probe, so readiness staying false never leads to a restart. The API answers before the configured pipelines are created, so a pipeline start that waits (for example on a sink that cannot reach its broker) keeps the pod not ready but does not restart it.

With `api.tls.secretName`, the probes use HTTPS. With `api.tls.clientCaSecret`
(mutual TLS), the kubelet cannot send a client certificate, so both probes
only open a TCP connection to the API port. Readiness then does not show the
pipeline state: monitor `/ready` or the metrics instead.

### Monitoring

Prometheus annotations are enabled by default (`prometheus.io/scrape: "true"`). For Prometheus Operator, enable the ServiceMonitor:

```yaml
serviceMonitor:
  enabled: true
  interval: 15s
```

With `metrics.requireToken`, give Prometheus a token: a Secret key that holds
one token from the token file (the token only, without the role), in
`serviceMonitor.bearerTokenSecret` (`name`, `key`). With `metrics.tls`, the
ServiceMonitor uses `https`; set how Prometheus checks the certificate in
`serviceMonitor.tlsConfig`.

### Storage

**Development/testing:** SQLite on a PersistentVolume (default). Simple, no external dependencies.

**Production:** PostgreSQL is recommended. Benefits:
- Survives pod rescheduling without PVC migration
- Proper backup/restore via `pg_dump`
- Supports multiple replicas sharing state (future operator/sharding)
- Better concurrency under high checkpoint commit rates

```yaml
storage:
  backend: postgres

persistence:
  enabled: false    # no PVC needed with Postgres

secrets:
  existingSecrets:
    - name: deltaforge-storage    # must contain key: STORAGE_DSN
```

The `STORAGE_DSN` Secret should contain a PostgreSQL connection string. The
chart passes it in the environment variable `DELTAFORGE_STORAGE_DSN`, not as
an argument, so the password is not in the process arguments:

```
postgresql://deltaforge:password@postgres.infra:5432/deltaforge
```

Create the database and user beforehand:

```sql
CREATE USER deltaforge WITH PASSWORD 'password';
CREATE DATABASE deltaforge OWNER deltaforge;
```

DeltaForge creates its tables automatically on first connection.

### Full values reference

See the [Helm chart README](https://github.com/vnvo/deltaforge/blob/main/deploy/helm/deltaforge/README.md) for all configurable values.

## S3 sink prerequisites

If any pipeline uses the [S3 sink](sinks/s3.md), the target bucket **must** have a lifecycle rule that aborts incomplete multipart uploads. DeltaForge does not track multipart upload IDs externally; partial uploads from process crashes are reclaimed by the bucket's lifecycle policy.

**Required policy:**

```json
{
  "Rules": [{
    "ID": "abort-abandoned-multiparts",
    "Status": "Enabled",
    "Filter": {},
    "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 1 }
  }]
}
```

Apply via AWS CLI:
```bash
aws s3api put-bucket-lifecycle-configuration \
  --bucket my-data-lake \
  --lifecycle-configuration file://lifecycle.json
```

All major S3-compatible providers (AWS S3, MinIO, Wasabi, Backblaze B2, GCS S3-interop, R2) support this rule. Without it, S3 storage costs accumulate with every aborted DeltaForge batch.

### IAM permissions

The S3 sink needs `s3:PutObject`, `s3:GetObject`, `s3:ListBucket`, `s3:AbortMultipartUpload`, and `s3:ListBucketMultipartUploads` on the target bucket and its key prefix:

```json
{
  "Statement": [{
    "Effect": "Allow",
    "Action": [
      "s3:PutObject",
      "s3:GetObject",
      "s3:ListBucket",
      "s3:AbortMultipartUpload",
      "s3:ListBucketMultipartUploads"
    ],
    "Resource": [
      "arn:aws:s3:::my-data-lake",
      "arn:aws:s3:::my-data-lake/*"
    ]
  }]
}
```

On EKS, prefer **IRSA** (IAM Roles for Service Accounts) over inline access keys. DeltaForge's S3 sink uses the AWS default credential chain when `access_key_id` is omitted from the sink config, so IRSA works without code changes.
