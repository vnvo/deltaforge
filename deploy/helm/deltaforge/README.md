# DeltaForge Helm Chart

Deploy DeltaForge CDC engine on Kubernetes.

## Quick Start

The REST API listens on the pod network and needs a token Secret (key
`tokens`, one `admin <token>` or `read <token>` per line, each token at least
32 bytes):

```bash
kubectl create secret generic deltaforge-api-tokens \
  --from-literal=tokens="admin $(openssl rand -hex 32)"

helm install deltaforge ./deploy/helm/deltaforge \
  --set api.tokenSecret=deltaforge-api-tokens \
  --set secrets.create=true \
  --set secrets.data.MYSQL_USER=cdc_user \
  --set secrets.data.MYSQL_PASSWORD=s3cret
```

Without `api.tokenSecret`, the install fails. `api.insecure=true` serves the
API without a token (not for production).

## Configuration

### Pipeline

Provide your pipeline YAML inline in `values.yaml`:

```yaml
pipeline:
  config: |
    apiVersion: deltaforge/v1
    kind: Pipeline
    metadata:
      name: orders-cdc
      tenant: production
    spec:
      source:
        type: mysql
        config:
          id: orders-mysql
          dsn: "mysql://${MYSQL_USER}:${MYSQL_PASSWORD}@mysql-primary:3306/orders"
          tables: ["orders.*"]
          on_schema_drift: adapt
      processors: []
      sinks:
        - type: kafka
          config:
            id: orders-kafka
            brokers: kafka:9093
            topic: cdc.orders
            exactly_once: true
      batch:
        max_events: 4000
        max_bytes: 16777216
      commit_policy:
        mode: required
      journal:
        enabled: true
```

Or reference an existing ConfigMap:

```yaml
pipeline:
  existingConfigMap: my-pipeline-config
```

### Secrets

Secrets contain **only credentials** (username, password, tokens). Connection details (host, port, topic) stay in the pipeline config.

Pipeline config references secrets via `${VAR_NAME}` shell expansion:

```yaml
# In pipeline config:
dsn: "mysql://${MYSQL_USER}:${MYSQL_PASSWORD}@mysql-primary:3306/orders"

# In values.yaml: reference existing secrets
secrets:
  existingSecrets:
    - name: mysql-creds           # must contain keys: MYSQL_USER, MYSQL_PASSWORD
    - name: kafka-sasl-creds      # must contain keys: KAFKA_SASL_USER, KAFKA_SASL_PASSWORD
```

For dev/testing, create secrets inline (NOT for production):

```yaml
secrets:
  create: true
  data:
    MYSQL_USER: "cdc_user"
    MYSQL_PASSWORD: "s3cret"
```

### API authentication and TLS

```yaml
api:
  tokenSecret: deltaforge-api-tokens
  tls:
    secretName: deltaforge-api-tls        # kubernetes.io/tls: HTTPS
    clientCaSecret: deltaforge-client-ca  # key ca.crt: mutual TLS
metrics:
  requireToken: true
  tls:
    secretName: deltaforge-api-tls
```

Changes to these Secrets take effect without a restart. With mutual TLS,
the probes only open a TCP connection (the kubelet has no client
certificate). Secret files are mounted owned by root and readable by
`securityContext.fsGroup`; keep `fsGroup` set.

### TLS to sources and sinks

Connections use TLS by default and trust the public and system roots. Mount
a private CA or client certificate with `extraVolumes` and
`extraVolumeMounts` (pipeline and preflight containers), outside
`/etc/deltaforge`, and set the path in the pipeline config (for example
`client_conf.ssl.ca.location` for Kafka).

### Storage

**Dev/testing:** SQLite on a PersistentVolume (default):

```yaml
storage:
  backend: sqlite
  path: /data/deltaforge.db

persistence:
  enabled: true
  size: 1Gi
```

**Production (recommended):** PostgreSQL. It survives pod rescheduling, has proper backups, and is required for high availability:

```yaml
storage:
  backend: postgres

persistence:
  enabled: false    # no PVC needed

secrets:
  existingSecrets:
    - name: deltaforge-storage    # must contain key: STORAGE_DSN
```

`STORAGE_DSN` example: `postgresql://deltaforge:password@postgres.infra:5432/deltaforge`.
The chart passes it in the environment (`DELTAFORGE_STORAGE_DSN`), not as an
argument.

### High availability

Run one active server and one or more standby servers on the same
PostgreSQL state store. The pod that holds the store gate runs the
pipelines. A standby takes over when the active pod stops: at once after a
clean shutdown, after the lease time (15 seconds) after a crash or a node
loss.

```yaml
replicaCount: 2
ha:
  enabled: true
  antiAffinity: soft    # soft: prefer other nodes; hard: require them
storage:
  backend: postgres
persistence:
  enabled: false
```

With `ha.enabled`:

- Every pod runs with `--standby`, and preflight runs with `--standby`.
- The state store saves the pipelines that the API creates or changes, and
  the run state of every pipeline, so the pod that takes over has them. A
  patch of a pipeline from `pipeline.config` is saved as an overlay. After
  a change of `pipeline.config` under an overlay, that pipeline is held
  (`config_drift`) until it is rebased or reset.
- The readiness probe is `/ready?standby=ok`. A standby pod is ready, so a
  rolling update and a node drain do not wait for it. The active pod is
  ready when its pipelines are ready.
- The active server labels its pod `deltaforge.io/role=active`, and the
  Service sends API calls only to that pod. The chart creates a Role and a
  RoleBinding so that the service account can get, list and patch the pods
  of the namespace.
- The Service `<fullname>-metrics` serves the metrics of every pod. The
  ServiceMonitor scrapes it. The gauge `deltaforge_standby` and the counter
  `deltaforge_standby_takeovers_total` show the role and the takeovers.
- The pods are spread over nodes, and the PodDisruptionBudget allows one
  pod down at a time.

The chart refuses `ha.enabled` without `storage.backend: postgres` or with
`replicaCount` less than 2. See
[Standby servers](../../../docs/src/deployment-support.md#standby-servers-ha)
for the takeover rules and the measured takeover times.

### Monitoring

Prometheus annotations are enabled by default. For Prometheus Operator:

```yaml
serviceMonitor:
  enabled: true
  interval: 15s
  # With metrics.requireToken: a Secret key with one token (no role).
  bearerTokenSecret:
    name: deltaforge-scrape-token
    key: token
```

The shipped Grafana dashboards can be installed as ConfigMaps for the Grafana
dashboard sidecar:

```yaml
grafanaDashboards:
  enabled: true
  annotations:
    grafana_folder: DeltaForge
```

## Values Reference

| Key | Default | Description |
|-----|---------|-------------|
| `replicaCount` | `1` | Number of pods; 2 or more with `ha.enabled` |
| `ha.enabled` | `false` | Active and standby servers (needs `storage.backend: postgres`) |
| `ha.antiAffinity` | `soft` | Spread the pods over nodes: `soft` or `hard`; not used when `affinity` is set |
| `image.repository` | `ghcr.io/vnvo/deltaforge` | Container image |
| `image.tag` | Chart appVersion | Image tag |
| `pipeline.config` | (example) | Pipeline YAML spec |
| `pipeline.existingConfigMap` | `""` | Use existing ConfigMap |
| `storage.backend` | `sqlite` | sqlite, memory, or postgres |
| `storage.path` | `/data/deltaforge.db` | SQLite DB path |
| `persistence.enabled` | `true` | Create PVC for /data |
| `persistence.size` | `1Gi` | PVC size |
| `secrets.create` | `false` | Create Secret from values |
| `secrets.existingSecrets` | `[]` | Reference existing Secrets |
| `service.type` | `ClusterIP` | Service type |
| `service.apiPort` | `8080` | REST API port |
| `service.metricsPort` | `9000` | Prometheus metrics port |
| `api.tokenSecret` | `""` | Secret with key `tokens`; required unless `api.insecure` |
| `api.insecure` | `false` | Serve the API without a token |
| `api.tls.secretName` | `""` | TLS Secret: the API serves HTTPS |
| `api.tls.clientCaSecret` | `""` | Secret with key `ca.crt`: mutual TLS on the API |
| `metrics.requireToken` | `false` | `/metrics` requires a token |
| `metrics.tls.secretName` | `""` | TLS Secret: the metrics listener serves HTTPS |
| `extraVolumes` / `extraVolumeMounts` | `[]` | Extra volumes, for example CA files |
| `resources.requests.cpu` | `250m` | CPU request |
| `resources.requests.memory` | `256Mi` | Memory request |
| `resources.limits.cpu` | `2` | CPU limit |
| `resources.limits.memory` | `1Gi` | Memory limit |
| `serviceMonitor.enabled` | `false` | Create ServiceMonitor |
| `serviceMonitor.bearerTokenSecret` | `{}` | Scrape token Secret key (`name`, `key`) |
| `serviceMonitor.tlsConfig` | `{}` | Raw `tlsConfig` of the endpoint |
| `grafanaDashboards.enabled` | `false` | Create one ConfigMap per shipped Grafana dashboard for the dashboard sidecar |
| `grafanaDashboards.label` | `grafana_dashboard` | Label the sidecar watches (value `grafanaDashboards.labelValue`, default `"1"`) |
| `securityContext.runAsUser` | `10001` | Container user ID |
