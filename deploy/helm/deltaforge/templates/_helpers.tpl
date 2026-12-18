{{/*
Expand the name of the chart.
*/}}
{{- define "deltaforge.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "deltaforge.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "deltaforge.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "deltaforge.labels" -}}
helm.sh/chart: {{ include "deltaforge.chart" . }}
{{ include "deltaforge.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "deltaforge.selectorLabels" -}}
app.kubernetes.io/name: {{ include "deltaforge.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Service account name
*/}}
{{- define "deltaforge.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "deltaforge.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Image reference
*/}}
{{- define "deltaforge.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag }}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}

{{/*
ConfigMap name for pipeline config
*/}}
{{- define "deltaforge.configMapName" -}}
{{- if .Values.pipeline.existingConfigMap }}
{{- .Values.pipeline.existingConfigMap }}
{{- else }}
{{- include "deltaforge.fullname" . }}-config
{{- end }}
{{- end }}

{{/*
Secret name for credentials
*/}}
{{- define "deltaforge.secretName" -}}
{{- include "deltaforge.fullname" . }}-secrets
{{- end }}

{{/*
Refuse an API without a token unless api.insecure is set, and settings
that need another setting.
*/}}
{{- define "deltaforge.validate" -}}
{{- if and (not .Values.api.tokenSecret) (not .Values.api.insecure) }}
{{- fail "api.tokenSecret is not set: the REST API listens on the pod network and needs a token Secret (key `tokens`, lines `admin <token>` / `read <token>`). Set api.tokenSecret, or accept an API without a token with api.insecure=true." }}
{{- end }}
{{- if and .Values.metrics.requireToken (not .Values.api.tokenSecret) }}
{{- fail "metrics.requireToken needs api.tokenSecret." }}
{{- end }}
{{- if and .Values.api.tls.clientCaSecret (not .Values.api.tls.secretName) }}
{{- fail "api.tls.clientCaSecret needs api.tls.secretName." }}
{{- end }}
{{- if .Values.ha.enabled }}
{{- if ne .Values.storage.backend "postgres" }}
{{- fail "ha.enabled needs storage.backend=postgres: the servers share one state store." }}
{{- end }}
{{- if lt (int .Values.replicaCount) 2 }}
{{- fail "ha.enabled needs replicaCount >= 2 (one active server and at least one standby)." }}
{{- end }}
{{- if not (has .Values.ha.antiAffinity (list "soft" "hard")) }}
{{- fail "ha.antiAffinity must be soft or hard." }}
{{- end }}
{{- end }}
{{- end }}

{{/*
The API probe check: GET <path> (HTTPS with api.tls), or a TCP connection
with mutual TLS (the kubelet has no client certificate). With standbyOk, a
waiting standby passes (`?standby=ok`); the active server gets the normal
check.
*/}}
{{- define "deltaforge.probeCheck" -}}
{{- if .root.Values.api.tls.clientCaSecret }}
tcpSocket:
  port: api
{{- else }}
httpGet:
  path: {{ .path }}{{ if .standbyOk }}?standby=ok{{ end }}
  port: api
  scheme: {{ if .root.Values.api.tls.secretName }}HTTPS{{ else }}HTTP{{ end }}
{{- end }}
{{- end }}

{{/*
Label selector of the pods of this release (HA: the active server removes
its role label from the others).
*/}}
{{- define "deltaforge.peerSelector" -}}
app.kubernetes.io/name={{ include "deltaforge.name" . }},app.kubernetes.io/instance={{ .Release.Name }}
{{- end }}
