{{/*
Expand the name of the chart.
*/}}
{{- define "node-health-engine.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Full name of the release: the name of the ServiceAccount and the Deployment.
The names of the other resources are this name with a suffix.
*/}}
{{- define "node-health-engine.fullname" -}}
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
Chart name and version, as used by the chart label.
*/}}
{{- define "node-health-engine.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Labels of every resource of the chart.
*/}}
{{- define "node-health-engine.labels" -}}
helm.sh/chart: {{ include "node-health-engine.chart" . }}
{{ include "node-health-engine.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Labels that identify the resources of this release: the selector of the
Deployment and of the metrics Service. Never add a label that changes from
one upgrade to the next (a chart or app version): the selector of a
Deployment is immutable.
*/}}
{{- define "node-health-engine.selectorLabels" -}}
app.kubernetes.io/name: {{ include "node-health-engine.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Name of the ServiceAccount the manager runs as.
*/}}
{{- define "node-health-engine.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "node-health-engine.fullname" .) .Values.serviceAccount.name }}
{{- else }}
{{- default "default" .Values.serviceAccount.name }}
{{- end }}
{{- end }}

{{/*
Name of the container and Service port of the metrics endpoint: "https"
when the metrics are served securely, "http" otherwise. The ServiceMonitor
refers to it as well.
*/}}
{{- define "node-health-engine.metricsPortName" -}}
{{- ternary "https" "http" .Values.metrics.secure }}
{{- end }}

{{/*
Arguments of the manager, as a YAML sequence with one entry per line. Every
CLI flag that the chart exposes is passed here (see cmd/main.go).

The Deployment uses the result as the container args and to compute the
checksum/config annotation of the Pod.

Booleans are always passed with an explicit value (--flag=true or
--flag=false), so that a flag is never flipped by the default of the binary.
*/}}
{{- define "node-health-engine.managerArgs" -}}
- --health-probe-bind-address=:{{ .Values.healthProbePort }}
- --leader-elect={{ .Values.leaderElection.enabled }}
- --max-concurrent-runs={{ .Values.queue.maxConcurrentRuns }}
- --max-concurrent-per-node={{ .Values.queue.maxConcurrentPerNode }}
- --pod-start-timeout={{ .Values.queue.podStartTimeout }}
- --keep-failed-pods={{ .Values.queue.keepFailedPods }}
- --manual-runs-targets-only={{ .Values.queue.manualRunsTargetsOnly }}
- --nodetest-concurrency={{ .Values.concurrency.nodetest }}
- --checkrun-concurrency={{ .Values.concurrency.checkrun }}
- --nodehealth-concurrency={{ .Values.concurrency.nodehealth }}
{{- if .Values.metrics.enabled }}
- --metrics-bind-address=:{{ .Values.metrics.port }}
- --metrics-secure={{ .Values.metrics.secure }}
{{- else }}
- --metrics-bind-address=0
{{- end }}
{{- /* The certificate flags are rendered only when a path is set: a non-empty metrics.certPath is the switch. */}}
{{- with .Values.metrics.certPath }}
- --metrics-cert-path={{ . }}
- --metrics-cert-name={{ $.Values.metrics.certName }}
- --metrics-cert-key={{ $.Values.metrics.certKey }}
{{- end }}
- --enable-http2={{ .Values.metrics.enableHttp2 }}
{{- if .Values.pprof.enabled }}
- --pprof-bind-address=:{{ .Values.pprof.port }}
{{- end }}
- --zap-devel={{ .Values.logging.development }}
- --zap-log-level={{ .Values.logging.level }}
- --zap-time-encoding={{ .Values.logging.timeEncoding }}
{{- with .Values.extraArgs }}
{{ toYaml . | nindent 0 }}
{{- end }}
{{- end }}
