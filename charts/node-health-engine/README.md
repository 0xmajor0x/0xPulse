# node-health-engine Helm Chart

Installs the `node-health-engine` Kubernetes operator, its four CRDs (`Plugin`, `NodeTest`, `CheckRun`, `NodeHealth`), RBAC, metrics service, and optional Prometheus `ServiceMonitor`, Prometheus alerting rules (`PrometheusRule`) and `taints` plugin RBAC.

## Install

```sh
helm install node-health-engine ./charts/node-health-engine \
  --namespace node-health-engine-system \
  --create-namespace
```

The Pods of the release carry the labels `app.kubernetes.io/name=node-health-engine` and `app.kubernetes.io/instance=<release>`; the notes printed after an install select them by these labels.

## Key Values

| Key | Default | Description |
| --- | --- | --- |
| `image.repository` | `nodehealth-engine/manager` | Operator container image repository |
| `image.tag` | `dev` | Operator image tag |
| `replicaCount` | `1` | Controller manager replicas |
| `leaderElection.enabled` | `true` | Enable leader election |
| `queue.maxConcurrentRuns` | `20` | Global concurrent CheckRuns limit (`0` = unlimited) |
| `queue.maxConcurrentPerNode` | `2` | Per-node concurrent CheckRuns limit (`0` = unlimited) |
| `queue.podStartTimeout` | `30s` | Timeout waiting for plugin Pod container start |
| `queue.keepFailedPods` | `false` | Keep failed plugin Pods for debugging |
| `queue.manualRunsTargetsOnly` | `false` | End a manual `CheckRun` on a node its `NodeTest` does not target as `Error`/`NodeNotTargeted` (`--manual-runs-targets-only`) |
| `metrics.enabled` | `true` | Enable metrics endpoint & Service |
| `metrics.secure` | `true` | Serve metrics over HTTPS with authn/authz |
| `metrics.enableHttp2` | `false` | HTTP/2 on the metrics server (`--enable-http2`); off by default because of the HTTP/2 Rapid Reset and Stream Cancellation CVEs |
| `metrics.certPath` | `""` | Directory with a metrics server certificate to serve instead of the self-signed one (`--metrics-cert-path`); mount the files with `extraVolumes`/`extraVolumeMounts`. A non-empty path is the switch that also renders the two values below |
| `metrics.certName`, `metrics.certKey` | `tls.crt`, `tls.key` | File names inside `metrics.certPath` (`--metrics-cert-name`, `--metrics-cert-key`) |
| `logging.development` | `false` | `--zap-devel`: development mode (console encoder, `Debug`, stack traces from `Warn`); off keeps the production logger (JSON, `Info`, stack traces from `Error`) |
| `logging.level` | `info` | Log level (`--zap-log-level`): `debug`, `info`, `error`, `panic` or an integer > 0 |
| `logging.timeEncoding` | `rfc3339` | Log timestamp format (`--zap-time-encoding`); the `epoch` default of zap is unreadable |
| `metrics.serviceMonitor.enabled` | `false` | Create Prometheus Operator `ServiceMonitor` |
| `metrics.serviceMonitor.labels` | `{}` | Labels Prometheus selects ServiceMonitors by (e.g. `release: kube-prometheus-stack`) |
| `metrics.prometheusRule.enabled` | `false` | Create a Prometheus Operator `PrometheusRule` with the alerting rules of the engine |
| `metrics.prometheusRule.labels` | `{}` | Labels Prometheus selects rules by (e.g. `release: kube-prometheus-stack`) |
| `pprof.enabled` | `false` | Enable pprof debug server |
| `taintsPlugin.enabled` | `false` | Create `ServiceAccount` and `nodes get` RBAC for the `taints` plugin |

## Alerting rules

With `metrics.prometheusRule.enabled=true` the chart installs the alerting rules of the engine as a `PrometheusRule`: a node that is `Unhealthy` or `Degraded`, a high share of runs ending in `Error` or `TimedOut`, a queue backlog, slow runs, and metrics that stopped arriving. Prometheus loads only the rules that carry the labels of its `ruleSelector`, and scrapes only the ServiceMonitors of its `serviceMonitorSelector`, so set both:

```sh
helm upgrade --install node-health-engine ./charts/node-health-engine \
  --namespace node-health-engine-system --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set-json 'metrics.serviceMonitor.labels={"release":"kube-prometheus-stack"}' \
  --set-json 'metrics.prometheusRule.labels={"release":"kube-prometheus-stack"}'
```

The rules are the ones of `config/prometheus/alerts.yaml` (the kustomize deployment applies the same file); their expressions are listed in the [README](../../README.md#observability-and-prometheus-metrics).

## Uninstall

```sh
helm uninstall node-health-engine --namespace node-health-engine-system
```

Note: Helm does not delete CRDs automatically on uninstall. Any `nodehealth.io/*` labels or taints placed on nodes while tests are failing are automatically removed if you delete the `NodeTest`s (or set `spec.suspend: true` after recovery) before uninstalling the operator.
