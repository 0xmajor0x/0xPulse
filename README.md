# 0xPulse

**0xPulse** is a Kubernetes Operator built with Kubebuilder for checking the health of nodes. Checks here are plugins: ordinary OCI images that the engine runs as short-lived Pods right on the nodes under test. A plugin is described by the YAML resource `Plugin` and is plugged in at runtime - without rebuilding or restarting the controller. If a check can be expressed as "a container that prints one JSON line and exits", the engine takes care of everything else:

The project was formerly called `node-health-engine`; the API group `nodehealth.io`, the `NHE_*` environment variables and the `node_health_engine_*` metrics keep the old name on purpose.

- **scheduling** - cron (`robfig/cron/v3`), catch-up after downtime, `suspend`, manual runs;
- **queue** - a priority queue `Pending → Running` with limits per cluster, per node and per test;
- **evaluation** - expectations on metrics (`expect`), hysteresis (`failureThreshold` / `successThreshold`), history GC (`historyLimit`);
- **actions** - labels and taints on the node strictly under the `nodehealth.io/` prefix, rolled back on recovery, plus Kubernetes events;
- **aggregation** - a cluster-scoped `NodeHealth` for every node: `Healthy` / `Degraded` / `Unhealthy` / `Unknown` plus what kubelet reports about itself.

| Resource | shortName | Scope | Role |
|---|---|---|---|
| `Plugin` | `nhplug` | Namespaced | *How* to run the check: the image and settings of the Pod |
| `NodeTest` | `nhtest` | Namespaced | *What, where and when* to check: plugin, nodes, cron, thresholds, actions |
| `CheckRun` | `nhrun` | Namespaced | One run of a plugin on one node; the unit of the queue |
| `NodeHealth` | `nhnode` | Cluster | Node health summary; created by the engine, one per node |

All four belong to the `nodehealth` category; in commands the short names are more convenient: `kubectl get nhplug`, `kubectl get nhtest`, `kubectl get nhrun`, `kubectl get nhnode`.

Documentation: [Architecture](docs/architecture.md) | [Plugin contract](docs/plugin-contract.md) | [SRE runbook](docs/runbook.md) | [Dependencies](docs/dependencies.md) | [Helm chart](charts/0xpulse/README.md) | [Taints plugin](plugins/taints/README.md).

- [What it is](#what-it-is)
- [How it works](#how-it-works)
- [Key features](#key-features)
- [Quick start](#quick-start)
- [CRD reference](#crd-reference)
- [Scheduler](#scheduler)
- [Queue and concurrency](#queue-and-concurrency)
- [Thresholds and node actions](#thresholds-and-node-actions)
- [Built-in taints plugin](#built-in-taints-plugin)
- [Observability and Prometheus metrics](#observability-and-prometheus-metrics)
- [Writing your own plugin](#writing-your-own-plugin)
- [Supported Kubernetes versions](#supported-kubernetes-versions)
- [Releases](#releases)
- [Development and testing](#development-and-testing)

## What it is

`0xPulse` answers the question "are my nodes okay?" not with a static set of checks but with a **pipeline** to which you plug in the checks yourself:

1. **`Plugin`** says *how* the check looks: an OCI image, a command, resources, volumes, a ServiceAccount. A plugin can be anything - a Go binary on `pkg/sdk`, a shell script in `busybox`, Python, a `kubectl` wrapper. The engine recomputes the usage of a plugin in its status (`status.tests`) whenever the plugin changes and whenever a NodeTest that uses it is created, repointed or deleted.
2. **`NodeTest`** binds the plugin to nodes (`nodeSelector`, `excludeNodes`, `includeControlPlane`) and sets the schedule, the `params` parameters, the expectations on metrics `expect`, thresholds and actions.
3. In every cron slot the engine creates one **`CheckRun`** per target node. The `CheckRun` joins the queue and waits for a free slot, and the plugin Pod appears on the node.
4. The plugin receives its input through the environment variable `NHE_INPUT`, prints a JSON result to stdout and exits. The engine evaluates the run (`Succeeded` / `Failed` / `Error` / `TimedOut`) and records the verdict in the node's history.
5. Depending on the streak of consecutive failures and successes, the node becomes `failing` or recovers; the engine adds or removes the label/taint you defined and aggregates everything into **`NodeHealth`**.

The state of a node is not process memory but a function of the retained history of `CheckRun`s, so it survives an engine restart. Details are in [docs/architecture.md](docs/architecture.md).

## How it works

```text
+----------------------------+   +---------------------------------+
| Plugin  (nhplug)           |   | NodeTest  (nhtest)              |
|                            |   |                                 |
| how to run:                |   | what, where and when:           |
| image, resources,          |   | plugin + nodes + cron           |
| command, Pod RBAC          |   | + expect + thresholds + actions |
+----------------------------+   +---------------------------------+
               |                                  |
               +----------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| NodeTestReconciler                   controller "nodetest"   |
|                                                              |
| - target nodes: nodeSelector, excludeNodes,                  |
|   includeControlPlane                                        |
| - cron: slot, catch-up after downtime, suspend,              |
|   concurrencyPolicy                                          |
| - annotation nodehealth.io/trigger -> run                    |
|   on all target nodes                                        |
| - node status from the CheckRun history + GC (historyLimit)  |
+--------------------------------------------------------------+
                                |
                                | 1 CheckRun per node per slot
                                v
+--------------------------------------------------------------+
| CheckRun  (nhrun)                     phase = Pending        |
+--------------------------------------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| CheckRunReconciler                   controller "checkrun"   |
|                                                              |
| Queue + dispatcher:                                          |
| - order: priority (higher = earlier), then FIFO              |
| - limits: --max-concurrent-runs,                             |
|   --max-concurrent-per-node, maxConcurrentRuns               |
| - Pending -> Running; then the executor watches the Pod      |
+--------------------------------------------------------------+
                                |
                                | creates Pod nhe-<uid> on the target node
                                v
+--------------------------------------------------------------+
| Target node: plugin Pod, container "plugin"                  |
|                                                              |
| NHE_INPUT={"apiVersion":..., "node":..., "run":..., ...}     |
|   -> stdout: one JSON line {"status":"Pass|Fail", ...}       |
|   -> exit code 0                                             |
+--------------------------------------------------------------+
                                |
                                | Pod logs -> Judge(): exit code, Result, expect
                                v
+--------------------------------------------------------------+
| CheckRun.status:  Succeeded | Failed | Error | TimedOut      |
|                                                              |
| reason, message, result, expectations, exitCode, log         |
+--------------------------------------------------------------+
                                |
                                | replay of the node's finished runs (old -> new)
                                v
+--------------------------------------------------------------+
| NodeTest.status.nodes[]   verdict, failing, streaks, summary |
| NodeTest.status.summary    total / pass / fail / error       |
|                            / unknown / failing               |
+--------------------------------------------------------------+
                                |
                                v
+--------------------------------------------------------------+
| NodeHealthReconciler                 controller "nodehealth" |
|                                                              |
| all NodeTests targeting the node, + kubelet ->               |
| Healthy | Degraded | Unhealthy | Unknown                     |
+--------------------------------------------------------------+
               |                                |
               +--------------------------------+
               v                                v
| NodeHealth  (nhnode)       |   | Node: labels / taints       |
| cluster, one per node,     |   | only under the prefix       |
| name = node name           |   | nodehealth.io/              |
+----------------------------+   +-----------------------------+
```

## Key features

- **Four CRDs** - `Plugin` / `nhplug`, `NodeTest` / `nhtest`, `CheckRun` / `nhrun`, `NodeHealth` / `nhnode`: shortNames, the `nodehealth` category, `additionalPrinterColumns`, OpenAPI validation (enum, ranges, patterns) and CEL rules (`CheckRun.spec` is immutable; `excludeNodes` items are not empty).
- **Dynamic registration and hot update of plugins.** `Plugin` is an ordinary CR: create it, change the image or the command, and the very next dispatched `CheckRun` already runs the new way, without a controller restart. An image change is accompanied by the `PluginUpdated` event.
- **Polyglot contract.** A plugin needs only a container: the input is `NHE_INPUT`, the output is one JSON line on stdout, `exit 0`. The Go SDK in `pkg/sdk` removes the boilerplate; a shell example on `busybox` is in `config/samples/plugin-uptime.yaml`.
- **Priority queue.** `Pending → Running` under three limits: the global `--max-concurrent-runs` (default 20), per-node `--max-concurrent-per-node` (default 2), per-test `maxConcurrentRuns` (unlimited by default). `priority` (-100..100): higher goes first; on a tie, FIFO by creation time.
- **Cron scheduler** on `robfig/cron/v3`: 5 fields, descriptors (`@hourly`, `@every 1m`), the `CRON_TZ=...` prefix. Catch-up by bisection: after downtime one run is made for the most recent missed slot. `startingDeadlineSeconds`, `concurrencyPolicy` (`Forbid` / `Replace` / `Allow`), `suspend`, a manual run through a `CheckRun` and the `nodehealth.io/trigger` annotation.
- **Expectations and hysteresis.** `expect` compares the result metrics with thresholds (`Eq` / `Ne` / `Gt` / `Ge` / `Lt` / `Le`); `failureThreshold` / `successThreshold` set how many failures or successes in a row it takes for the node to count as `failing` or to recover; `historyLimit` bounds the retained history.
- **Automatic actions.** `actions.taint` and `actions.label` (keys strictly under `nodehealth.io/`) are added when the node becomes `failing` and removed on recovery; the transitions are accompanied by events.
- **`NodeHealth` aggregation.** One cluster-scoped object per node: `Healthy` / `Degraded` / `Unhealthy` / `Unknown`, the reason, per-test counters, the kubelet state (`ready`, `unschedulable`, the number of taints, non-standard conditions).
- **Observability.** 10 `node_health_engine_*` metrics, ServiceMonitor, pprof, structured logs.

## Quick start

### Requirements

- Docker, [kind](https://kind.sigs.k8s.io/), `kubectl`.
- Go 1.26+ (the language version in `go.mod` is `1.26.0`).
- Kubernetes 1.36-1.38: the three most recent minors upstream maintains; the matrix with the kind node images lives in `hack/k8s-versions.txt` (see [Supported Kubernetes versions](#supported-kubernetes-versions)). The CRDs use CEL validation (`x-kubernetes-validations`).
- Helm 3 - only for option C (the chart has `apiVersion: v2`).

What follows assumes the kind cluster `nhe` (1 control-plane and 2 workers from `hack/kind/cluster.yaml`; the nodes `nhe-control-plane`, `nhe-worker`, `nhe-worker2`). With minor adjustments options B and C also work for any other cluster - see [Another cluster](#another-cluster-not-kind).

### Option A: everything with make e2e

```sh
make e2e
```

This is `kind-up` → `kind-load` → `test-integration`:

1. `kind-up` creates the kind cluster `nhe` if it does not exist yet.
2. `kind-load` builds the three images - `0xpulse/manager:dev`, `0xpulse/plugin-taints:dev`, `0xpulse/plugin-params:dev` - pulls `busybox:1.36` when it is missing, and loads all of them into the kind nodes (`hack/kind-load.sh`). The images are built once, here.
3. `hack/e2e.sh` creates no cluster and reads its settings from the environment (`IMG`, `PLUGIN_TAINTS_IMG`, `PLUGIN_PARAMS_IMG`, `BUSYBOX_IMG`, `KIND_CLUSTER`, `INTEGRATION_NAMESPACE`, `SYSTEM_NAMESPACE`, `SKIP_BUILD`), never from arguments. It deploys on every invocation - `make install` and `make deploy`, a rollout restart (so that the mutable `:dev` tag picks up the loaded image), the rollout wait in `0xpulse-system` -, validates the rendered Helm chart (when `helm` is on the host) and every manifest of `examples/` and `config/samples/` against the API server (server-side dry run with strict field validation), prints the server version and starts the integration tests: `go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...` in the namespace `nhe-it`.

`make e2e` exports `SKIP_BUILD=true`: the script skips its build-and-load block only, because `kind-load` has just built the images and put them into the nodes. After a `make kind-load`, the suite alone is therefore:

```sh
SKIP_BUILD=true ./hack/e2e.sh KIND_CLUSTER=nhe
```

The CRDs and the manager are (re)deployed on every invocation, `SKIP_BUILD` or not. When the tests fail, `hack/e2e.sh` prints diagnostics: manager logs, Pods, `NodeTest`s, `CheckRun`s, `NodeHealth` objects and events.

After `make e2e` the engine is deployed but the samples are not (the tests create and delete their own objects in `nhe-it`). Apply the samples and look at the result:

```sh
kubectl apply -k config/samples
kubectl get nhtest -n node-health
kubectl get nhnode
```

### Option B: Kustomize

```sh
make kind-up kind-load deploy
kubectl -n 0xpulse-system rollout status deploy/0xpulse-controller-manager
kubectl apply -k config/samples
```

`make deploy` applies `config/default`: CRDs, RBAC, ServiceAccount, the Deployment `0xpulse-controller-manager` in the namespace `0xpulse-system`, a Service for the metrics. The default image is `0xpulse/manager:dev` (`IMG` in `Makefile`), the queue is `--max-concurrent-runs=20 --max-concurrent-per-node=2`, leader election is on (`--leader-elect`).

`config/samples` creates two `Plugin`s in the namespace `node-health` (`taints` in Go and `uptime` on `busybox:1.36`), RBAC for `taints`, and one `NodeTest` for each.

### Option C: Helm

```sh
make kind-up kind-load                     # the chart does not build images: load them into kind beforehand
kubectl create namespace node-health       # namespace of the samples (Plugin and NodeTest)
helm install 0xpulse ./charts/0xpulse \
  --namespace 0xpulse-system --create-namespace
kubectl -n 0xpulse-system rollout status deploy/0xpulse
kubectl apply -k config/samples
```

The chart installs the CRDs from `charts/0xpulse/crds/`, RBAC, the Deployment and a Service for the metrics; optionally a `ServiceMonitor`, a `PrometheusRule` with alerts (`metrics.prometheusRule.enabled`) and RBAC for the `taints` plugin. The release name `0xpulse` is the same as the chart name, so the resources are called `0xpulse`, `0xpulse-metrics-service`, `0xpulse-metrics-reader` and so on. With a different release name, `-0xpulse` is appended to it (example: `nhe` → `nhe-0xpulse`).

Useful values (`helm install ... --set key=value`):

| Key | Default | What it sets |
|---|---|---|
| `image.repository`, `image.tag` | `0xpulse/manager`, `dev` | Manager image |
| `replicaCount` | `1` | Replicas; more than one makes sense only with `leaderElection.enabled` (it is on by default) |
| `queue.maxConcurrentRuns` | `20` | `--max-concurrent-runs` |
| `queue.maxConcurrentPerNode` | `2` | `--max-concurrent-per-node` |
| `queue.podStartTimeout` | `30s` | `--pod-start-timeout` (Go duration: `30s`, `2m`) |
| `queue.keepFailedPods` | `false` | `--keep-failed-pods` |
| `queue.manualRunsTargetsOnly` | `false` | `--manual-runs-targets-only`: end a manual `CheckRun` on a node its `NodeTest` does not target as `Error`/`NodeNotTargeted`, and refuse a run that claims `Schedule` or `Trigger` without the shape the engine gives its own runs as `Error`/`NotEngineMade` ([Manual runs](#manual-runs)) |
| `concurrency.nodetest`, `concurrency.checkrun`, `concurrency.nodehealth` | `4`, `8`, `4` | `--nodetest-concurrency`, `--checkrun-concurrency`, `--nodehealth-concurrency` |
| `metrics.enabled`, `metrics.secure`, `metrics.port` | `true`, `true`, `8443` | Metrics endpoint: HTTPS with authn/authz or plain HTTP |
| `metrics.serviceMonitor.enabled` | `false` | `ServiceMonitor` for Prometheus Operator (needs the `monitoring.coreos.com` CRD) |
| `metrics.serviceMonitor.labels` | `{}` | Labels by which Prometheus selects the `ServiceMonitor` |
| `metrics.prometheusRule.enabled`, `metrics.prometheusRule.labels` | `false`, `{}` | `PrometheusRule` with the alerting rules of the engine (needs the `monitoring.coreos.com` CRD), and the labels by which Prometheus selects rules |
| `tolerations` | 3 entries | The manager stays on a node that goes NotReady for the usual 300 s, and tolerates every other `NoExecute` taint, so that its own taint actions cannot evict it |
| `pprof.enabled`, `pprof.port` | `false`, `6060` | pprof on every replica |
| `taintsPlugin.enabled` | `false` | ServiceAccount `plugin-taints`, a ClusterRole with `get` on `nodes` and a binding (the namespace comes from `taintsPlugin.namespace`, `node-health` by default) |
| `extraArgs` | `[]` | Extra manager flags; a flag set twice takes its value from the last occurrence |

The full list is in `charts/0xpulse/values.yaml`.

### Looking at the result

```sh
kubectl get nhplug -n node-health                              # Display, Image, Tests, Ready
kubectl get nhtest -n node-health                              # Schedule, Plugin, Nodes, Pass, Fail, Error, Active, Ready
kubectl get nhrun -n node-health --sort-by=.metadata.creationTimestamp
kubectl get nhrun -n node-health <name> -o yaml                # result, expectations, reason, log
kubectl get nhnode                                             # Health, Ready, Pass, Fail, Error, Tests
kubectl get nhnode -o wide                                     # + Taints, Reason
```

What to expect from the samples:

- `taints` (`*/5 * * * *`) - the kind workers have no taints and the control-plane taint is excluded through `params.ignoreKeys`, so `taints = 0` and the run is `Succeeded`.
- `uptime` (`@every 1m`) waits for `uptime_seconds > 3600`: in a freshly created cluster the run is `Failed` with the reason `ExpectationViolated` until the node has been up for an hour.

### Mini-scenario: failure, label, recovery

The `taints` sample has `failureThreshold: 2` and adds the label `nodehealth.io/unhealthy=taints`. Manual `CheckRun`s go into the node history on equal terms with scheduled runs, so the scenario does not need to be fitted to the schedule:

```sh
# 1. A "foreign" taint on the worker
kubectl taint node nhe-worker example.com/demo=yes:NoSchedule

# 2. Two manual runs of the taints test on this node: two Failed in a row - the node becomes failing
kubectl apply -n node-health -f - <<'EOF'
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-fail-1
spec:
  test: taints
  node: nhe-worker
---
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-fail-2
spec:
  test: taints
  node: nhe-worker
EOF
kubectl wait --for=jsonpath='{.status.phase}'=Failed nhrun/demo-fail-1 nhrun/demo-fail-2 -n node-health --timeout=3m

kubectl get node nhe-worker --show-labels | tr ',' '\n' | grep nodehealth.io
#   nodehealth.io/unhealthy=taints
kubectl get nhnode nhe-worker

# 3. Remove the taint and run again: one Succeeded removes the label (successThreshold: 1)
kubectl taint node nhe-worker example.com/demo:NoSchedule-
kubectl apply -n node-health -f - <<'EOF'
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: demo-ok-1
spec:
  test: taints
  node: nhe-worker
EOF
kubectl wait --for=jsonpath='{.status.phase}'=Succeeded nhrun/demo-ok-1 -n node-health --timeout=3m
kubectl get nhnode nhe-worker
```

Manual run names are unique and `spec` is immutable: to repeat, create a new `CheckRun` with a different name.

### Ready-made examples

`examples/` contains self-contained manifests (each creates the namespace `node-health` on its own): `kubectl apply -f examples/<file>.yaml`.

| File | What it shows |
|---|---|
| `examples/manual-probe.yaml` | A manual `CheckRun` on one node and the trigger annotation on all target nodes |
| `examples/taint-recovery-actions.yaml` | Thresholds 3/2, `actions.taint` + `actions.label` rolled back on recovery; the test's own taint is excluded through `ignoreKeys` |
| `examples/priority-queue.yaml` | `priority`, `maxConcurrentRuns`, `concurrencyPolicy: Forbid` and `Replace` |
| `examples/shell-custom-plugin.yaml` | A shell plugin in `busybox` with its own `securityContext` and resources; one plugin, two check policies |
| `examples/multi-schedule-timezones.yaml` | `CRON_TZ=`, `@every`, `@hourly`, `startingDeadlineSeconds`, `historyLimit`, node selection |

The examples partly overlap in names with `config/samples` (for example, the `Plugin`/`NodeTest` `taints` and the `Plugin` `uptime` in the same namespace): apply either the samples or the examples, or rename the objects.

### Another cluster (not kind)

```sh
make docker-build docker-push IMG=<registry>/0xpulse:<tag>
make docker-build-plugins && docker push 0xpulse/plugin-taints:dev
make deploy IMG=<registry>/0xpulse:<tag>
```

In `config/samples/plugin-taints.yaml` set your own plugin image (or `PLUGIN_TAINTS_IMG` at build time), then `kubectl apply -k config/samples`. For a single-file installation: `make build-installer IMG=...` puts the CRDs and the Deployment into `dist/install.yaml`.

### Uninstall

```sh
kubectl delete -k config/samples
# Helm:
helm uninstall 0xpulse --namespace 0xpulse-system
# Kustomize:
make undeploy && make uninstall
make kind-down        # delete the kind cluster entirely
```

Helm does not delete the CRDs - if needed: `kubectl delete crd plugins.nodehealth.io nodetests.nodehealth.io checkruns.nodehealth.io nodehealths.nodehealth.io`.

**Important:** while the engine is running, it removes its own `nodehealth.io/*` labels and taints itself as soon as the node stops being `failing` or the `NodeTest` that declared the action is deleted. Without the engine they stay on the nodes. Therefore, before uninstalling the operator, delete the `NodeTest`s with `spec.actions` (or clear `spec.actions`) and make sure no `nodehealth.io/*` is left on the nodes.

## CRD reference

Group `nodehealth.io`, version `v1alpha1`. All four have the `status` subresource; the `spec` field of `CheckRun` is immutable (CEL).

### Plugin

Namespaced, shortName `nhplug`. Columns: `Display`, `Image`, `Tests`, `Ready`, `Age`.

| Field | Type / limits | Default | Description |
|---|---|---|---|
| `spec.displayName` | string, ≤128 | - | Short name. |
| `spec.description` | string, ≤4096 | - | What the plugin checks. |
| `spec.pod.image` | string, 1-512, **required** | - | OCI image of the plugin. |
| `spec.pod.command` | []string, ≤32 | image entrypoint | Overrides the entrypoint. |
| `spec.pod.args` | []string, ≤64 | image args | Overrides the arguments. |
| `spec.pod.env` | []EnvVar, ≤64 | - | Extra environment variables. The engine adds the `NHE_*` variables after them, so they cannot be overridden from here. |
| `spec.pod.resources` | ResourceRequirements | requests `10m`/`16Mi`, limits `1`/`256Mi` | The defaults are applied only when `requests` or `limits` are not set. |
| `spec.pod.securityContext` | SecurityContext | `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault` | Applied as a whole, only when the field is empty. |
| `spec.pod.serviceAccountName` | string, 1-253 | default ServiceAccount of the namespace | ServiceAccount the Pod runs as. |
| `spec.pod.automountServiceAccountToken` | *bool | `true` if `serviceAccountName` is set, otherwise `false` | Whether to mount the token into the Pod. |
| `spec.pod.tolerations` | []Toleration, ≤32 | `operator: Exists` (all taints) | If empty, the engine adds a toleration for everything - checks reach tainted nodes too. |
| `spec.pod.hostNetwork` | bool | `false` | The node's network. |
| `spec.pod.priorityClassName` | string, 1-253 | - | PriorityClass of the Pod. |
| `spec.pod.volumes`, `spec.pod.volumeMounts` | ≤32 each | - | For example hostPath for `/proc`. |
| `spec.pod.imagePullSecrets` | ≤16 | - | Secrets for pulling the image. |
| `spec.outputs[]` | ≤128 | - | Declaration of outputs: `name` (1-128, required), `kind` (`metric` \| `detail`, `metric` by default), `unit` (≤32), `description` (≤1024). The `Expectations` condition of a NodeTest counts only outputs of kind `metric` (or empty, the default) as declared metrics; an output declared as `detail` never satisfies an expectation. |

`status`: `observedGeneration`, `image` (the image the controller saw last), `tests` (how many `NodeTest`s in the same namespace use the plugin; recomputed when the plugin changes and when one of them is created, repointed or deleted), `conditions` (`Ready`, reason `Accepted`).

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: Plugin
metadata:
  name: taints
  namespace: node-health
spec:
  displayName: Taints
  description: Counts the taints of a node and reports them as metrics.
  pod:
    image: 0xpulse/plugin-taints:dev
    # The plugin reads the Node through the API: it needs a ServiceAccount with RBAC
    # (config/samples/rbac-plugin-taints.yaml) and a token for it.
    serviceAccountName: plugin-taints
    automountServiceAccountToken: true
  outputs:
    - name: taints
      description: Number of taints after applying the ignore filters.
    - name: taints_total
      description: Number of taints on the node before filtering.
    - name: taints_no_schedule
      description: Counted taints with effect NoSchedule.
    - name: taints_no_execute
      description: Counted taints with effect NoExecute.
    - name: taints_prefer_no_schedule
      description: Counted taints with effect PreferNoSchedule.
```

### NodeTest

Namespaced, shortName `nhtest`. Columns: `Schedule`, `Plugin`, `Nodes`, `Pass`, `Fail`, `Error`, `Active`, `Ready`, `Age`.

| Field | Type / limits | Default | Description |
|---|---|---|---|
| `spec.plugin` | string, 1-253, **required** | - | Name of the `Plugin` in the same namespace. |
| `spec.params` | object (arbitrary keys); the `NHE_INPUT` built from them (params plus run, node and deadline metadata) must stay within `engine.MaxParamsBytes`, 64 KiB as JSON | - | Plugin parameters, passed as is (`params` in `NHE_INPUT`). Params whose Input exceeds the limit end every run of the test as `Error`/`InvalidParams` at dispatch; params just under 64 KiB can be refused when the metadata pushes the Input over it. |
| `spec.nodeSelector` | map, ≤32 keys | - | Node selection by labels. Empty - all nodes. A value of `""` selects the nodes that carry the label, as in Kubernetes. |
| `spec.excludeNodes` | []string, ≤128, 1-253 | - | Names of the nodes that the test ignores even when the selector matches. |
| `spec.includeControlPlane` | *bool | `true` | Whether to run the test on control-plane nodes. |
| `spec.schedule` | string, 1-256, **required** | - | Cron: 5 fields, a descriptor or `@every`. |
| `spec.deferFirstRun` | bool | `false` | Do not run right after creation; wait for the first cron slot. |
| `spec.suspend` | bool | `false` | Do not schedule new runs; active ones are left alone. |
| `spec.startingDeadlineSeconds` | *int64, 0-86400 | `0` | For how many seconds after the slot a missed run can still start. `0` - no limit. |
| `spec.concurrencyPolicy` | `Allow` \| `Forbid` \| `Replace` | `Forbid` | What to do if the node already has an active run of this test. An empty value behaves as `Forbid` in the engine too, for a `NodeTest` that reaches it through a client that applies no defaulting. |
| `spec.maxConcurrentRuns` | *int32, 0-10000 | `0` (no limit) | How many runs of the test may be `Running` at the same time. |
| `spec.priority` | *int32, -100..100 | `0` | Priority in the queue: higher goes first. |
| `spec.timeoutSeconds` | *int32, 1-3600 | `60` | Limit of one run: the plugin Pod is killed `timeoutSeconds` after start, and a run that has not finished within `timeoutSeconds` + 15 s after dispatch gets `TimedOut`. |
| `spec.expect[]` | ≤32 | - | `metric` (1-128, pattern `^[a-zA-Z_][a-zA-Z0-9_.-]*$`), `op` (`Eq` \| `Ne` \| `Gt` \| `Ge` \| `Lt` \| `Le`), `value` (a number). All required. |
| `spec.failureThreshold` | *int32, 1-100 | `1` | How many Failed in a row it takes for the node to become `failing`. |
| `spec.successThreshold` | *int32, 1-100 | `1` | How many Succeeded in a row it takes for a `failing` node to recover. |
| `spec.actions.taint` | `key` (1-63, pattern `^nodehealth\.io/…`), `value` (1-63), `effect` (`NoSchedule` \| `NoExecute` \| `PreferNoSchedule`) | value `<namespace>.<NodeTest name>`, effect `NoSchedule` | Taint that is put on the `failing` node. |
| `spec.actions.label` | `key` (1-63, the same pattern), `value` (1-63) | value `failing` | Label that is put on the `failing` node. |
| `spec.actions.disableEvents` | bool | `false` | Do not emit the `NodeCheckFailed`, `NodeRecovered` and `Triggered` events of this test. |
| `spec.historyLimit` | *int32, 1-1000 | `10` | How many finished `CheckRun`s to keep per node; `max(historyLimit, failureThreshold + successThreshold − 1)` is retained in fact - see "Hysteresis". |

The `value` of a taint and of a label must match the pattern of a valid label value (`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`): otherwise the API server rejects the object, and if it did get into the cluster anyway, the engine skips the action so as not to "freeze" the `NodeHealth` updates of that node.

`status`: `observedGeneration`, `observedPluginResourceVersion` (the `resourceVersion` of the `Plugin` the controller read last; once it equals the `resourceVersion` of the `Plugin`, every `CheckRun` created from then on runs that version or a later one, so wait for it after changing a `Plugin`; empty until a `Plugin` was seen, and a missing `Plugin` leaves the last value), `active` (the number of `Pending` and `Running` runs), `lastScheduleTime`, `nextScheduleTime` (empty while the test is suspended or the schedule is invalid), `lastTrigger`, `summary` (`total`, `pass`, `fail`, `error`, `unknown`, `failing`), `nodes[]`, `nodesListed` (how many entries `nodes[]` holds), `nodesOmitted` (how many target nodes have no entry, because the count cap or the byte budget left them out) and `conditions`.

Each element of `status.nodes[]`: `name`, `verdict` (`Pass` / `Fail` / `Error`, empty - there were no runs yet), `failing`, `consecutiveFailures`, `consecutiveSuccesses`, `since` (when the current verdict streak began), `lastRunTime`, `lastRun`, `reason`, `summary`, `metrics` (the values of the latest run).

On a large cluster a NodeTest keeps `nodes[]` at 1000 entries and at 1 MiB of JSON, whichever is reached first - the failing nodes first, then the rest by name. The size of an entry is its JSON: about 220 bytes with a short summary and no metrics, about 19 KB at the worst case of a 512-byte summary and 128 metric names of 128 bytes, so a metric-heavy plugin is cut by size long before the count cap. Without the budget the status write failed with `Request entity too large` - an error, not a conflict - and the status never moved again; `summary` still counts every target, `nodesListed` and `nodesOmitted` say how the list is cut. The report is only a report: the `NodeHealth` of every node carries every test that targets it, listed or not, derived from the finished runs of the node; a node without an entry reads its runs from its `CheckRun`s (label `nodehealth.io/node=<name>`).

After a change to a `Plugin`, wait for `observedPluginResourceVersion` to equal the `resourceVersion` the `Plugin` has at that moment, not the one the update returned: right after a change of the spec the Plugin controller writes the status of the `Plugin`, which moves its `resourceVersion` on.

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeTest
metadata:
  name: taints
  namespace: node-health
spec:
  plugin: taints
  schedule: "*/5 * * * *"
  params:
    # the control-plane taint is expected and is not counted
    ignoreKeys:
      - node-role.kubernetes.io/control-plane
  expect:
    - metric: taints
      op: Le
      value: 0
  failureThreshold: 2
  successThreshold: 1
  actions:
    label:
      key: nodehealth.io/unhealthy
      value: taints
```

Example `status` after two failures in a row (`failureThreshold: 2`), the values are arbitrary:

```yaml
status:
  observedGeneration: 1
  observedPluginResourceVersion: "4821"
  lastScheduleTime: "2026-12-19T18:00:00Z"
  nextScheduleTime: "2026-12-19T18:05:00Z"
  summary:
    total: 3
    pass: 2
    fail: 1
    failing: 1
  nodes:
    - name: nhe-worker
      verdict: Fail
      failing: true
      consecutiveFailures: 2
      since: "2026-12-19T17:55:04Z"
      lastRunTime: "2026-12-19T18:00:05Z"
      lastRun: taints.nhe-worker.1797703200
      reason: ExpectationViolated
      summary: node nhe-worker has 1 taint(s)
      metrics:
        taints: 1
        taints_total: 1
        taints_no_schedule: 1
        taints_no_execute: 0
        taints_prefer_no_schedule: 0
  conditions:
    - type: Ready
      status: "True"
      observedGeneration: 1
      lastTransitionTime: "2026-12-19T17:40:00Z"
      reason: Ready
      message: runs are scheduled
    - type: Expectations
      status: "True"
      observedGeneration: 1
      lastTransitionTime: "2026-12-19T17:40:00Z"
      reason: MetricsDeclared
      message: every expectation uses a declared metric
```

### CheckRun

Namespaced, shortName `nhrun`. Columns: `Test`, `Node`, `Phase`, `Summary`, `Age`; `-o wide` adds `Priority`, `Reason`, `Wait`, `Duration`.

| Field | Type | Default | Description |
|---|---|---|---|
| `spec.test` | string, 1-253, **required** | - | Name of the `NodeTest` in the same namespace. |
| `spec.node` | string, 1-253, **required** | - | Name of the node. It does not have to be a target of the `NodeTest`: a manual `CheckRun` is a way to check any node on demand. With the flag `--manual-runs-targets-only` a manual `CheckRun` on a node that is not a target ends as `Error`/`NodeNotTargeted`. |
| `spec.trigger` | `Schedule` \| `Trigger` \| `Manual` | `Manual` | How the run came to be. An empty value behaves as `Manual` in the engine too: it is judged by the manual-run checks of dispatch and lands in the metrics, the Pod label and `NHE_TRIGGER` as `Manual`. |
| `spec.scheduledTime` | time | - | Cron slot the run belongs to; filled only for scheduled runs (`trigger: Schedule`). |

`spec` is immutable (CEL rule `self == oldSelf`).

`status`: `phase`, `plugin`, `image`, `priority`, `startedTime`, `finishedTime`, `queueDuration`, `duration`, `attempts` (how many Pods were created; grows after restarts), `exitCode`, `reason`, `message`, `result` (`status`, `summary`, `metrics` - at most 128 keys, `details[]`), `expectations[]` (`metric`, `op`, `value`, `actual`, `satisfied`), `log` (the output log tail, only on unsuccessful runs).

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: CheckRun
metadata:
  name: taints-once
spec:
  test: taints
  node: nhe-worker
```

Example `status` of a run that ended `Failed` (the plugin reported `Pass`, but `expect` did not hold):

```yaml
status:
  phase: Failed
  plugin: taints
  image: 0xpulse/plugin-taints:dev
  priority: 0
  startedTime: "2026-12-19T18:00:01Z"
  finishedTime: "2026-12-19T18:00:05Z"
  queueDuration: 1s
  duration: 4s
  attempts: 1
  exitCode: 0
  reason: ExpectationViolated
  message: 'expected taints Le 0, got 1'
  result:
    status: Pass
    summary: node nhe-worker has 1 taint(s)
    metrics:
      taints: 1
      taints_total: 1
      taints_no_schedule: 1
      taints_no_execute: 0
      taints_prefer_no_schedule: 0
    details:
      - name: example.com/demo
        value: NoSchedule
        severity: warning
        message: "yes"
  expectations:
    - metric: taints
      op: Le
      value: 0
      actual: 1
      satisfied: false
  log: '{"status":"Pass","summary":"node nhe-worker has 1 taint(s)","metrics":{...}}'
```

### NodeHealth

Cluster-scoped, shortName `nhnode`. Columns: `Health`, `Ready`, `Pass`, `Fail`, `Error`, `Tests`, `Age`; `-o wide` adds `Taints`, `Reason`.

`spec` is empty (reserved); the whole object is written by the engine: one per node, named after the node, with an owner reference to the `Node` (it goes away together with the node). A `NodeHealth` appears for every node of the cluster, even if no test targets it (`Unknown` / `NoTests`).

`status`:

| Field | Description |
|---|---|
| `health` | `Healthy` \| `Degraded` \| `Unhealthy` \| `Unknown` |
| `reason`, `message` | Reason and explanation, for example `FailingTests`, `NodeNotReady`. |
| `kubelet` | `ready`, `unschedulable`, `taints` (the number of taints on the node), `conditions[]` (`Name=Status` of all the conditions that are not normal). |
| `tests` | The number of `NodeTest`s targeting the node. |
| `passing` | Of those, the tests whose latest verdict is `Pass` and for which the node is not `failing`. |
| `errored` | Of those, the tests whose latest verdict is `Error` and for which the node is not `failing`. |
| `failing` | Of those, the tests for which the node is `failing` (`failureThreshold` reached). While a recovery is in progress (`failing: true`, latest run `Pass`), the test is counted here, not in `passing`. |
| `checks[]` | The targeted tests, failing first, then by `namespace` and `name`: `namespace`, `name`, `verdict`, `failing`, `since`, `lastRunTime`, `summary`, `metrics`. Capped at 1000 entries and at 1 MiB of marshaled checks; `checksListed` says how many entries the list holds, `checksOmitted` how many targeted tests have no entry. `tests`, `passing`, `errored`, `failing` and `lastEvaluatedTime` always cover the full set. |
| `lastEvaluatedTime` | Time of the latest finished run among the tests of the node. |
| `conditions` | Reserved; the engine does not fill it. |

Example (the values are arbitrary):

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeHealth
metadata:
  name: nhe-worker
  labels:
    nodehealth.io/managed: "true"
    nodehealth.io/node: nhe-worker
  ownerReferences:
    - apiVersion: v1
      kind: Node
      name: nhe-worker
      uid: 6d0f4c1a-0000-4000-8000-000000000000
spec: {}
status:
  health: Degraded
  reason: FailingTests
  message: 1 passing, 1 failing, 0 erroring of 2 tests
  kubelet:
    ready: true
    taints: 1
  tests: 2
  passing: 1
  failing: 1
  lastEvaluatedTime: "2026-12-19T18:00:05Z"
  checks:
    - namespace: node-health
      name: taints
      verdict: Fail
      failing: true
      since: "2026-12-19T17:55:04Z"
      lastRunTime: "2026-12-19T18:00:05Z"
      summary: node nhe-worker has 1 taint(s)
      metrics:
        taints: 1
        taints_total: 1
        taints_no_schedule: 1
        taints_no_execute: 0
        taints_prefer_no_schedule: 0
    - namespace: node-health
      name: uptime
      verdict: Pass
      since: "2026-12-19T17:40:03Z"
      lastRunTime: "2026-12-19T18:00:03Z"
      summary: node is up for 9876.52 s
      metrics:
        uptime_seconds: 9876.52
```

Fields with zero values (`unschedulable: false`, `errored: 0`, `failing: false`, empty `conditions`) do not get into the object - they have `omitempty`.

### Labels and annotations

| Key | Where | Value |
|---|---|---|
| `nodehealth.io/managed` | `CheckRun` (those created by the scheduler), plugin Pod, `NodeHealth` | `true` |
| `nodehealth.io/test` | `CheckRun`, plugin Pod | Name of the `NodeTest` |
| `nodehealth.io/node` | `CheckRun`, plugin Pod, `NodeHealth` | Node name |
| `nodehealth.io/plugin` | plugin Pod | Name of the `Plugin` |
| `nodehealth.io/check-run` | plugin Pod | Name of the `CheckRun` |
| `nodehealth.io/trigger` (label) | plugin Pod | `Schedule` / `Trigger` / `Manual` |
| `app.kubernetes.io/managed-by` | plugin Pod | `0xpulse` |
| `nodehealth.io/trigger` (annotation) | `NodeTest` | Nonce for an ad-hoc run; a new value ≠ `status.lastTrigger` starts the test. At most 128 bytes (`engine.MaxTriggerNonceBytes`, counted in bytes); a longer value is refused |

The label value is validated as a label value (≤63 characters, valid characters). On the plugin Pod a label with an invalid value is not added at all, while on a `CheckRun` and a `NodeHealth` such a label stays with an empty value.

### Conditions

| Object | Condition | `True` when | `False`, reason |
|---|---|---|---|
| `NodeTest` | `Ready` | runs are scheduled | `InvalidSchedule` (the schedule did not parse), `InvalidTrigger` (the `nodehealth.io/trigger` nonce is longer than 128 bytes), `PluginNotFound`, `NoTargetNodes` |
| `NodeTest` | `Expectations` | every expectation uses a declared metric | `UndeclaredMetric` (`expect` names a metric that is absent from the plugin's `spec.outputs` or is declared there as `detail`; checked only if the plugin declares `outputs`) |
| `Plugin` | `Ready` | reason `Accepted` - the plugin can be used by NodeTests | never set to `False` |
| `NodeHealth` | - | the `conditions` field is reserved, the engine does not fill it | - |

`Ready=False` on a `NodeTest` is a diagnostic signal, not a lock: with `PluginNotFound` runs are still created and fail at dispatch with `PluginNotFound` (`Error`), with `NoTargetNodes` there is nothing to create, and with `InvalidSchedule` the schedule does not work. With `InvalidTrigger` only the trigger is refused: no run is created for the oversized nonce, `status.lastTrigger` stays as it was, and the test keeps scheduling its slots.

### Events

| Object | Reason | Type | When |
|---|---|---|---|
| `CheckRun` | = `status.reason` | Warning | Any unsuccessful final phase (`Failed`, `Error`, `TimedOut`); message = `status.message`. |
| `NodeTest` | `NodeCheckFailed` | Warning | The node became `failing`. |
| `NodeTest` | `NodeRecovered` | Normal | A `failing` node stopped being `failing`. |
| `NodeTest` | `Triggered` | Normal | The `nodehealth.io/trigger` annotation fired. |
| `NodeTest` | `TriggerRejected` | Warning | The `nodehealth.io/trigger` annotation is longer than 128 bytes; nothing was created and `status.lastTrigger` stays as it was. The event repeats on every reconcile until the annotation is changed. Suppressed by `spec.actions.disableEvents` like `Triggered`. |
| `NodeHealth` | `NodeHealthy` | Normal | `status.health` became `Healthy`. |
| `NodeHealth` | `NodeDegraded`, `NodeUnhealthy`, `NodeUnknown` | Warning | `status.health` became the corresponding value. The event is emitted only on a health *change*, not on the first evaluation. |
| `NodeHealth` | `InvalidAction` | Warning | A test action was skipped because of an invalid label/taint value; the event repeats on every reconcile until the cause is fixed. |
| `Plugin` | `PluginUpdated` | Normal | `spec.pod.image` changed; the next `CheckRun` runs with the new image. |

`spec.actions.disableEvents: true` on a `NodeTest` suppresses `NodeCheckFailed`, `NodeRecovered`, `Triggered` and `TriggerRejected` of that test. It does not turn off the Warning for an unsuccessful `CheckRun`.

The transition events only cover the nodes the status lists: a test with `nodesOmitted` above zero records no `NodeCheckFailed` and no `NodeRecovered` for the nodes it leaves out, in neither direction - their state shows in `status.summary` and in the `NodeHealth` of the node. The same holds for a target that joins while nodes are omitted: it is reported only once the status has room for it again.

### Reasons

`status.reason` of a finished `CheckRun`:

| Reason | Phase | What happened |
|---|---|---|
| `CheckFailed` | `Failed` | The plugin itself returned `status: Fail`. |
| `ExpectationViolated` | `Failed` | The plugin returned `Pass`, but `expect` did not hold. |
| `MetricMissing` | `Error` | `expect` names a metric that is absent from the plugin result. |
| `PluginExited` | `Error` | The container exited with a non-zero code (see `status.exitCode`). |
| `InvalidOutput` | `Error` | The output has no JSON line with `status: Pass` or `Fail`. |
| `LogsUnavailable` | `Error` | The Pod output could not be read. |
| `OOMKilled` | `Error` | The container was killed for exceeding the memory limit. |
| `DeadlineExceeded` | `TimedOut` | The plugin did not fit into `timeoutSeconds`. |
| `PodStuck` | `Error` | The container did not start within `--pod-start-timeout`. |
| `PodLost` | `Error` | The plugin Pod disappeared; the limit of re-creations (3 Pods per run) is exhausted. |
| `PodFailed` | `Error` | The Pod ended unsuccessfully without ever starting the container (for example, eviction). |
| `PodRejected` | `Error` | The API server rejected the Pod creation (`Invalid`, `Forbidden`, `BadRequest`): Pod Security Admission, quota, an invalid spec. |
| `TestNotFound` | `Error` | The `NodeTest` from `spec.test` is deleted. |
| `PluginNotFound` | `Error` | The `Plugin` the test refers to does not exist. |
| `InvalidParams` | `Error` | `spec.params` could not be parsed as an object, or the `NHE_INPUT` built from them is larger than `engine.MaxParamsBytes` (64 KiB) and no container could carry it as one environment variable: the limit bounds the whole Input (run, node and deadline metadata included), so params just under 64 KiB can still be refused. |
| `NodeNotTargeted` | `Error` | Only with `--manual-runs-targets-only`: a manual `CheckRun` names a node its `NodeTest` does not target (`excludeNodes`, a control-plane node while `includeControlPlane` is `false`, a `nodeSelector` miss) or a node the engine does not know. |
| `NotEngineMade` | `Error` | Only with `--manual-runs-targets-only`: the run claims `spec.trigger: Schedule` or `Trigger` but is not shaped like one the engine makes - a scheduled run without the name `<test>.<node>.<slot unix>` from its `spec.scheduledTime`, a trigger run without the name `<test>.<node>.trg-<hash nonce>` for its `nodehealth.io/trigger` annotation, or a trigger run whose nonce is longer than 128 bytes, which the engine refuses and fires no run of. It takes no capacity and gets no Pod. |
| `ImagePullBackOff`, `InvalidImageName`, `ErrImageNeverPull`, `CreateContainerConfigError`, `CreateContainerError` | `Error` | The container is in one of these waiting states: they do not resolve on their own, so the run fails immediately instead of waiting for the timeout. |

`TestNotFound`, `NodeNotTargeted`, `NotEngineMade`, `PluginNotFound` and `InvalidParams` (a parse failure and an `NHE_INPUT` over `engine.MaxParamsBytes` alike) are detected at dispatch - in these cases no Pod is created at all (the two target reasons only with `--manual-runs-targets-only`). `InvalidOutput` also occurs when the plugin returned more than 128 metrics or a metric name longer than 128 characters. Longer text is cut instead of rejected: `summary` to 512 bytes, `details` to the first 32 entries with every text field cut at 256 bytes. The explanation of the reasons and what to do is in [docs/runbook.md](docs/runbook.md).

## Scheduler

### Schedule

`spec.schedule` is parsed by the `ParseStandard` function from `robfig/cron/v3`:

- 5 fields - `minute hour day_of_month month day_of_week`, for example `*/5 * * * *` (there is no seconds field);
- descriptors: `@yearly` (also `@annually`), `@monthly`, `@weekly`, `@daily` (also `@midnight`), `@hourly`;
- `@every <duration>` - for example `@every 1m`, `@every 1h30m`: the interval after the previous slot, not tied to the wall clock; after downtime the catch-up is made immediately and the grid starts counting anew;
- time zone prefix: `CRON_TZ=Europe/Moscow */5 * * * *` (the parser also accepts `TZ=`). The zone is the text between `=` and the first space, and the expression follows the space: a prefix without a zone, without the space or without the expression behind it (`CRON_TZ=Europe/Moscow`, `TZ=UTC`, `CRON_TZ=`), or with a tab instead of the space, is rejected before it reaches the parser. Without the prefix the local zone of the manager process is used, so it is better to set the zone explicitly.

An unparsable schedule does not break the test silently: `Ready=False` with reason `InvalidSchedule`, `status.nextScheduleTime` is empty, scheduled runs are not created (the trigger annotation still works). The same goes for an expression that parses but has no occurrence in the five years after now, such as `0 0 31 2 *`: without the check such a test would be looked at again every second. A malformed prefix is such an error too, and `ParseSchedule` never panics: a panic of the parser itself is turned into the same `InvalidSchedule` condition.

### First run

- A new test runs immediately on the first reconcile if `spec.deferFirstRun: false` (the default). If a schedule slot has already passed since the creation - that slot becomes the first run, so as not to disturb the phase.
- `spec.deferFirstRun: true` - wait for the first cron slot after the creation.

### Catch-up after downtime

A missed slot is detected from `status.lastScheduleTime`, not from an in-memory timer, so engine downtime (a restart, `suspend`, no leader) does not lose the schedule. The `MissedSlot` function looks for the **latest** slot in the interval `(lastScheduleTime, now]` by bisecting over whole seconds - about `log2(downtime duration)` calls to `Next` instead of one per missed slot. The result: after an hour of downtime with `* * * * *` **one** run is created - for the most recent slot.

`spec.startingDeadlineSeconds` limits how old a missed slot may be: the window narrows to `(max(lastScheduleTime, now − startingDeadlineSeconds), now]`, and if there is no slot in it, the run is skipped until the next one. Example: `*/5 * * * *`, `startingDeadlineSeconds: 120`, the engine was down from 12:00 to 12:43 - at startup the 12:40 slot is already older than 120 seconds and is skipped; the next run is at 12:45. For `@every` the deadline must be at least the interval: the interval for `@every` counts from the window boundary, and with a smaller deadline no slot ever arrives. `status.nextScheduleTime` always points to a future slot.

### concurrencyPolicy

Applies when the node already has an active (`Pending` or `Running`) run of *this* test - including one created manually:

| Value | Behavior |
|---|---|
| `Forbid` (default) | The new run for this node is skipped. |
| `Replace` | The active run is deleted, a new one is created. |
| `Allow` | One more run is created. |

A trigger annotation that fires in the same reconcile that schedules a cron slot is judged against the run of that slot: `Forbid` skips the trigger (the nonce is consumed anyway), `Replace` deletes the run of the slot, `Allow` creates both.

### suspend

`spec.suspend: true` stops scheduling: no new cron runs are created, `status.nextScheduleTime` is empty. Active runs continue, the node status and the actions do not change, and the trigger annotation still works. After it is lifted, one catch-up is made for the most recent missed slot (within `startingDeadlineSeconds`).

### Manual runs

**`CheckRun`** - a targeted run of the plugin on any node:

```sh
kubectl apply -n node-health -f config/samples/checkrun-manual.yaml
```

The file has no namespace - specify the one where the `NodeTest` from `spec.test` lives, otherwise the run ends with `Error`/`TestNotFound`. You choose the name, `spec.trigger` is `Manual` by default, `spec` is immutable.

**Annotation `nodehealth.io/trigger`** - an ad-hoc run of the test on all target nodes at once:

```sh
kubectl annotate nhtest <name> -n <namespace> nodehealth.io/trigger=<nonce> --overwrite
```

The value is a nonce: every new value (≠ `status.lastTrigger`) creates one `CheckRun` per node with the deterministic name `<test>.<node>.trg-<hash nonce>`, so reprocessing the same value adds nothing. The nonce is a value that has to be new, not long: it is capped at 128 bytes (`engine.MaxTriggerNonceBytes`, counted in bytes, so multibyte values count by their UTF-8 encoding). A longer value is refused before anything is created: no run, `status.lastTrigger` stays as it was, the test keeps scheduling its slots, `Ready=False` with reason `InvalidTrigger` names the byte count, and a `TriggerRejected` event records the refusal - it repeats on every reconcile until the annotation is changed, and is not sent when `spec.actions.disableEvents` is on. A caveat with `concurrencyPolicy: Forbid` (the default): on a node where the previous run of the test is still active the trigger is skipped, although the nonce value is already considered processed - wait for the previous run to finish or use a manual `CheckRun` on the specific node.

Run names are always deterministic: the scheduled run of a slot is called `<test>.<node>.<slot unix time>` (for example `taints.nhe-worker.1797703200`), so a repeated reconcile of the same slot runs into `AlreadyExists` and duplicates nothing. The parts of the name are reduced to DNS labels (lowercase, letters, digits, hyphens), and if something was lost on the way, a hash suffix is added to the name, so `Node_1` and `Node-1` do not collide.

What is important to know about manual `CheckRun`s:

- at creation it has no owner reference; the engine makes the `NodeTest` its owner when it dispatches the run, and repeats the write while the run is active if it failed, so the run is deleted together with the test. A run that ended with `Error`/`TestNotFound` is never the history of a `NodeTest` created later under the same name, and that test never adopts it - the engine never counts it and never deletes it, so delete it yourself. A run that `--manual-runs-targets-only` refuses gets the same owner, right after the refusal. Without an owner stays the run whose test was deleted before dispatch (it ends with `Error`/`TestNotFound`) - delete such runs yourself;
- by default the engine does not check that the node is a target of the test: a manual `CheckRun` runs the plugin on any node, the control plane included. The right to create `checkruns` in a namespace is therefore the right to run every `Plugin` of that namespace on every node - hand out `config/rbac/checkrun_editor_role.yaml` accordingly;
- `--manual-runs-targets-only` (default `false`) changes that: a manual `CheckRun` on a node the test does not target ends as `Error`/`NodeNotTargeted` when the engine dispatches it, before any Pod is created. A node is not a target when it is listed in `excludeNodes`, when it is a control-plane node and `includeControlPlane` is `false`, or when its labels do not match `nodeSelector`; a node the engine does not know is not a target either. A run that claims `spec.trigger: Schedule` or `Trigger` is refused as `Error`/`NotEngineMade` unless it is shaped like one the engine makes: the scheduled run of a slot carries the name `<test>.<node>.<slot unix>` and its `spec.scheduledTime`, and the run of a trigger carries the name `<test>.<node>.trg-<hash nonce>` with the nonce stamped on it as the `nodehealth.io/trigger` annotation - the engine stamps it on every trigger run it creates. A run that is already `Running` is left to finish. After an upgrade from a manager that did not stamp the nonce, a trigger run that is still `Pending` is refused while it waits: it carries no nonce, so the new manager does not recognize it as its own. The cap of the nonce is an upgrade of the same kind: a trigger run that is still `Pending` from a manager without the cap and carries a nonce longer than 128 bytes is refused as `Error`/`NotEngineMade` after the upgrade, because `NameOfEngineRun` no longer counts it as a run of the engine; without the flag it runs as before. Helm: `--set queue.manualRunsTargetsOnly=true`;
- the flag is not a security boundary: the identity check compares names, slots and the nonce, and a `CheckRun` created by hand may carry all three - the names follow from the spec, and the nonce is there to read on the `NodeTest`. Whoever must not run a `Plugin` on a given node must not get the right to create `checkruns`; for rules of your own use a validating admission policy;
- the result takes part in the node history on equal terms with scheduled runs - it affects `verdict`, streaks and `failing` if the node is a target of the test;
- it is counted in `status.active` and with `concurrencyPolicy: Forbid` blocks the scheduled runs of this test on the same node (and with `Replace` it will be replaced);
- as long as the test exists, finished manual runs are deleted by the GC like all the others.

## Queue and concurrency

### CheckRun phases

`Pending → Running → Succeeded | Failed | Error | TimedOut`

| Phase | Active | Final | Node verdict | How it comes about |
|---|---|---|---|---|
| `Pending` (empty `status.phase` counts as `Pending`) | yes | no | - | Created, waiting for a free slot in the budget. |
| `Running` | yes | no | - | Dispatched: `startedTime`, `queueDuration`, `priority`, `plugin`, `image` are recorded; the plugin Pod is being created or is already running. |
| `Succeeded` | no | yes | `Pass` | The plugin returned `Pass`, and all `expect` held. |
| `Failed` | no | yes | `Fail` | `CheckFailed` or `ExpectationViolated`. |
| `Error` | no | yes | `Error` | The run could not be executed or evaluated. |
| `TimedOut` | no | yes | `Error` | `DeadlineExceeded`. |

Final phases do not change. Active runs (without `deletionTimestamp`) occupy the budget and are counted in the `status.active` of the test. After dispatch a run goes through: creating the Pod `nhe-<uid>` on the node → reading the log of the `plugin` container (up to 1 MiB) → evaluation (`Judge`) → writing the status → deleting the Pod. For unsuccessful runs the output log tail (4096 bytes) is saved in `status.log`.

### Order and limits

The dispatcher is part of `CheckRunReconciler`. It runs on every reconcile of a waiting (`Pending`) run - every 2 s while that run waits in the queue - and right after another run finishes:

1. Counts the runs that are already `Running` and fills the budget with them.
2. Collects the `Pending` runs; those whose `NodeTest` is deleted get `Error`/`TestNotFound` right away, and with `--manual-runs-targets-only` so do runs the engine did not shape: manual runs on a node the test does not target (`Error`/`NodeNotTargeted`) and runs that claim `Schedule` or `Trigger` without the name of a slot or the nonce of a trigger (`Error`/`NotEngineMade`). Sorts the candidates: `priority` descending → `metadata.creationTimestamp` ascending (FIFO) → namespace → name.
3. Walks the list and starts those for which all three conditions hold:

```text
global == 0         || running_total   < global        (--max-concurrent-runs)
perNode == 0        || running_on_node < perNode       (--max-concurrent-per-node)
maxConcurrent == 0  || running_of_test < maxConcurrent (spec.maxConcurrentRuns NodeTest)
```

A run that does not fit into the budget is simply skipped in this pass; the candidates after it (including those with a lower priority) are started if there is room for them. Dispatcher passes are serialized (a mutex), and the runs dispatched by this process are counted in the budget even if the controller cache has not seen their `Running` yet - so parallel reconciles do not exceed the limits. `Pending` runs with a missing `Plugin` or unparsable `params` get their final phase `Error` right there, before the Pod is created.

At most one pass runs per 500 ms, whatever the number of waiting runs asks for passes: a reconcile that arrives inside this cooldown returns at once with the rest of it (plus a fixed per-run offset of up to 2 s, so the waiting runs do not all come back at once), takes no list and admits nothing; the next pass then runs and refills a freed slot. A run whose pass ran without room for it still comes back on the normal 2 s tick. A pass that just finished is followed by the next one at once if it was slow, and not earlier than 500 ms later if it was fast. The passes are counted in `node_health_engine_dispatch_passes_total` and timed in `node_health_engine_dispatch_duration_seconds`, so the bound is visible: about two passes a second per manager.

The queue is exactly the set of `Pending` runs: `kubectl get nhrun -A` or the metric `node_health_engine_check_runs_active{phase="Pending"}`.

### Manager flags

The manager logs JSON at `Info` with stack traces from `Error` (the production settings of controller-runtime's zap logger, the default of the binary). `--zap-devel` switches to the console encoder at `Debug` with stack traces from `Warn`.

| Flag | Default | What it sets |
|---|---|---|
| `--max-concurrent-runs` | `20` | Global limit on `Running` runs. `0` - no limit. |
| `--max-concurrent-per-node` | `2` | Limit on `Running` runs per node. `0` - no limit. |
| `--pod-start-timeout` | `30s` | How long the plugin Pod may be starting; longer - `Error`/`PodStuck`. |
| `--keep-failed-pods` | `false` | Do not delete the Pods of unsuccessful runs (for debugging); they are deleted together with the `CheckRun`. |
| `--manual-runs-targets-only` | `false` | End a manual `CheckRun` on a node its `NodeTest` does not target as `Error`/`NodeNotTargeted` instead of running the plugin there, and refuse a run that claims `Schedule` or `Trigger` without the shape the engine gives its own runs as `Error`/`NotEngineMade` ([Manual runs](#manual-runs)). |
| `--nodetest-concurrency` | `4` | How many `NodeTest`s are processed in parallel. |
| `--checkrun-concurrency` | `8` | How many `CheckRun`s are processed in parallel. |
| `--nodehealth-concurrency` | `4` | How many `NodeHealth`s are processed in parallel. |
| `--metrics-bind-address` | `0` | Metrics address: `:8443` (HTTPS), `:8080` (HTTP) or `0` - off. |
| `--metrics-secure` | `true` | Serve the metrics over HTTPS with authn/authz (TokenReview + SubjectAccessReview). |
| `--metrics-cert-path`, `--metrics-cert-name`, `--metrics-cert-key` | `""`, `tls.crt`, `tls.key` | Directory and file names of the metrics certificate. |
| `--health-probe-bind-address` | `:8081` | Address of `/healthz` and `/readyz`. |
| `--pprof-bind-address` | `""` | pprof address; empty - off. |
| `--leader-elect` | `false` | Leader election (ID `b0f3540e.nodehealth.io`). |
| `--enable-http2` | `false` | HTTP/2 on the metrics server. |
| `--zap-devel` | `false` | Development mode: console encoder, `Debug`, stack traces from `Warn`. Off is production: JSON, `Info`, stack traces from `Error`. |
| `--zap-log-level`, `--zap-time-encoding` | unset | Log level (`debug`, `info`, `error`, `panic` or a number) and timestamp format (`epoch`, `iso8601`, `rfc3339`, ...); unset keeps the zap defaults. |
| `--zap-encoder`, `--zap-stacktrace-level` | unset | Encoder (`json` or `console`) and the level stack traces start at; unset follows `--zap-devel`. |

## Thresholds and node actions

### Hysteresis

The node state for a test (`status.nodes[]`) is recomputed by replaying the retained history of finished runs, from old to new:

| Latest run | `verdict` | `consecutiveFailures` | `consecutiveSuccesses` | `failing` |
|---|---|---|---|---|
| `Succeeded` | `Pass` | reset to 0 | +1 | reset once `successThreshold` is reached |
| `Failed` | `Fail` | +1 | reset to 0 | set once `failureThreshold` is reached |
| `Error`, `TimedOut` | `Error` | unchanged | unchanged | unchanged |

An error says nothing about the node: it changes `verdict` but not the streaks and not the `failing` flag. So that trimming the history cannot "cure" a node that is still `failing`, `max(historyLimit, failureThreshold + successThreshold − 1)` finished runs are retained per node. In `status.summary`, `fail` is the number of nodes with the latest verdict `Fail`, and `failing` is the number of nodes that have reached the threshold.

### Actions

```yaml
spec:
  failureThreshold: 3
  successThreshold: 2
  actions:
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule      # NoSchedule (default) | NoExecute | PreferNoSchedule
    label:
      key: nodehealth.io/unhealthy
```

Rules:

- The label and taint key must start with `nodehealth.io/` (pattern in the CRD); the API server rejects an object with another prefix.
- The default taint value is `<namespace>.<NodeTest>` (longer than 63 characters - shortened with a hash suffix), the default label value is `failing`.
- The actions stay applied while the node is `failing` for at least one test that declared them. As soon as `failing` goes down or the test (or its `spec.actions`) is deleted - the engine removes its own actions on the next reconcile.
- The engine owns the **whole prefix** `nodehealth.io/` on nodes: it leaves taints and labels with other prefixes alone, but also deletes any `nodehealth.io/*` that is not part of the plan of the failing tests. A manually added `nodehealth.io/*` does not survive a reconcile, and a manually removed taint comes back while the test is `failing`.
- Tests that declared a taint with the same `key` and `effect` collapse into one taint, and tests that declared a label with the same `key` into one label. The winner is the action of the lexically first `namespace/name` among the failing tests: the reconcile sorts the tests by namespace and name before the plan is built, so the value on the node - and the order of the `InvalidAction` events for skipped actions - is the same on every reconcile and on every replica.
- `suspend` does not remove the actions: it stops only new runs; the `failing` status holds until the next successful run.

**Trap: the `taints` plugin together with `actions.taint`.** The plugin counts all the taints of the node, including the ones added by the engine. If a test with `actions.taint` uses this plugin, then as soon as the node becomes `failing`, the engine adds the taint - the next run counts it, the test fails again, and the node can no longer recover. Add the action key to `params.ignoreKeys`:

```yaml
spec:
  plugin: taints
  schedule: "*/5 * * * *"
  params:
    ignoreKeys:
      - node-role.kubernetes.io/control-plane
      - nodehealth.io/unhealthy       # the key from actions.taint: do not count our own taint
  expect:
    - metric: taints
      op: Le
      value: 0
  failureThreshold: 2
  actions:
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule
```

`ignoreWellKnown` does not help here: it excludes only the `node.kubernetes.io/` prefix.

## Built-in taints plugin

[`plugins/taints`](plugins/taints/README.md) is a Go plugin on `pkg/sdk` that counts the taints of the node it runs on (it reads the `Node` object through the API). The plugin only reports; whether that many taints is acceptable is decided by the `NodeTest` - with the `maxTaints` parameter or with an expectation on the `taints` metric.

**Parameters (`spec.params`):**

| Parameter | Type | Default | Description |
|---|---|---|---|
| `ignoreKeys` | `[]string` | `[]` | Taint keys that are not counted. |
| `ignoreWellKnown` | `bool` | `false` | Skip the taints of Kubernetes itself (key prefix `node.kubernetes.io/`). |
| `countEffects` | `[]string` | `[]` | Count only these effects: `NoSchedule`, `NoExecute`, `PreferNoSchedule`. Empty - all. |
| `maxTaints` | `int` | not set | `Fail` if the counted taints are more than this number. Not set - report only (`Pass`). |

An unknown parameter key, a negative `maxTaints` or an unknown effect in `countEffects` is an error, and the run ends with `Error`: a typo does not go unnoticed.

**Result metrics:**

| Metric | Meaning |
|---|---|
| `taints` | Taints after all the filters. |
| `taints_total` | All the taints of the node before the filters. |
| `taints_no_schedule` | Counted taints with the `NoSchedule` effect. |
| `taints_no_execute` | Counted taints with the `NoExecute` effect. |
| `taints_prefer_no_schedule` | Counted taints with the `PreferNoSchedule` effect. |

Every counted taint gets into `details[]`: `name` is the key, `value` is the effect, `message` is the taint value, `severity` is `error` for `NoExecute`, `warning` for `NoSchedule`, `info` for `PreferNoSchedule`.

**RBAC.** The plugin needs `get` on `nodes`: `spec.pod.serviceAccountName` and `automountServiceAccountToken: true` are set in the `Plugin`, and the ServiceAccount is bound to a ClusterRole. Ready-made manifests are in `config/samples/rbac-plugin-taints.yaml` (or `--set taintsPlugin.enabled=true` in Helm).

**Local run** (outside the cluster - through `--kubeconfig`):

```sh
go run ./plugins/taints --node <node-name> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
make build-plugins                                   # bin/plugin-taints
make docker-build-plugins                            # 0xpulse/plugin-taints:dev
```

## Observability and Prometheus metrics

### Metrics

All the engine's own metrics have the prefix `node_health_engine_` and are registered in the controller-runtime registry, next to the standard `controller_runtime_*`, `go_*` and `process_*`.

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `node_health_engine_check_runs_total` | Counter | `namespace`, `test`, `node`, `trigger`, `phase`, `reason` | Runs that reached a final phase, the ones refused at dispatch included. `trigger`: `Schedule` / `Trigger` / `Manual`; `phase`: `Succeeded` / `Failed` / `Error` / `TimedOut`; `reason`: why the run ended, empty for `Succeeded`. Series of a deleted test or node are removed. |
| `node_health_engine_check_run_duration_seconds` | Histogram | `namespace`, `test`, `node` | Time from dispatch to the final phase. Series of a deleted test or node are removed. |
| `node_health_engine_check_run_queue_seconds` | Histogram | `namespace`, `test` | Time in the queue before dispatch. Stale series are removed when the `NodeTest` is deleted. |
| `node_health_engine_check_runs_active` | Gauge | `phase` | How many `Pending` and `Running` runs there are; exact within one watch interval (2 s) after a run finished. |
| `node_health_engine_node_verdict` | Gauge | `namespace`, `test`, `node`, `verdict`, `failing` | `1` for each (test, node) pair. `verdict`: `Pass` / `Fail` / `Error` / `None` (no finished run); `failing`: `true` / `false`. Series of a deleted test or node are removed. |
| `node_health_engine_plugin_metric` | Gauge | `namespace`, `test`, `node`, `plugin`, `metric` | Metrics from the result of the latest run (`metric` is a key from `result.metrics`). Stale series are removed when the `NodeTest` or the node is deleted. |
| `node_health_engine_node_health` | Gauge | `node`, `health` | `1` for every node; `health`: `Healthy` / `Degraded` / `Unhealthy` / `Unknown`. Series of deleted nodes are removed. |
| `node_health_engine_dispatch_capacity` | Gauge | `limit` | Effective dispatcher limits: `limit="global"`, `limit="per_node"`; `0` - no limit. |
| `node_health_engine_dispatch_passes_total` | Counter | - | Dispatcher passes that ran. The cooldown of the dispatcher keeps this at about two a second per manager, whatever waits in the queue. |
| `node_health_engine_dispatch_duration_seconds` | Histogram | - | How long one dispatcher pass took, from the cooldown check to the last admission. |

A counter of a test that is deleted and created again under the same name starts at zero: the label names the test object, not the name.

Histograms: `_bucket`, `_sum`, `_count`. Buckets of `check_run_duration_seconds`: `0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300`; `check_run_queue_seconds`: `0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300`; `dispatch_duration_seconds`: `0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10`.

### PromQL

```promql
# Nodes by health state
count by (health) (node_health_engine_node_health)

# Nodes that are neither Healthy nor Unknown
node_health_engine_node_health{health=~"Unhealthy|Degraded"}

# Nodes in the failing state for each test (failureThreshold reached)
count by (namespace, test) (node_health_engine_node_verdict{failing="true"})

# Queue: snapshot at the start of the latest dispatcher pass.
# A real backlog is when there are both waiting runs and runs already going:
node_health_engine_check_runs_active{phase="Pending"} > 0
  and on (job, instance) node_health_engine_check_runs_active{phase="Running"} > 0
node_health_engine_check_runs_active{phase="Running"}

# p95 queue wait time per test
histogram_quantile(0.95, sum by (le, namespace, test) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# p95 run duration per test
histogram_quantile(0.95, sum by (le, namespace, test) (rate(node_health_engine_check_run_duration_seconds_bucket[5m])))

# Share of unsuccessful runs per test
sum by (namespace, test) (rate(node_health_engine_check_runs_total{phase!="Succeeded"}[15m]))
  / sum by (namespace, test) (rate(node_health_engine_check_runs_total[15m]))

# What the plugin reports: the number of taints on each node
node_health_engine_plugin_metric{plugin="taints", metric="taints"}

# Effective dispatcher limits
node_health_engine_dispatch_capacity
```

Alert examples:

```promql
# A node is unhealthy
node_health_engine_node_health{health="Unhealthy"} == 1

# The queue is not being drained
node_health_engine_check_runs_active{phase="Pending"} > 0
  and on (job, instance) node_health_engine_check_runs_active{phase="Running"} > 0

# The engine or the metrics scraping is silent
absent(node_health_engine_dispatch_capacity)
```

Ready-made rules are in `config/prometheus/alerts.yaml` (a `PrometheusRule` with the alerts `NodeHealthUnhealthy`, `NodeHealthDegraded`, `NodeCheckRunHighErrorRate`, `NodeCheckQueueBacklog`, `NodeCheckRunSlow`, `NodeHealthEngineMetricsAbsent`): `kubectl apply -f config/prometheus/alerts.yaml`; Prometheus must select the rule by namespace and labels.

### Access to the metrics

In the Kustomize deployment and in the Helm chart the metrics are served over HTTPS on `:8443` with authn/authz by default (in the binary itself the default of `--metrics-bind-address` is `0`, that is, off): the requester must be bound to the ClusterRole `…-metrics-reader` (`GET` on the nonResourceURL `/metrics`). For a manual check (Kustomize deployment):

```sh
# Bind the manager ServiceAccount to the right for /metrics (once)
kubectl create clusterrolebinding nhe-metrics-reader \
  --clusterrole=0xpulse-metrics-reader \
  --serviceaccount=0xpulse-system:0xpulse-controller-manager

kubectl -n 0xpulse-system port-forward svc/0xpulse-controller-manager-metrics-service 8443:8443 &
TOKEN=$(kubectl -n 0xpulse-system create token 0xpulse-controller-manager)
curl -sk -H "Authorization: Bearer $TOKEN" https://localhost:8443/metrics | grep node_health_engine_
```

If the response is 403 - retry in a few seconds: the RBAC binding is not applied instantly. In Helm the ClusterRole is called `<fullname>-metrics-reader`; for development the metrics can be opened without protection: `--set metrics.secure=false` (then `curl -s http://localhost:8443/metrics`).

### ServiceMonitor

- **Helm:** `--set metrics.serviceMonitor.enabled=true` and the labels by which your Prometheus selects ServiceMonitors, for example `--set metrics.serviceMonitor.labels.release=kube-prometheus-stack`. The interval is `metrics.serviceMonitor.interval` (`30s`). The `monitoring.coreos.com` CRD is required. With `metrics.secure: true` Prometheus sends the token of its own ServiceAccount - bind it to `<fullname>-metrics-reader`.
- **Kustomize:** uncomment `- ../prometheus` in `config/default/kustomization.yaml` - the ServiceMonitor `0xpulse-controller-manager-metrics-monitor` (`config/prometheus/monitor.yaml`) and the `PrometheusRule` `0xpulse-alerts` with the same alerts (`config/prometheus/alerts.yaml`) are added.

### pprof and logs

```sh
# pprof: enabled with the flag --pprof-bind-address=:6060 (Helm: --set pprof.enabled=true)
kubectl -n 0xpulse-system port-forward deploy/0xpulse-controller-manager 6060:6060
go tool pprof http://localhost:6060/debug/pprof/profile

# Manager logs (the manager container)
kubectl -n 0xpulse-system logs deploy/0xpulse-controller-manager -c manager -f

# Output log tail of the plugin for an unsuccessful run
kubectl get nhrun <name> -n <namespace> -o jsonpath='{.status.log}'
```

pprof (`/debug/pprof/`) works on every replica, not only on the leader, and has no authentication - enable it only for debugging. To see the full plugin log, start the manager with `--keep-failed-pods`: the Pods of unsuccessful runs stay in place, `kubectl logs -n <namespace> <pod> -c plugin`.

## Writing your own plugin

The full description of the contract is in [docs/plugin-contract.md](docs/plugin-contract.md). In short: the engine starts a Pod with the plugin image on the node, passes the input through the environment variable `NHE_INPUT` (plus `NHE_NODE`, `NHE_RUN`, `NHE_TEST`, `NHE_PLUGIN`, `NHE_TRIGGER`), reads the container output and takes the **last** stdout line that is a JSON object with `status: Pass` or `Fail`. Exit code `0` - the result is accepted (even if it is `Fail`); any other - `Error`. Write everything that is not the result to stderr. A step-by-step walkthrough that takes a Go plugin from zero to its first CheckRun - the check function, the unit test, the Dockerfile, the manifests, local and in-cluster runs - is in [docs/writing-a-go-plugin.md](docs/writing-a-go-plugin.md).

### In Go with pkg/sdk

```go
package main

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/0xmajor0x/0xPulse/pkg/sdk"
)

func main() {
	sdk.Main(check) // reads NHE_INPUT, prints Result to stdout, exits with code 0
}

func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	p := struct {
		MinUptimeSeconds float64 `json:"minUptimeSeconds"`
	}{MinUptimeSeconds: 3600} // default values
	if err := in.DecodeParams(&p); err != nil {
		return nil, err // unknown key in params -> error -> Error
	}
	raw, err := os.ReadFile("/host/proc/uptime")
	if err != nil {
		return nil, err // any error -> Error
	}
	uptime, err := strconv.ParseFloat(strings.Fields(string(raw))[0], 64)
	if err != nil {
		return nil, err
	}
	metrics := map[string]float64{"uptime_seconds": uptime}
	if uptime < p.MinUptimeSeconds {
		return sdk.Failf("node %s is up for only %.0f s", in.Node, uptime).WithMetrics(metrics), nil
	}
	return sdk.Passf("node %s is up for %.0f s", in.Node, uptime).WithMetrics(metrics), nil
}
```

The build is the same as for `plugins/taints`: a static binary on the host, a distroless image without a toolchain.

```sh
CGO_ENABLED=0 go build -trimpath -o uptime .
docker build -t example.com/nhe-plugin-uptime:v1 .
```

```dockerfile
FROM gcr.io/distroless/static-debian12:nonroot
COPY --chmod=0555 uptime /uptime
USER 65532:65532
ENTRYPOINT ["/uptime"]
```

### In anything: a shell script in busybox

A plugin does not have to be in Go. `config/samples/plugin-uptime.yaml` is a shell snippet that reads the node uptime through a hostPath:

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: Plugin
metadata:
  name: uptime
spec:
  displayName: Uptime
  description: Reports how long the node has been up, read from the node's /proc.
  pod:
    image: busybox:1.36
    command: ["sh", "-c"]
    args:
      - |
        set -eu
        UPTIME=$(cut -d' ' -f1 /host/proc/uptime)
        echo "{\"status\":\"Pass\",\"summary\":\"node is up for ${UPTIME} s\",\"metrics\":{\"uptime_seconds\":${UPTIME}}}"
    volumes:
      - name: proc
        hostPath:
          path: /proc
    volumeMounts:
      - name: proc
        mountPath: /host/proc
        readOnly: true
  outputs:
    - name: uptime_seconds
      description: Seconds since the node booted.
```

### The NodeTest for the plugin

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: NodeTest
metadata:
  name: uptime
spec:
  plugin: uptime
  schedule: "@every 1m"
  params:
    minUptimeSeconds: 3600
  expect:
    - metric: uptime_seconds
      op: Gt
      value: 3600
  historyLimit: 5
```

The plugin Pod gets the engine defaults: `restartPolicy: Never`, `activeDeadlineSeconds` = the `timeoutSeconds` of the test, requests `10m`/`16Mi` and limits `1`/`256Mi`, the security context `allowPrivilegeEscalation: false` + drop `ALL` + seccomp `RuntimeDefault`, a toleration for all taints. The ServiceAccount token is mounted only if the plugin needs the API.

A Go plugin is run locally with the SDK flags (`--node`, `--params` or `--params-file`, `--kubeconfig`); the result is printed to stdout as one JSON line with exit code `0`, and any check error gives code `2`:

```sh
go run ./plugins/taints --node <node-name> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
```

The example above reads `/host/proc/uptime` - that path exists only inside the Pod (a hostPath volume), so locally it exits with code `2` as expected; to debug such plugins locally, make the path configurable or read the node through the API as `plugins/taints` does.

## Supported Kubernetes versions

Upstream Kubernetes maintains the three most recent minor releases ([version skew policy](https://kubernetes.io/docs/releases/version-skew-policy/)); the engine supports the same three, and the integration suite runs on every one of them. The list lives in `hack/k8s-versions.txt`, one line per minor, oldest first (`<minor> <kind node image>`); as of 2026-12-20 (upstream stable `v1.38.0`):

```text
1.36 kindest/node:v1.36.4
1.37 kindest/node:v1.37.0
1.38 gcr.io/k8s-staging-kind/node:v1.38.0
```

The manager knows the same list: it reads the version of the API server once at startup and logs it (`Kubernetes server version`, with the minors of the list), and warns in the same log when the server runs a minor outside the range (`is outside the supported minors`); the list is a statement of support, not a gate, so the manager keeps running.

`kindest/node` has no image for 1.38 yet: the file lists the staging image that kind `main` declares as its default since commit `e0225587` (`gcr.io/k8s-staging-kind/node:v1.38.0`). Every leg of CI runs the same kind binary, the release v0.33.0: it created a Ready three-node cluster from that staging image (server `v1.38.0`) when this matrix was set up, so no kind built from `main` is needed until a kind release ships a `kindest/node` image for 1.38.

Where it is tested: the e2e workflow (`.github/workflows/test-e2e.yml`) reads the file and runs one `Run on kind (<minor>)` job per minor - cluster, images, deploy and the full integration suite - on every pull request and every push to `main`; the log of each leg carries the server version (`hack/e2e.sh` prints `==> Kubernetes <gitVersion> on cluster <name>` before the suite). Locally, one minor is chosen with `make e2e KIND_NODE_IMAGE=<image>` (or `make kind-up KIND_NODE_IMAGE=<image>` for a cluster you keep); `hack/k8s-versions.sh image <minor>` prints the image of a minor, `hack/k8s-versions.sh minors` the minors.

How the list is kept current: the scheduled workflow `k8s-matrix-drift.yml` (daily at 03:17 UTC, and on `workflow_dispatch`) resolves the stable version from `https://dl.k8s.io/release/stable.txt`, derives the three minors upstream supports, and checks that every listed image still resolves in its registry (a staging image is not an immutable release). When the minors differ from the file, or an image no longer resolves, it opens - or updates with a comment - the issue `Kubernetes support matrix is behind upstream` holding both lists, every missing image with its minor, and the fix. The workflow never fails: the issue is the signal.

## Releases

A push of a tag `v*` runs the release workflow (`.github/workflows/release.yml`): the manager and the two plugin images are built for `linux/amd64` and `linux/arm64` and pushed to `ghcr.io/0xmajor0x/0xpulse/` (`manager`, `plugin-taints`, `plugin-params`), the Helm chart is packaged with the version of the tag and pushed to `oci://ghcr.io/0xmajor0x/charts/0xpulse`, and a **draft** GitHub release is created with the chart archive, the Kustomize install manifest (`install-kustomize.yaml`, `config/default` rendered with the released manager image) and an SPDX SBOM per image attached; every image also carries build provenance in the registry. The notes of the draft come from `hack/release-notes.sh` - the merge titles since the previous tag - and the workflow never publishes and never commits to the repository: the owner reads the draft and publishes it.

A plain `v<major>.<minor>.<patch>` tag moves `latest` and the floating tags (`v0.1`, `v0`) to its images; a tag with a pre-release suffix (`v0.1.0-test`) gets its exact tag only. A pull request that touches the files the workflow reads, or a manual dispatch (`dry_run` defaults to true), runs the same pipeline without pushing anything: the image archives, their SBOMs, the chart, the manifest and the notes go into artifacts. How a release is cut, what the dry run proves, and the two things only the owner can do (the visibility of the new packages, deleting the versions of test releases) are in [docs/releasing.md](docs/releasing.md).

## Development and testing

Before you change anything, read [CONTRIBUTING.md](CONTRIBUTING.md): how a defect is reported, how a change is proposed, and where the rules of the project live.

### Environment

- Go 1.26+ (`go.mod`: `go 1.26.0`, toolchain `go1.27.5`); CI installs Go from `go.mod`.
- **golangci-lint v2.16.0** - the version is pinned in the `Makefile` (`GOLANGCI_LINT_VERSION ?= v2.16.0`) and in `.custom-gcl.yml`; on the first run `make lint` downloads it to `bin/` and rebuilds it as a custom build with the `logcheck` plugin, which checks logging calls against the Kubernetes logging conventions. The set of linters is `.golangci.yml`.
- Docker, kind and kubectl - for e2e. `helm` is optional: without it the rendered chart is not validated by the e2e script and the Helm scenario of the suite skips itself.

### Commands

| Command | What it does |
|---|---|
| `make help` | The list of all targets. |
| `make build` | `manifests generate fmt vet`, then `bin/manager` (`CGO_ENABLED=0`). |
| `make build-plugins` | `fmt vet`, then the plugin binaries `bin/plugin-taints` and `bin/plugin-params`. |
| `make test` | `manifests generate fmt vet`, then the unit tests with a coverage profile (`cover.out`) - it rewrites the generated files, so on a shared tree run `go test ./...` directly. |
| `make fmt`, `make vet` | `go fmt` and `go vet` over the tree. |
| `make lint`, `make lint-fix`, `make lint-config` | golangci-lint: check, fix, check the configuration. |
| `make e2e` | `kind-up kind-load test-integration`: cluster (created when missing), images, deploy, integration tests. |
| `make test-integration` | `hack/e2e.sh` against the ready kind cluster named by `KIND_CLUSTER`; deploys the engine first. |
| `make kind-up`, `make kind-down` | Create / delete the kind cluster of `hack/kind/cluster.yaml` (`KIND_NODE_IMAGE` picks the node image). |
| `make kind-load` | Build the images, pull `busybox` when it is missing, load all of them into every node of the cluster. |
| `make docker-build`, `make docker-push`, `make docker-build-plugins` | Manager and plugin images. |
| `make deploy`, `make undeploy`, `make install`, `make uninstall` | Kustomize deploy and removal; CRDs only. |
| `make build-installer` | One `dist/install.yaml` with the CRDs and the Deployment. |
| `make run` | Run the manager from the host against the current kubeconfig. |
| `make manifests`, `make generate` | CRDs and RBAC from the markers; DeepCopy. |
| `make verify-generated` | Compare every generated file with what the markers produce: CRDs, RBAC, deepcopy, and their copies under `charts/`. CI runs it on every pull request. |
| `make kustomize`, `make controller-gen`, `make golangci-lint` | Download the pinned tools into `bin/` when they are missing. |

### Tests

- **Unit** - `go test -race -count=1 ./...` (what CI runs; `make test` wraps it with the generated files and a coverage profile). No cluster needed. The core logic is covered in `internal/engine/*_test.go`, the controllers are tested through the controller-runtime fake client (`internal/controller/reconciler_test.go`, `reconciler_extra_test.go`).
- **Integration** - `test/integration/`, behind the `integration` build tag. Needs an existing kind cluster with the engine deployed and the images `0xpulse/plugin-taints:dev`, `0xpulse/plugin-params:dev` and `busybox:1.36` loaded into its nodes - `make e2e` does all of it, or `make kind-up kind-load` first and then `make test-integration`.

```sh
make e2e                                    # everything at once
make kind-load deploy                       # or prepare the cluster separately, then
go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...
```

`hack/e2e.sh` (what `make test-integration` runs) creates no cluster: `KIND_CLUSTER` (default `nhe`) must name one, and the kubeconfig of that cluster is exported into a private file for the duration of the run - the kubeconfig of the user is neither read nor changed. `SKIP_BUILD=true` skips the build and the image load; the CRDs and the manager are (re)deployed on every invocation.

Integration test variables (read by `TestMain` in `test/integration/helpers_test.go`): `INTEGRATION_NAMESPACE` (`nhe-it`), `TAINTS_PLUGIN_IMAGE` (`0xpulse/plugin-taints:dev`), `PARAMS_PLUGIN_IMAGE` (`0xpulse/plugin-params:dev`), `BUSYBOX_IMAGE` (`busybox:1.36`), `SYSTEM_NAMESPACE` (`0xpulse-system`), `KUBECONFIG`. `HELM_CHART_DIR` points at the Helm chart and switches the Helm scenario on (`hack/e2e.sh` sets it when `helm` is on the host). The load scenario is opt-in: `LOAD_TEST=true` enables it and `LOAD_TESTS` sets how many NodeTests it creates (300 by default); it loads the cluster on purpose, so `make e2e` never sets either variable.

At the start of every run `TestMain` also removes what a killed earlier run left behind: every Node that carries the marker of the suite, the label key `nhe.io/scenario` (`scenarioLabel`; the fake Nodes are created with `nhe.io/scenario=omitted`), is deleted and waited for (60 s), the log names the count (`removed 0 stale scenario Node(s)` on a clean cluster), and the run fails when some survive the deadline.

CI (`.github/workflows/`): `test.yml` - `go test -race -count=1 ./...`, then `govulncheck`; `lint.yml` - building golangci-lint, `make lint-config`, `make lint`, `helm lint charts/0xpulse`, `shellcheck hack/*.sh` and `make verify-generated`; `test-e2e.yml` - one `Run on kind (<minor>)` job per minor of `hack/k8s-versions.txt` (see [Supported Kubernetes versions](#supported-kubernetes-versions)); `dependencies.yml` - the daily report issue `Dependency report: vulnerabilities or drift`, whose body carries the outputs of govulncheck and `go mod tidy -diff` and the state of `sigs.k8s.io/controller-runtime` under one budget of 65000 bytes (the logs share it and are cut at a line boundary when they exceed their share, and the body says so), with the step failing loudly when the create or the edit fails; a newer minor of controller-runtime than the one `go.mod` requires, or a minor check that cannot run, keeps the issue open and names both versions - the upgrade is one pull request made from [docs/dependencies.md](docs/dependencies.md). Dependabot opens dependency pull requests weekly, one ecosystem for the Go module and one for the actions (`.github/dependabot.yml`).

### Code generation

After editing `api/v1alpha1/*_types.go` or the RBAC markers in the controllers - `make manifests generate`. Generated files are not edited by hand: `config/crd/bases/`, `config/rbac/role.yaml`, `zz_generated.deepcopy.go`, `PROJECT`. The CRD copies in `charts/0xpulse/crds/` and the manager rules in `charts/0xpulse/templates/clusterrole.yaml` are synced with `config/` by hand; `make verify-generated` compares all of them with what the markers produce, and CI runs it on every pull request.
## Repository layout

```text
api/v1alpha1/                 CRD types with kubebuilder markers (+ zz_generated.deepcopy.go)
cmd/main.go                   manager: flags, field indexes, controller registration, probes
docs/                         architecture, plugin contract, writing-a-go-plugin, runbook for SRE
internal/engine/              core without API calls: names, cron, queue budget, result parsing, Pod builder
internal/controller/          the four reconcilers and the field indexes
pkg/sdk/                      Go SDK for plugin authors
plugins/taints/               the built-in taints plugin and its Dockerfile
examples/                     commented walkthroughs: manual runs, priorities, schedules, actions, shell plugin
config/                       Kustomize: crd/, rbac/, manager/, default/, prometheus/, network-policy/, samples/
charts/0xpulse/               Helm chart: crds/, templates/, files/, values.yaml
test/integration/             integration suite (build tag `integration`)
test/plugins/params/          params plugin (`package main`): reports every param with the Go type it was read as
hack/                         e2e.sh, kind-load.sh, k8s-versions.sh, kind/cluster.yaml
```

More about how the controllers, the queue and the scheduler are designed is in [docs/architecture.md](docs/architecture.md).

## License

Apache-2.0 - the full text is in [LICENSE](LICENSE).
