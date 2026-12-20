# 0xPulse runbook

A practical Day-2 guide for SREs: quick node diagnosis, a walkthrough of all the
`status.reason` codes, operations on the run queue, PromQL for a dashboard and
emergency operations on the taints/labels that the engine puts on nodes.

**Engine objects** (all belong to the `nodehealth` category, each has a shortName):

| shortName | Kind | Scope | What it is |
|-----------|------|-------|---------|
| `nhnode`  | `NodeHealth` | Cluster | Health aggregate of one node (name = node name) |
| `nhplug`  | `Plugin` | Namespaced | Description of a check plugin (image, container) |
| `nhtest`  | `NodeTest` | Namespaced | Binding of a plugin to a set of nodes + cron schedule |
| `nhrun`   | `CheckRun` | Namespaced | One run of a plugin on one node |

**Where the controller lives:** namespace `0xpulse-system`, Deployment
`0xpulse-controller-manager`, container `manager`. Health probes `:8081`
(`/healthz`, `/readyz`), metrics - HTTPS `:8443` with authn/authz.

**Triage in three steps:**

```sh
kubectl get nhnode                          # which nodes are unhealthy and why (Reason)
kubectl get nhtest -A                       # which tests are not Ready and how many Failed/Error
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp   # what is in the queue and what has been failing
```

---

## 1. Quick cluster diagnosis (a kubectl cheat sheet)

```sh
# All engine CRDs in one command (the nodehealth category)
kubectl get nodehealth
kubectl get nodehealth -A
```

### 1.1 Nodes: health, failing nodes, taints

```sh
# Summary for all nodes: health, kubelet, test counters, number of taints
kubectl get nhnode -o custom-columns='NODE:.metadata.name,HEALTH:.status.health,READY:.status.kubelet.ready,PASS:.status.passing,FAIL:.status.failing,ERR:.status.errored,TAINTS:.status.kubelet.taints,REASON:.status.reason'

# Only the problem nodes (not Healthy) with the reason
kubectl get nhnode -o jsonpath='{range .items[?(@.status.health!="Healthy")]}{.metadata.name}{"\t"}{.status.health}/{.status.reason}{"\t"}{.status.message}{"\n"}{end}'

# State of each test on a specific node (verdict, failing, summary; the reason is in nhtest, §1.2)
kubectl get nhnode <node> -o jsonpath='{range .status.checks[*]}{.namespace}/{.name}{"\t"}{.verdict}{"\t"}failing={.failing}{"\t"}{.summary}{"\n"}{end}'

# Unschedulable and unhealthy conditions from NodeHealth (no access to Node needed)
kubectl get nhnode -o custom-columns='NODE:.metadata.name,TAINTS:.status.kubelet.taints,UNSCHED:.status.kubelet.unschedulable,BADCOND:.status.kubelet.conditions[*]'

# The actual taints on nodes: how many belong to the engine (nodehealth.io/*) and how many in total (needs jq)
kubectl get nodes -o json | jq -r '.items[] | [.metadata.name,
  ([.spec.taints[]? | select(.key|startswith("nodehealth.io/"))] | length),
  (.spec.taints | length)] | @tsv'

# The engine's own taints: node, key=value:effect
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  .spec.taints[]? | select(.key|startswith("nodehealth.io/")) | "\($n)  \(.key)=\(.value):\(.effect)"'
```

### 1.2 Tests and plugins

```sh
# Summary for tests: node states, active runs, schedule, Ready
kubectl get nhtest -A -o custom-columns='NS:.metadata.namespace,TEST:.metadata.name,PLUGIN:.spec.plugin,NODES:.status.summary.total,PASS:.status.summary.pass,FAIL:.status.summary.fail,ERR:.status.summary.error,FAILING:.status.summary.failing,ACTIVE:.status.active,NEXT:.status.nextScheduleTime,READY:.status.conditions[?(@.type=="Ready")].status'

# Why a test is not Ready (no plugin, no matching nodes, a broken cron)
kubectl get nhtest <name> -n <ns> -o jsonpath='{.status.conditions[*].message}'; echo

# State of the test on each node: verdict, streak, reason of the last non-passing run
kubectl get nhtest <name> -n <ns> -o jsonpath='{range .status.nodes[*]}{.name}{"\t"}{.verdict}{"\t"}failing={.failing}{"\t"}fails={.consecutiveFailures}{"\t"}{.reason}{"\n"}{end}'
# A test with more than 1000 targets keeps the failing nodes and the first 1000 by name:
# status.nodesListed says how many entries the list holds, status.nodesOmitted how many
# targets have no entry (summary.total still counts all of them).

# A node without an entry (nodesOmitted > 0): its runs are
kubectl get nhrun -n <ns> -l nodehealth.io/node=<node>
# and the per-test check in its NodeHealth is
kubectl get nodehealth <node> -o jsonpath='{.status.checks[?(@.name=="<test>")]}'
# (the NodeHealth of the node carries every test that targets it, listed in
# status.nodes[] or not; the CheckRuns above are still the way to read the
# runs of a node the report trimmed).

# Plugins: image, how many tests use them, Ready
kubectl get nhplug -A -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,IMAGE:.spec.pod.image,TESTS:.status.tests,READY:.status.conditions[?(@.type=="Ready")].status'
```

### 1.3 The run queue (CheckRun)

```sh
# The active queue in creation order (queue depth = number of Pending)
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp -o custom-columns='NS:.metadata.namespace,NAME:.metadata.name,TEST:.spec.test,NODE:.spec.node,PRIO:.status.priority,PHASE:.status.phase,REASON:.status.reason,WAIT:.status.queueDuration'

# Queue depth: count by phase
kubectl get nhrun -A -o jsonpath='{range .items[*]}{.status.phase}{"\n"}{end}' | sort | uniq -c
# Typical output:   14 Pending /   2 Running /  150 Succeeded ...

# Only Pending and Running
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase=="Pending")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\n"}{end}'
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\t"}{.status.startedTime}{"\n"}{end}'

# All unsuccessful runs: phase, reason, message
kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.namespace}/{.metadata.name}{"\t"}{.spec.node}{"\t"}{.status.phase}/{.status.reason}{"\t"}{.status.message}{"\n"}{end}'

# Full breakdown of one run: plugin result, expectations, exit code, number of attempts
kubectl get nhrun <run> -n <ns> -o yaml
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.result}'; echo
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.expectations}{" attempts="}{.status.attempts}{" exit="}{.status.exitCode}'; echo
```

### 1.4 Logs of failed runs

The engine stores the **output tail** of the plugin in `.status.log` of every unsuccessful
CheckRun (`Succeeded` runs do not store the log):

```sh
# Log tail of a failed run straight from the CheckRun
kubectl get nhrun <run> -n <ns> -o jsonpath='{.status.log}'

# Logs of all failed runs in one go
for r in $(kubectl get nhrun -A -o jsonpath='{range .items[?(@.status.phase!="Succeeded")]}{.metadata.namespace}{" "}{.metadata.name}{"\n"}{end}'); do
  set -- $r; echo "== $1/$2 =="; kubectl get nhrun "$2" -n "$1" -o jsonpath='{.status.log}'; echo
done
```

The full log is available only while the Pod is alive. By default the Pods of unsuccessful runs
are deleted immediately after the run is evaluated; to keep them, enable the
`--keep-failed-pods` flag of the manager (see §3.2). The plugin Pod can be found by the label
`nodehealth.io/check-run=<CheckRun name>`; the container is called `plugin`:

```sh
kubectl get pods -n <ns> -l nodehealth.io/check-run=<run>
kubectl logs -n <ns> <pod> -c plugin
kubectl describe pod -n <ns> -l nodehealth.io/check-run=<run>   # pod events
```

### 1.5 Engine events and controller logs

```sh
# Warning events of the engine
kubectl get events -A --field-selector type=Warning --sort-by=.lastTimestamp | grep -E 'CheckRun|NodeTest|NodeHealth|nodehealth'

# Controller logs
kubectl -n 0xpulse-system logs deploy/0xpulse-controller-manager -c manager --tail=100 -f
```

The manager logs JSON at `Info` with stack traces from `Error`: the production settings of controller-runtime's zap logger are the default of the binary, and only `--zap-devel` turns development mode on. For a live debugging session append `--zap-devel` to the args of the Deployment to get the console encoder at `Debug` (stack traces from `Warn`):

```sh
kubectl -n 0xpulse-system patch deploy/0xpulse-controller-manager \
  --type=json -p='[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--zap-devel"}]'
```

`hack/e2e.sh` does exactly that before the integration suite runs, so a failed scenario still prints the debug lines.

- After a cluster upgrade, check that the manager still supports the minor it runs on: it reads the server version once at startup, and its log carries `Kubernetes server version` with the minors of `hack/k8s-versions.txt` - or the warning `is outside the supported minors` when the upgrade moved the cluster outside the range (the manager keeps running; the list is a statement of support, not a gate). Find the line with `kubectl -n 0xpulse-system logs deploy/0xpulse-controller-manager -c manager | grep -m1 'Kubernetes server version'`.

| Source | Reason | Meaning |
|----------|--------|-------|
| `CheckRun` | `=<status.reason>` | Warning on every unsuccessful final phase |
| `NodeTest` | `NodeCheckFailed` | Warning: the node started failing the test |
| `NodeTest` | `NodeRecovered` | Normal: the node passes the test again |
| `NodeTest` | `Triggered` | Normal: the `nodehealth.io/trigger` annotation fired |
| `NodeHealth` | `NodeUnhealthy` / `NodeDegraded` / `NodeHealthy` / `NodeUnknown` | Warning on degradation, Normal on recovery |
| `Plugin` | `PluginUpdated` | Normal: the plugin image changed |

Looking for a failing node in a test with `status.nodesOmitted` above zero: the test leaves it out of `status.nodes` and records no `NodeCheckFailed` for it - it reports the nodes it omits through their `NodeHealth` and the `NodeHealth` events.

---

## 2. Reason codes (status.reason) and what to do

### 2.1 CheckRun reasons

Phase: `Failed` = the check genuinely did not pass; `Error` = the check could not be
run/evaluated; `TimedOut` = it did not meet the deadline.

| Reason | Phase | What happened | Diagnosis | Fix |
|--------|-------|---------------|-------------|-------------|
| `CheckFailed` | Failed | The plugin itself returned `status: Fail` | `kubectl get nhrun <r> -n <ns> -o jsonpath='{.status.result}'` - `summary` and `details` tell what the plugin found | Fix the real state of the node going by the plugin details |
| `ExpectationViolated` | Failed | The plugin returned Pass, but `spec.expect` did not hold (msg: `expected <metric> <op> <value>, got <actual>`) | `kubectl get nhrun <r> -n <ns> -o jsonpath='{.status.expectations}'` | A real problem of the node (if the threshold is right), or relax `expect`/fix `params` in the NodeTest |
| `MetricMissing` | Error | `expect` names a metric that the plugin did not report | Compare `.status.result.metrics` with `spec.expect`; check against the plugin's `spec.outputs` (metric names are case-sensitive) | Update the plugin that reports the metric, or remove/fix `expect` |
| `PluginExited` | Error | The container exited with `exitCode != 0` | `.status.exitCode` + `.status.log` (or the Pod log, §1.4) | Plugin logs; usually a bug in the script/image. Check `spec.pod.command/args` |
| `InvalidOutput` | Error | There is no valid JSON line on stdout with `status: Pass/Fail` | `.status.log` - what the plugin really printed | Plugin contract: the result is the last stdout line, JSON `{"status":..., "summary":..., "metrics":...}`; print logs to **stderr** |
| `LogsUnavailable` | Error | The Pod's output could not be read | Pod and node events: `kubectl describe pod` | Often the Pod disappeared/the logs are lost; check the RBAC for `pods/log`, pressure on the node |
| `OOMKilled` | Error | The container was killed for exceeding the memory limit (the plugin's limit defaults to 256Mi) | Confirmation in `.status.log`/events | Raise the limit: `spec.pod.resources.limits.memory` of the Plugin |
| `DeadlineExceeded` | TimedOut | The plugin did not finish within the `spec.timeoutSeconds` of the NodeTest (default 60s) | Plugin log - at which step it hangs | Increase `timeoutSeconds` (up to 3600) or make the plugin faster |
| `PodStuck` | Error | The container did not start within `--pod-start-timeout` (default 30s) | `kubectl describe pod` - image pull, scheduling, node resources | Check the image/registry, pressure on the node; if the pull takes long - increase the flag |
| `PodLost` | Error | The plugin Pod disappeared during execution, the recreate limit is exhausted (at most 3 Pods per run) | Who deleted it: node/pod events, eviction, GC | Do not delete the pods labeled `nodehealth.io/managed: true`; check eviction on the node |
| `PodFailed` | Error | The Pod failed before the container started (`.status.message` = `<PodReason>: <PodMessage>`) | PodReason is usually `Evicted`, `OutOfpods`, a quota/SA error | Depends on the PodReason: space on the node, taints, quota/ServiceAccount |
| `ImagePullBackOff` | Error | The image does not download (also recorded as the reason: `InvalidImageName`, `ErrImageNeverPull`, `CreateContainerConfigError`, `CreateContainerError`) | `kubectl describe pod` | `spec.pod.imagePullSecrets`, the right tag, registry availability **from all** target nodes |
| `TestNotFound` | Error | The NodeTest from `spec.test` does not exist/was deleted (relevant for manual CheckRuns) | `kubectl get nhtest <test> -n <ns>` | Create the NodeTest or delete the CheckRun that is no longer needed |
| `PluginNotFound` | Error | The Plugin referenced by the NodeTest is missing | `kubectl get nhplug -n <ns>`; the test will be `Ready=False` | Restore the Plugin (or fix `spec.plugin` in the NodeTest) |
| `InvalidParams` | Error | `spec.params` did not pass the build/validation of the plugin input | `.status.message` - the error text | Compare the NodeTest `params` with the plugin contract |
| `NodeNotTargeted` | Error | A manual CheckRun names a node that its NodeTest does not target: it is in `spec.excludeNodes`, it is a control-plane node while `includeControlPlane` is `false`, its labels do not match `spec.nodeSelector`, or the engine does not know the node. Only with `--manual-runs-targets-only` | `.status.message` names the node and the NodeTest; `kubectl get nhtest <test> -n <ns> -o yaml` | Point the run at a target node, widen the targets of the NodeTest, or start the manager without the flag |
| `NotEngineMade` | Error | The run claims the trigger of the engine (`spec.trigger` `Schedule` or `Trigger`) but is not shaped like a run the engine makes: a scheduled run without the name `<test>.<node>.<slot unix>` from its `spec.scheduledTime`, or a trigger run without the name `<test>.<node>.trg-<hash nonce>` for its `nodehealth.io/trigger` annotation. Takes no capacity, gets no Pod. Only with `--manual-runs-targets-only` | `.status.message` names the NodeTest, the node and the trigger | Recreate the run the way the engine shapes its own (a run by hand uses `spec.trigger: Manual`), or start the manager without the flag |

The reasons `TestNotFound` / `NodeNotTargeted` / `NotEngineMade` / `PluginNotFound` / `InvalidParams` are set right at
dispatch - no Pod is created at all in this case (`NodeNotTargeted` and `NotEngineMade`
only while the manager runs with `--manual-runs-targets-only`).

### 2.2 NodeHealth reasons

| Reason | Health | What it means | Diagnosis and action |
|--------|--------|--------------|------------------------|
| `NodeNotReady` | Unhealthy | The kubelet reported `Ready=False` | `kubectl describe node <n>` (conditions), `kubectl get events --field-selector involvedObject.name=<n>`; fix kubelet/CNI/pressure |
| `FailingTests` | Unhealthy (no Pass at all) or Degraded (there is a Pass) | At least 1 test is failing (its `failureThreshold` is reached) | List of the culprits: `kubectl get nhnode <n> -o jsonpath='{range .status.checks[?(@.failing)]}{.namespace}/{.name}{"\n"}{end}'` -> the last `nhrun` of this test on the node -> the table in §2.1 |
| `TestErrors` | Unknown (errors without a single Pass) or Degraded (there is a Pass) | The latest test runs ended `Error/TimedOut` - about the checks, not about the node | Unsuccessful `nhrun` by the table §1.3/§2.1. Health `Unknown` because the errors say nothing about the state of the node |
| `NotEvaluated` | Unknown | Tests target the node, but none has finished yet | Check `status.nextScheduleTime` of the tests, the queue depth (§3.1), `deferFirstRun` |
| `NoTests` | Unknown | There is no NodeTest targeting the node | Check `spec.nodeSelector` of the tests (whether the label matches), `spec.excludeNodes`, `includeControlPlane: false` for CP nodes |
| `AllTestsPassing` | Healthy | All evaluated tests pass | No action required |

Aggregation logic: `Unhealthy` - the kubelet is not Ready, or there is a failing test and no Pass;
`Degraded` - there is a Pass and there is a failing/error test; `Unknown` - nothing is evaluated, or
only errors; `Healthy` - everything that is evaluated passes.

---

## 3. Queue operations

The dispatcher limits concurrent runs with two flags (the values are in the
Deployment): `--max-concurrent-runs` (globally, default 20, `0` = no
limit) and `--max-concurrent-per-node` (per node, default 2, `0` = no
limit). Pending runs wait for a free slot - **the queue is exactly these Pending runs**.
The effective limits are visible in the `node_health_engine_dispatch_capacity` metric (§4).

### 3.1 Inspect Pending and Running runs

```sh
# The oldest active runs
kubectl get nhrun -A --sort-by=.metadata.creationTimestamp \
  -o custom-columns='NAME:.metadata.name,NS:.metadata.namespace,NODE:.spec.node,PHASE:.status.phase,PRIO:.status.priority,CREATED:.metadata.creationTimestamp' \
  | grep -E 'Pending|Running' | head

# Queue and schedule per test
kubectl get nhtest -A -o custom-columns='NS:.metadata.namespace,TEST:.metadata.name,ACTIVE:.status.active,LAST:.status.lastScheduleTime,NEXT:.status.nextScheduleTime,SUSP:.spec.suspend'
```

If the Pending runs do not drain: a test with a larger `spec.priority` (range -100..100,
higher = sooner) crowds out the others; check also `concurrencyPolicy: Forbid`
and `maxConcurrentRuns` of the NodeTest itself - they cut the runs regardless of
the global limits.

### 3.2 Change the queue limits

```sh
# Current manager arguments
kubectl -n 0xpulse-system get deployment 0xpulse-controller-manager \
  -o jsonpath='{.spec.template.spec.containers[0].args}'; echo

# Edit the args (--max-concurrent-runs, --max-concurrent-per-node);
# editing the pod template itself triggers a rolling update, no separate restart is needed
kubectl -n 0xpulse-system edit deployment 0xpulse-controller-manager
```

The manager also accepts: `--pod-start-timeout` (default 30s - the
threshold for `PodStuck`), `--keep-failed-pods` (keep the Pods of unsuccessful runs
for debugging, §1.4), `--manual-runs-targets-only` (off by default; with it a
manual CheckRun on a node its NodeTest does not target ends as `Error`/`NodeNotTargeted`,
and a run that claims the trigger of the engine without the name of a slot or the nonce
of a trigger ends as `Error`/`NotEngineMade`, §2.1), `--pprof-bind-address` (profiling), the worker pool
`--nodetest-concurrency` / `--checkrun-concurrency` / `--nodehealth-concurrency`.

Check after the change:

```sh
kubectl -n 0xpulse-system rollout status deployment/0xpulse-controller-manager
kubectl -n 0xpulse-system logs deploy/0xpulse-controller-manager -c manager | grep 'Starting manager'
```

### 3.3 Suspend a NodeTest

`spec.suspend: true` stops the **scheduling of new runs**; the active
(Pending/Running) ones are not touched. The cron slots missed during the pause do
not accumulate: after the suspend is lifted, the most recently missed slot is run once
(with `startingDeadlineSeconds: 0`, the default value).

```sh
# Pause
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"suspend":true}}'

# Unpause
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"suspend":false}}'

# Check: NEXT must appear (empty - suspended or a broken cron)
kubectl get nhtest <name> -n <ns> -o custom-columns='SUSP:.spec.suspend,LAST:.status.lastScheduleTime,NEXT:.status.nextScheduleTime'
```

A one-off unscheduled run on all nodes of a test - the trigger annotation (the value
must differ from `status.lastTrigger`, it is used as a nonce):

```sh
kubectl annotate nhtest <name> -n <ns> "nodehealth.io/trigger=manual-$(date +%s)"
```

A one-off manual run on a specific node - its own CheckRun:

```sh
kubectl apply -f config/samples/checkrun-manual.yaml   # spec.test + spec.node
```

### 3.4 Restart the controller safely

What happens on a restart: Pending runs are preserved (they are CRs, not process
memory); for Running runs whose Pod did not survive, the Pod is recreated -
`.status.attempts` grows; the most recently missed cron slot is run once;
the `NodeTest.status.nodes` state is restored from the CheckRun history;
the actions (taint/label) are recomputed.

```sh
# Restart (rolling update)
kubectl -n 0xpulse-system rollout restart deployment/0xpulse-controller-manager
kubectl -n 0xpulse-system rollout status deployment/0xpulse-controller-manager

# Readiness and liveness
kubectl -n 0xpulse-system get pods -l app.kubernetes.io/name=0xpulse
kubectl -n 0xpulse-system logs deploy/0xpulse-controller-manager -c manager --tail=20

# Full stop of the engine (the queue freezes; the taint/label on the nodes REMAIN - see §5)
kubectl -n 0xpulse-system scale deployment/0xpulse-controller-manager --replicas=0
```

Handover of the leader lease: on `SIGTERM` the old manager releases its lease
at once and the new one takes it at its next poll (2 to 4.4 s), so a rolling
restart costs a few seconds without a manager - about 28 s before the fix of
2026-12-20. The integration scenario `TestHandoverOnRollingRestartIsBounded`
measures the gap on every e2e run, from the `Killing` event of the old Pod to
the new holder of the Lease, and fails above 18.8 s: 1 to 4 s on kind (three
runs of 2026-12-20), 27 to 32 s with the manager before the fix. To measure it
by hand, compare the `SIGTERM` of the old Pod with the acquisition of the new
one:

```sh
# SIGTERM time of the old Pod (the Killing event of the kubelet)
kubectl -n 0xpulse-system get events --field-selector reason=Killing \
  -o custom-columns='TIME:.firstTimestamp,POD:.involvedObject.name'

# First attempt and acquisition of the new Pod
kubectl -n 0xpulse-system logs deployment/0xpulse-controller-manager -c manager --since=10m \
  | grep -iE 'attempting to acquire leader lease|successfully acquired lease'
```

Expected: the acquisition follows the `SIGTERM` by one poll (2 to 4.4 s), at
most by about 15 s when the API server is slow. About 30 s means the old
manager died holding the lease: check `terminationGracePeriodSeconds` of the
Deployment (15 s, which covers the 10 s the release may take with 5 s to
spare).

---

## 4. Useful PromQL queries

All metrics are exported on the HTTPS endpoint `:8443/metrics` of the manager
(Service `0xpulse-controller-manager-metrics-service`, protected by
authn/authz). A quick check by hand:

```sh
# Once: the manager's ServiceAccount must be bound to the permission for /metrics (ClusterRole from config/rbac)
kubectl create clusterrolebinding nhe-metrics-reader --clusterrole=0xpulse-metrics-reader --serviceaccount=0xpulse-system:0xpulse-controller-manager
kubectl -n 0xpulse-system port-forward svc/0xpulse-controller-manager-metrics-service 8443
TOKEN=$(kubectl -n 0xpulse-system create token 0xpulse-controller-manager)
curl -sk -H "Authorization: Bearer $TOKEN" https://localhost:8443/metrics | grep node_health_engine
```

### 4.1 The ten engine metrics

| Metric | Type | Labels | Meaning |
|---------|-----|--------|-------|
| `node_health_engine_check_runs_total` | Counter | `namespace, test, node, trigger, phase, reason` | Runs that reached a final phase (`Succeeded/Failed/Error/TimedOut`); the runs refused at dispatch count too — they never started and carry no duration. `reason` says why the run ended (empty for `Succeeded`). Series of a deleted test or node are cleaned up |
| `node_health_engine_check_run_duration_seconds` | Histogram | `namespace, test, node` | From dispatch to the final phase; series of a deleted test or node are cleaned up |
| `node_health_engine_check_run_queue_seconds` | Histogram | `namespace, test` | Waiting in the queue before dispatch; stale series are cleaned up when the NodeTest is deleted |
| `node_health_engine_check_runs_active` | Gauge | `phase` | How many runs are `Pending`/`Running` now; true within one watch interval after a run finished. On a fresh start the gauge has no series until the first pass or the first finished run |
| `node_health_engine_node_verdict` | Gauge (=1) | `namespace, test, node, verdict, failing` | One series per (test, node) pair; `verdict` = `Pass/Fail/Error/None`; series of a deleted test or node are cleaned up |
| `node_health_engine_plugin_metric` | Gauge | `namespace, test, node, plugin, metric` | Values of plugin metrics (stale series are cleaned up when a NodeTest or the node is deleted) |
| `node_health_engine_node_health` | Gauge (=1) | `node, health` | One series per node with its `Healthy/Degraded/Unhealthy/Unknown`; series of a deleted node are cleaned up |
| `node_health_engine_dispatch_capacity` | Gauge | `limit=global\|per_node` | Effective queue limits; `0` = no limit |
| `node_health_engine_dispatch_passes_total` | Counter | - | Dispatcher passes that ran. The cooldown of the dispatcher keeps this at about two a second, whatever the number of waiting runs; more means the queue cannot be drained in two passes a second or the manager is thrashing |
| `node_health_engine_dispatch_duration_seconds` | Histogram | - | How long one dispatcher pass took (buckets from 1 ms to 10 s); `sum/count` is the mean cost of a pass |

### 4.2 Ready-made queries for a Grafana dashboard

**Nodes and taints**

```promql
# Nodes by health state
count by (health) (node_health_engine_node_health)

# Unhealthy nodes right now (list)
group by (node, health) (node_health_engine_node_health{health=~"Unhealthy|Degraded"})

# Failing nodes by test (failureThreshold reached)
count by (namespace, test) (node_health_engine_node_verdict{failing="true"})

# Number of taints on a node, as reported by the taints plugin
node_health_engine_plugin_metric{plugin="taints", metric="taints"}

# Verdict distribution of one test across all its nodes
count by (verdict) (node_health_engine_node_verdict{test="taints"})
```

**Queue**

```promql
# Queue depth and the number of started runs
node_health_engine_check_runs_active{phase="Pending"}
node_health_engine_check_runs_active{phase="Running"}

# p95 queue wait per test over 5 minutes
histogram_quantile(0.95, sum by (le, test) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# p95 wait across the whole cluster
histogram_quantile(0.95, sum by (le) (rate(node_health_engine_check_run_queue_seconds_bucket[5m])))

# Effective dispatcher limits (compare with the Deployment args)
node_health_engine_dispatch_capacity
```

**Duration and errors**

```promql
# p95 run duration per test over 5 minutes
histogram_quantile(0.95, sum by (le, test) (rate(node_health_engine_check_run_duration_seconds_bucket[5m])))

# Error rate (Error+TimedOut) per test
sum by (test) (rate(node_health_engine_check_runs_total{phase=~"Error|TimedOut"}[5m]))

# Errors and timeouts split by the reason the run ended
sum by (test, reason) (rate(node_health_engine_check_runs_total{phase=~"Error|TimedOut"}[5m]))

# Share of unsuccessful runs per test
sum by (test) (rate(node_health_engine_check_runs_total{phase!="Succeeded"}[5m]))
  / sum by (test) (rate(node_health_engine_check_runs_total[5m]))

# Rate of genuine Fail (CheckFailed/ExpectationViolated) - the state of the nodes, not of the engine
sum by (test) (rate(node_health_engine_check_runs_total{phase="Failed"}[5m]))
```

**Ready-made alerts**

The rules live in `config/prometheus/alerts.yaml` (`PrometheusRule`): `NodeHealthUnhealthy`,
`NodeHealthDegraded`, `NodeCheckRunHighErrorRate`, `NodeCheckQueueBacklog`,
`NodeCheckRunSlow` (two rules: run duration and queue wait) and
`NodeHealthEngineMetricsAbsent`. How to install:

- **Kustomize:** the file is part of the `config/prometheus` component - uncomment the blocks
  `PROMETHEUS` in `config/default/kustomization.yaml` (the ServiceMonitor lands there as well)
  and build as usual. Add the label for the `ruleSelector` of your Prometheus with a
  kustomize patch to the `PrometheusRule`. By hand: `kubectl apply -f config/prometheus/alerts.yaml`.
- **Helm:** `--set metrics.prometheusRule.enabled=true`; the rule labels are
  `metrics.prometheusRule.labels`.

Prometheus picks up only those `PrometheusRule`s whose namespace and labels pass its
`ruleNamespaceSelector` and `ruleSelector` (for kube-prometheus-stack this is usually
`release: kube-prometheus-stack`):

```sh
helm upgrade --install 0xpulse ./charts/0xpulse \
  --namespace 0xpulse-system --create-namespace \
  --set metrics.serviceMonitor.enabled=true \
  --set metrics.prometheusRule.enabled=true \
  --set-json 'metrics.serviceMonitor.labels={"release":"kube-prometheus-stack"}' \
  --set-json 'metrics.prometheusRule.labels={"release":"kube-prometheus-stack"}'
```

Check: `kubectl get prometheusrule -n 0xpulse-system` and in the Prometheus
UI - Status -> Rules, the `0xpulse.*` groups.

---

## 5. Emergency removal of the engine's taint and label actions

### 5.1 How the engine manages the nodehealth.io/ prefix

When a node starts failing a test whose `spec.actions` declares a taint/label,
the engine puts it on the node; on recovery (`successThreshold`) - removes it.
The rules:

- The engine owns **only the keys with the `nodehealth.io/` prefix** (taint and
  label keys must match `^nodehealth\.io/...`). It never touches foreign taints/labels (for example
  `node.kubernetes.io/unreachable` or your own).
- On every NodeHealth recompute the engine builds a plan: all `nodehealth.io/*`
  taints/labels on the node are **replaced completely** by the plan of the current failing tests,
  everything else is kept as is. That is why a one-off manual
  `kubectl taint node ...-` does not help: the key is restored on the next
  reconcile while the test is failing and declares a taint.
- Taint: `value` defaults to `<namespace>.<NodeTest>` (shortened to 63
  characters), `effect` defaults to `NoSchedule`. Label: `value` defaults to
  `failing`. Identical taints of different tests collapse into one.
- Scheduling runs and actions are independent things: suspend stops
  only the schedule, **the taint of an already failing test stays on the node**.

### 5.2 See what the engine has put on the nodes

```sh
# All engine taints/labels on the nodes (jq)
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  (.spec.taints[]? | select(.key|startswith("nodehealth.io/")) | "\($n) TAINT \(.key)=\(.value):\(.effect)"),
  (.metadata.labels | to_entries[] | select(.key|startswith("nodehealth.io/")) | "\($n) LABEL \(.key)=\(.value)")'

# Who asks for them: the failing tests of a specific node
kubectl get nhnode <node> -o jsonpath='{range .status.checks[?(@.failing)]}{.namespace}/{.name}{"\n"}{end}'
```

### 5.3 Disable the actions in an emergency

**Remove the taint/label and keep the checks running** - delete the actions from `spec.actions`:
the engine itself removes all `nodehealth.io/*` from the nodes on the next reconcile
(the recommended way):

```sh
kubectl patch nhtest <name> -n <ns> --type=merge -p '{"spec":{"actions":null}}'
```

If several tests are failing - repeat for every culprit from §5.2.
The reconcile fires on a NodeTest change immediately; make sure the node is clean:

```sh
kubectl get node <node> -o jsonpath='{.spec.taints}' | jq
kubectl get node <node> --show-labels | tr ',' '\n' | grep nodehealth.io || echo "clean"
```

**Stop scheduling, leave the actions alone** - suspend (§3.3): new runs
stop, but the taint/label of the current failing state remain while the test is
suspended (or until the node recovers after the pause is lifted).

**Full stop with cleanup** - stop the engine and remove the taints by hand:

```sh
kubectl -n 0xpulse-system scale deployment/0xpulse-controller-manager --replicas=0
# now the engine will not overwrite anything; remove only the engine's taints:
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  .spec.taints[]? | select(.key|startswith("nodehealth.io/")) |
  "kubectl taint node \($n) \(.key)=\(.value):\(.effect)-"' | bash
# and the labels if needed:
kubectl get nodes -o json | jq -r '.items[] | .metadata.name as $n |
  (.metadata.labels | keys[] | select(startswith("nodehealth.io/")) | "kubectl label node \($n) \(.)-")' | bash
```

After scaling back (`--replicas=1`) the plan is recomputed: if failing
tests with `actions` remain, the engine brings the taints back. The right
sequence during an incident: remove `spec.actions` (§5.3) -> wait for the
reconcile -> make sure the nodes are clean -> deal with the cause of the failing.

**Recovery after an incident** - bring the actions back with a soft threshold so that a
flaky run does not taint the node:

```yaml
spec:
  actions:
    label:
      key: nodehealth.io/unhealthy
    taint:
      key: nodehealth.io/unhealthy
      effect: NoSchedule
  failureThreshold: 3   # 3 failures in a row before the taint takes effect
  successThreshold: 2
```

---

## Removing an installation made before the rename

The rename of the project changed the names of what gets installed from now on - the
namespace `0xpulse-system`, the Kustomize prefix `0xpulse-`, the chart `charts/0xpulse` -
and renamed nothing that is installed already: a cluster that ran a build made before the
rename keeps its manager in the namespace `node-health-engine-system`, and `make deploy`,
`hack/e2e.sh` and `helm install` of the current tree apply into `0xpulse-system` and prune
nothing. Left in place, two managers run against the same CRDs, each the leader of the
lease of its own namespace, so both schedule and both dispatch, and the queue limits
(`--max-concurrent-runs`, `--max-concurrent-per-node`) are counted per manager process and
are therefore doubled. Remove the former installation before the current tree is deployed;
the removal does not touch the CRDs (`nodehealth.io_*`), the custom resources (Plugin,
NodeTest, CheckRun, NodeHealth) or the labels and taints under `nodehealth.io/` on the
Nodes (§5 has the commands that remove those by hand).

### Kustomize

The kustomize deployment of the former tree created the namespace `node-health-engine-system`
with the Deployment `node-health-engine-controller-manager` in it, and 17 cluster-scoped
objects whose names begin with `node-health-engine-`. Deleting the namespace takes the
namespaced objects with it (ServiceAccount, leader-election Role and RoleBinding, metrics
Service); the ClusterRoles and ClusterRoleBindings go by name, because 13 of the 17 carry
the label `app.kubernetes.io/name=node-health-engine` but four carry no label at all
(`node-health-engine-manager-role`, `node-health-engine-metrics-auth-role`,
`node-health-engine-metrics-reader`, `node-health-engine-metrics-auth-rolebinding`) and a
label selector would miss them:

```sh
kubectl delete namespace node-health-engine-system
kubectl get clusterrole,clusterrolebinding -o name | grep -- '/node-health-engine-' | xargs -r kubectl delete
```

The check afterwards: exactly one Deployment of the engine is left, in the new namespace.

```sh
kubectl get deploy -A | grep -E 'node-health-engine-controller-manager|0xpulse-controller-manager'
# one line is wanted: 0xpulse-system  0xpulse-controller-manager  1/1
```

### Helm

Every object of a Helm release is named after the chart (`templates/_helpers.tpl` joins the
name of the release with the name of the chart), so the objects of a release of the former
chart `node-health-engine` carry the old name even when the release itself has a new one,
and `helm uninstall` removes them. Uninstall the release of the former chart before the
current chart is installed into the same namespace:

```sh
helm list -A                    # the CHART column names the chart of a release
helm uninstall <release> -n <namespace>
```

The CRDs stay: the former chart installed them from its `crds/` directory, Helm installs
CRDs from there without tracking them and never deletes them on uninstall, and so do the
custom resources - the release of the current chart upgrades the same CRDs and keeps every
Plugin, NodeTest, CheckRun and NodeHealth.
