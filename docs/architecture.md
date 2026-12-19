# node-health-engine architecture

A technical analysis of the engine: principles, the reconcile loops of the four controllers, the queue, the scheduler and node actions. User documentation is in the [README](../README.md), the plugin contract in [plugin-contract.md](plugin-contract.md), operations in [runbook.md](runbook.md).

- [1. Principles](#1-principles)
- [2. Components and data flow](#2-components-and-data-flow)
- [3. Controllers](#3-controllers)
- [4. Queue and concurrency](#4-queue-and-concurrency)
- [5. Scheduler](#5-scheduler)
- [6. Node actions](#6-node-actions)
- [7. NodeHealth aggregation](#7-nodehealth-aggregation)
- [8. Constants and timings](#8-constants-and-timings)
- [9. Failures and restarts](#9-failures-and-restarts)
- [10. Observability](#10-observability)

## 1. Principles

### 1.1 A pure core in `internal/engine`

Everything that needs no call to the Kubernetes API lives in `internal/engine` as a pure function of its inputs: names, cron math, the queue budget, result parsing, building the Pod, deriving the node state, the plan of taints and labels, health assessment. The package imports neither the controller-runtime client nor `client-go/kubernetes`; its only state is the Prometheus collectors in `metrics.go`. The controllers in `internal/controller` stay thin: they read objects, call the core and write the result. Hence the unit tests of the core that need no cluster (`internal/engine/*_test.go`) and the controller tests on a fake client (`internal/controller/reconciler_test.go`, `reconciler_extra_test.go`).

Dependencies point strictly downwards: `cmd` → `internal/controller` → `internal/engine` → `pkg/sdk`; `api/v1alpha1` is a leaf that all three layers use.

### 1.2 Level-triggered, idempotent controllers

Every `reconcile` reads the actual state from the cluster and compares it with the desired state instead of "nudging it along" from events:

- **Status is written only when it differs.** `NodeTestReconciler`, `PluginReconciler` and `NodeHealthReconciler` compare the old and the new status through `apiequality.Semantic.DeepEqual` and call `Status().Update` only when something has changed. This is exactly what breaks the "write → event → reconcile" loop: a second pass over the same data writes nothing.
- **Creation is idempotent.** Run names are deterministic (section 1.5), so a repeated reconcile of the same slot gets `AlreadyExists`, and that is treated as success.
- **The node is patched only on a change.** `engine.PlanNode` compares the desired taints and labels with the current ones and returns the `changed` flag.
- **The queue is CRs in etcd, not process memory.** `Pending` runs survive a restart and a leader change.

### 1.3 `NodeState`: a function of the history

The state of a node under a test (`NodeTest.status.nodes[]`) is never accumulated incrementally anywhere. On every reconcile `NodeTestReconciler` collects the finished `CheckRun` objects of the test, sorts them by finish time (then by name: `metav1.Time` has second precision) and replays them through `engine.DeriveNodeState`:

| Run verdict | `consecutiveFailures` | `consecutiveSuccesses` | `failing` |
|---|---|---|---|
| `Pass` | 0 | +1 | reset once the success streak reaches `successThreshold` |
| `Fail` | +1 | 0 | set once the failure streak reaches `failureThreshold` |
| `Error` | unchanged | unchanged | unchanged |

Consequences:

- The same history always gives the same state - after a restart, a retry or a change of thresholds (`failureThreshold` / `successThreshold` are applied to the stored history retroactively).
- The state is only as accurate as the retained history. GC keeps `max(historyLimit, failureThreshold + successThreshold - 1)` finished runs per node (`engine.RetentionLimit`): with fewer, a node that is still `failing` derives as recovered after pruning.
- An `Error` run without metrics does not overwrite the last known `metrics` (in `DeriveNodeState`: `if run.Verdict != VerdictError || len(run.Metrics) > 0`), so `node_health_engine_plugin_metric` and `NodeHealth.status.checks[].metrics` do not disappear for the duration of the error.

### 1.4 Safe status writes despite informer cache lag

The controllers read objects from the controller-runtime cache and write to the API server. Between a write and the arrival of the watch event in the cache, the cache still serves the old version: a reconcile that follows right after the write may read a stale `resourceVersion`, and its write ends with `409 Conflict`. Three rules protect against this:

1. **A conflict is a requeue, not an error.** All four `Reconcile` methods wrap the inner `reconcile` in `requeueOnConflict`: `apierrors.IsConflict` turns into `ctrl.Result{RequeueAfter: time.Millisecond}`; by the next pass the cache has caught up.
2. **After a write, work with the mutated object.** `dispatch` returns the updated objects in `admitted`, and `reconcile` continues with them without re-reading the run from the cache.
3. **Account for your own writes that the cache does not see yet.** The dispatcher remembers the keys of the dispatched runs in `admittedInFlight` and charges them to the budget even while the cache still lists them as `Pending` (section 4).

The `Node` patch uses the same mechanism: the optimistic lock turns a race with the kubelet into a conflict and a requeue (section 6).

### 1.5 Deterministic names

| Function | Result | Example |
|---|---|---|
| `engine.RunName(test, node, slot)` | `<test>.<node>.<unix time of the slot>` | `taints.nhe-worker.1797703200` |
| `engine.TriggerRunName(test, node, nonce)` | `<test>.<node>.trg-<hash(nonce)>` | `taints.nhe-worker.trg-6b01c344` |
| `engine.PodName(uid, ns, name)` | `nhe-<uid in lowercase>`; without a UID, `nhe-<hash(ns/name)>` | `nhe-c69f6d5d-c769-44f7-b8a6-bd92353cc476` |

The hash is the first 4 bytes of sha256 (8 hex characters). `buildName` reduces every part to a DNS label (`sanitizeName`): lowercase, only `[a-z0-9-]`, a run of invalid characters collapses into a single `-`, trailing `-` characters are cut off, an empty part becomes `x`. The parts are joined with a dot: sanitize never produces a dot, so the test `a-b` with the node `c` and the test `a` with the node `b-c` cannot get the same name. If sanitize lost information or the name is longer than 253 characters, `.<hash>` of the original parts is appended to it: for example, the test `disk`, the node `CP.Node_1` and the slot `1797703200` give `disk.cp-node-1.1797703200.5dd0eccf`, and `Node_1` is not merged with `Node-1`.

The Pod name is derived from the `CheckRun` UID, so a restarted manager finds the Pod created before the restart by the same name.

### 1.6 The engine owns the `nodehealth.io/` prefix on nodes

`engine.IsOwnedKey` (`OwnedPrefix = "nodehealth.io/"`) determines what the engine may change on a `Node`. The engine does not write foreign taints and labels and does not include them in the plan: `PlanNode` carries them over to the node as they are; the engine's own ones are replaced entirely by the plan on every `NodeHealth` reconcile. The CRD additionally requires this prefix in `actions.taint.key` and `actions.label.key`.

### 1.7 Garbage collection instead of finalizers

Ownership is expressed through owner references, and deletion cascades without a single finalizer:

- `NodeTest` → `CheckRun` (controller reference through `SetControllerReference`) → the plugin Pod (controller reference to the `CheckRun`);
- `Node` → `NodeHealth` (a plain owner reference).

A manual `CheckRun` has no owner reference when it is created. At dispatch the engine makes its `NodeTest` the controller owner (`adopt` in `dispatch`, best effort), so the adopted run also goes away with the test. A run that already has a different controller is left alone; if the owner patch failed, the run outlives the test, and after the test is deleted nobody cleans it up.

## 2. Components and data flow

| File | Responsibility |
|---|---|
| `cmd/main.go` | Flags, manager, field indexes, four controllers, `/healthz` and `/readyz`, pprof server |
| `internal/controller/plugin_controller.go` | `PluginReconciler`: usage report and an Event about an image change |
| `internal/controller/nodetest_controller.go` | `NodeTestReconciler`: scheduling, trigger, node status, GC |
| `internal/controller/checkrun_controller.go` | `CheckRunReconciler`: queue dispatcher and executor |
| `internal/controller/nodehealth_controller.go` | `NodeHealthReconciler`: aggregation and node actions |
| `internal/controller/indexes.go` | Field indexes and `requeueOnConflict` |
| `internal/engine/names.go` | Run and Pod names, `OwnedPrefix`, `IsActive` |
| `internal/engine/schedule.go` | `ParseSchedule`, `MissedSlot`, `NextSlot` |
| `internal/engine/queue.go` | `SortPending`, `Budget` |
| `internal/engine/result.go` | `ParseResult`, `Judge`, `Compare`, fatal waiting reasons, `Tail` |
| `internal/engine/nodestate.go` | `RunView`, `SortRuns`, `RetentionLimit`, `DeriveNodeState`, `Summarize` |
| `internal/engine/health.go` | `AssessHealth`, `KubeletState`, `NodePlan`, `PlanNode` |
| `internal/engine/pod.go` | `SettingsOf`, `BuildInput`, `BuildPod` |
| `internal/engine/targeting.go` | `Targets`, `IsControlPlane`, `SelectNodes` |
| `internal/engine/metrics.go` | The `node_health_engine_*` collectors |
| `pkg/sdk/` | Plugin SDK: `Input`, `Result`, `ReadInput`, `DecodeParams`, `Main` |
| `api/v1alpha1/` | CRD types and kubebuilder markers |

The data flow by events (each `[event]` line is a controller-runtime watch):

```text
NodeTest.reconcile
  \- createRuns -> CheckRun (Pending)
       \- [event] CheckRun.reconcile
            \- dispatch: Budget.Fits -> CheckRun (Running)
                 \- execute: Pod nhe-<uid> -> container "plugin"
                      \- collect: Pod logs -> Judge -> CheckRun (final)
                           \- [event] NodeTest.reconcile
                                \- status.nodes[] = DeriveNodeState(history)
                                     \- [event] NodeHealth.reconcile
                                          |- NodeHealth.status
                                          \- Patch Node (nodehealth.io/*)
```

## 3. Controllers

### 3.1 Common

- All four controllers are registered in `cmd/main.go` under the names `plugin`, `nodetest`, `checkrun`, `nodehealth` and record events through `mgr.GetEventRecorderFor("node-health-engine")`.
- Concurrency is set by the flags: `--nodetest-concurrency` (4), `--checkrun-concurrency` (8), `--nodehealth-concurrency` (4); the `plugin` controller has a fixed 2.
- Field indexes are registered on the manager before the controllers start (and on the fake client in unit tests):

| Constant | Field | Object | Used by |
|---|---|---|---|
| `CheckRunTestIndex` | `spec.test` | `CheckRun` | `NodeTestReconciler` - all runs of the test, manual runs included |
| `CheckRunPhaseIndex` | `status.phase` (an empty phase is indexed as `Pending`) | `CheckRun` | The dispatcher - the `Pending` and `Running` lists |
| `NodeTestPluginIndex` | `spec.plugin` | `NodeTest` | `NodeTestReconciler` and `PluginReconciler` - the tests that use the plugin |

- The manager's RBAC is generated from the markers into `config/rbac/role.yaml`: `get/list/watch` on `nodes`, `pods`, `nodetests`, `plugins`, `checkruns`, `nodehealths`; `create/delete` on `pods`, `checkruns`, `nodehealths`; `update/patch` on `nodes` and `checkruns`; `get` on `pods/log`; `create/patch` on `events`; `get/update/patch` on the subresources `checkruns/status`, `nodetests/status`, `plugins/status`, `nodehealths/status`.
- `NotFound` errors are ignored (`client.IgnoreNotFound`); other errors are returned from `Reconcile` and go into the standard controller-runtime backoff.

### 3.2 PluginReconciler

`For(Plugin)`, there are no other watches. Plugins need no reconcile to work: every `CheckRun` resolves its `Plugin` at dispatch and once more on every `execute`, so a change of the image or the command already applies to the next run, without a controller restart. The controller only reports:

1. `Get` the plugin.
2. List the `NodeTest` objects of the same namespace with `spec.plugin == name` (`NodeTestPluginIndex`).
3. New status: `observedGeneration`, `image` (`spec.pod.image`), `tests` (the number of tests) and the condition `Ready=True` / `Accepted`.
4. Event `PluginUpdated` (Normal) if the previous `status.image` is not empty and differs from the new one.
5. `Status().Update`, only if the status changed.

### 3.3 NodeTestReconciler

**Watches.**

| Source | What is enqueued | Predicate / mapping |
|---|---|---|
| `NodeTest` | the object itself | - |
| `CheckRun` | `{namespace, spec.test}` | any run, manual runs included |
| `Plugin` | the tests with `spec.plugin == name` in the namespace of the plugin | `ResourceVersionChangedPredicate` |
| `Node` | all `NodeTest` objects | `nodeUpdatesOnly` |
| timer | the object itself | `RequeueAfter` until the next slot |

`nodeUpdatesOnly` drops the `Node` update events whose `nodeFingerprint` has not changed: `spec.unschedulable`, the taints (`key=value:effect`), the sorted labels and the `condition Type:Status`, without the timestamps. The kubelet updates the conditions every few seconds; without the predicate every such heartbeat update would reconcile all the tests. A fingerprint change (for example, the engine itself added a taint) enqueues **all** `NodeTest` objects and the `NodeHealth` of that node; this is the price of the current design.

**Reconcile step by step.**

1. `Get`. `NotFound` → `engine.DeleteTest` (drop the metric series) and exit.
2. `List` all `Node` objects; `List` the `CheckRun` objects by `CheckRunTestIndex` in the namespace of the test; `Get` the plugin.
3. `settings := engine.SettingsOf(test)`, `targets := engine.SelectNodes(nodes, spec)`, `before := indexStates(status.nodes)`: a snapshot for the transition Events.
4. Copy the status; `observedGeneration = generation`.
5. **Scheduling.** `engine.ParseSchedule`. On an error: `scheduleErr`, `nextScheduleTime = nil`, no runs are created. Otherwise `dueSlot` (section 5): if a slot is due: `createRuns(..., TriggerSchedule, RunName)`, `lastScheduleTime = slot`. Then, if not `suspend`, `nextScheduleTime` is the first slot after `lastScheduleTime` (or after `creationTimestamp` if there were no slots yet); if it turned out not to be in the future (slots skipped because of `startingDeadlineSeconds`), the first slot after `now`. `requeue = clamp(next - now + 1s, 1s, 1h)`.
6. **Trigger.** An annotation `nodehealth.io/trigger` with a value different from `status.lastTrigger` → `createRuns(..., now, TriggerByEvent, TriggerRunName)`, `status.lastTrigger = nonce`, Event `Triggered` (unless `disableEvents`). It works under `suspend` and with an invalid schedule too.
7. `status.nodes = nodeStates(targets, runs, settings)`: for each target, `SortRuns` + `DeriveNodeState`; `status.summary = engine.Summarize(...)`; `status.active` is the number of active runs.
8. `setConditions`: `Ready` and `Expectations`.
9. Transition Events `emitTransitions` (unless `disableEvents`).
10. **GC.** `prune(runs, keep)`, where `keep = engine.RetentionLimit(historyLimit, failureThreshold, successThreshold)`.
11. `Status().Update` if the status differs; `engine.SetTestStates` to update the metrics.

`createRuns`, for each target node: collect the active runs of the test on it; a run with the same name is skipped (a retry of the slot); then `concurrencyPolicy` applies: `Forbid` skips the node, `Replace` deletes the active run, `Allow` does nothing; create a `CheckRun` with the labels `nodehealth.io/managed: true`, `nodehealth.io/test`, `nodehealth.io/node` (the last two with the test name / node name as the value, or empty if the name fails the label value check, for example when it is longer than 63 characters) and a controller reference to the test; `AlreadyExists` is a success. `scheduledTime` is filled in only for `trigger: Schedule`.

**Conditions.**

| Condition | `True` | `False`, reason | Note |
|---|---|---|---|
| `Ready` | `Ready` / runs are scheduled | `InvalidSchedule`, `PluginNotFound`, `NoTargetNodes` (checked in this order) | Diagnostics, not a block: with `PluginNotFound` the runs are still created and fail at dispatch with `PluginNotFound` |
| `Expectations` | `MetricsDeclared` | `UndeclaredMetric` | Checked only if the plugin is found and declares `outputs` |

**Events.**

| Reason | Type | Condition |
|---|---|---|
| `Triggered` | Normal | The `nodehealth.io/trigger` annotation fired |
| `NodeCheckFailed` | Warning | The node became `failing` (it was absent in `before` or was not `failing`) |
| `NodeRecovered` | Normal | It was `failing` in `before` and no longer is |

All three are suppressed by `spec.actions.disableEvents: true`.

**GC.** Finished runs are sorted by `finishedTime` (newest first), then by name; `keep` runs are retained per node, the rest are deleted. Their Pods go away with them through the owner reference. The list is taken by `spec.test`, so manual runs are also subject to GC, as long as the test exists.

### 3.4 CheckRunReconciler

It combines two roles: the **dispatcher** of the queue (`dispatch`) and the **executor** (`execute`, `ensurePod`, `collect`). Watches: `For(CheckRun)` and `Owns(Pod)` - Pod events enqueue its `CheckRun`.

`reconcile`:

1. `Get`; an object with a `deletionTimestamp` or in a final phase is ignored.
2. If the phase is not `Running` → `dispatch()`. If this run is not among the dispatched ones: `RequeueAfter: 2s` (still in the queue, or a write conflict).
3. `execute()`; `RequeueAfter: 2s`.

While a run is active, it is re-examined every 2 seconds (`watchInterval`), so timeouts and stuck Pods are noticed without any events. After a run has finished, `collect` calls `dispatch` once more to hand over the freed slot at once. The dispatcher algorithm is in section 4.

**Executor.** `execute` looks at the Pod named `engine.PodName(run.UID, ns, name)`:

| Situation | Action |
|---|---|
| `NodeTest` or `Plugin` deleted | `Error` / `TestNotFound` or `PluginNotFound` |
| Pod not found | `ensurePod` |
| Pod is being deleted | Wait for the next pass |
| Pod phase `Succeeded` or `Failed` | `collect` |
| Container in a fatal waiting state (`ImagePullBackOff`, `InvalidImageName`, `ErrImageNeverPull`, `CreateContainerConfigError`, `CreateContainerError`) | `Error` with the name of that state as `reason`; delete the Pod (unless `--keep-failed-pods`) |
| More than `timeoutSeconds + 15s` has passed since `startedTime` | `TimedOut` / `DeadlineExceeded`; delete the Pod |
| Pod not `Running` for longer than `--pod-start-timeout` | `Error` / `PodStuck`; delete the Pod |

If `startedTime` is empty (the status was never written), the countdown runs from the `creationTimestamp` of the run.

`ensurePod`: the timeout has already expired → `TimedOut`; `attempts ≥ 3` → `Error` / `PodLost`; otherwise `BuildInput` (an error → `Error` / `InvalidParams`), `BuildPod`, a controller reference to the `CheckRun`, `Create`. If the API server rejects the Pod (`Invalid`, `Forbidden`, `BadRequest`: Pod Security Admission, quota, an invalid spec), the run gets `Error` / `PodRejected` at once instead of retries until the timeout. Success or `AlreadyExists` → `attempts++`, a status write.

`collect`: reading the log of the `plugin` container (up to 1 MiB, a 15 s deadline on the stream); on a read error it retries, and after `timeoutSeconds + 30s` (`logGrace`) → `Error` / `LogsUnavailable`. `engine.Outcome` (`Terminated`, `ExitCode`, `TerminatedReason`, `PodReason`/`PodMessage`, `Output`) is assembled from the container status, and `engine.Judge` turns it into a phase and a reason; the first matching condition wins:

| # | Condition | Phase / Reason |
|---|---|---|
| 1 | `OutputErr != nil` | `Error` / `LogsUnavailable` |
| 2 | `TerminatedReason == DeadlineExceeded` | `TimedOut` / `DeadlineExceeded` |
| 3 | `TerminatedReason == OOMKilled` | `Error` / `OOMKilled` |
| 4 | The container did not terminate (`!Terminated`) | `Error` / `PodFailed`, the message comes from `PodReason`/`PodMessage` |
| 5 | `ExitCode != 0` | `Error` / `PluginExited` ("... without printing a result" if there is no result) |
| 6 | `ParseResult` returned an error | `Error` / `InvalidOutput` |
| 7 | The plugin returned `Fail` | `Failed` / `CheckFailed`, message = the `summary` of the plugin |
| 8 | `expect` names a metric that is not in the result | `Error` / `MetricMissing` |
| 9 | At least one `expect` is violated | `Failed` / `ExpectationViolated` |
| 10 | Otherwise | `Succeeded` |

`ParseResult` walks the output lines from the end and takes the **last** line that starts with `{`, parses as JSON and contains `status: Pass` or `Fail`. The result must occupy a single line: multi-line JSON is not recognized. Result limits: at most 128 metrics (`engine.MaxResultMetrics`) and a metric name of at most 128 characters (`engine.MaxMetricNameLength`); otherwise `InvalidOutput`. Every `expect` lands in `status.expectations[]` with `actual` and `satisfied`. Row 1 of the table (`OutputErr`) is not filled in `collect`: a log read error is handled before `Judge`.

Then `collect` writes the status (phase, `reason`, `message`, `finishedTime`, `duration`, `result`, `expectations`, `exitCode`; for unsuccessful runs, the output tail `status.log` of up to 4096 bytes, cut on a UTF-8 rune and line boundary), calls `record` (metrics and a Warning Event on the `CheckRun`; the message is truncated to 1000 bytes on a UTF-8 rune boundary), deletes the Pod (for unsuccessful runs, unless `--keep-failed-pods`) and starts `dispatch`.

**Plugin Pod (`engine.BuildPod`).**

| Field | Value |
|---|---|
| `metadata.name`, `metadata.namespace` | `nhe-<uid>`, the namespace of the `CheckRun` |
| `metadata.labels` | `app.kubernetes.io/managed-by: node-health-engine`, `nodehealth.io/managed: true`, `nodehealth.io/trigger: <trigger>`; plus `nodehealth.io/check-run`, `nodehealth.io/test`, `nodehealth.io/node`, `nodehealth.io/plugin` if their values are valid label values (≤63) |
| `spec.nodeName` | `spec.node` of the run: the Pod is pinned to the node, the scheduler does not take part |
| `spec.restartPolicy` | `Never` |
| `spec.activeDeadlineSeconds` | `max(timeoutSeconds, 1)`: the kubelet kills the container at the deadline |
| `spec.serviceAccountName`, `automountServiceAccountToken` | From the `Plugin`; the token is mounted when `serviceAccountName` is set (if `automountServiceAccountToken` is not set explicitly) |
| `spec.tolerations` | From the `Plugin`; if empty, `operator: Exists` (all taints) |
| `spec.hostNetwork`, `priorityClassName`, `imagePullSecrets`, `volumes` | From the `Plugin` as is |
| Container `plugin`: `image`, `command`, `args`, `volumeMounts` | From the `Plugin` |
| `env` | First `spec.pod.env` from the `Plugin`, then the engine's `NHE_*`: a variable of the same name from the `Plugin` cannot override `NHE_*` |
| `resources` | From the `Plugin`; if `requests`/`limits` are not set, `10m`/`16Mi` and `1`/`256Mi` |
| `securityContext` | From the `Plugin`; if not set, `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile: RuntimeDefault` |

### 3.5 NodeHealthReconciler

**Watches.**

| Source | What is enqueued | Predicate / mapping |
|---|---|---|
| `NodeHealth` | the object itself (cluster-scoped, name = node name) | - |
| `Node` | the `NodeHealth` with the same name | `nodeUpdatesOnly` |
| `NodeTest` | the `NodeHealth` of every node in the `status.nodes[]` of the test | - |

**Reconcile step by step.**

1. `Get` the `Node`. `NotFound` → `engine.DeleteNodeHealth` (drop the metric series) and delete the leftover `NodeHealth` with that name (a safety net for the case that the GC has not done its job yet).
2. `List` all `NodeTest` objects. For every test whose `status.nodes[]` contains this node: an element of `status.checks[]` (`namespace`, `name`, `verdict`, `failing`, `since`, `lastRunTime`, `summary`, `metrics`), `tests++`; `failing` → `failing++` and `plan.AddAction(actions, namespace, name)`; otherwise `verdict == Pass` → `passing++`, `verdict == Error` → `errored++`. `lastEvaluatedTime` is the maximum of `lastRunTime`.
3. Sort `checks` by `namespace`, `name`; `status.kubelet = engine.KubeletState(node)`; `health`, `reason`, `message` come from `engine.AssessHealth` (section 7).
4. `engine.PlanNode`; on `changed`, patch the `Node` with the optimistic lock (section 6).
5. `NodeHealth`: `NotFound` → `Create` (the labels `nodehealth.io/managed: true`, `nodehealth.io/node`, an owner reference to the `Node`) and then `Status().Update` (the API server drops status on create); otherwise, if the status differs, `Status().Update` and `announce`. For every action skipped because of an invalid value (`plan.Invalid`), a Warning Event `InvalidAction`, on every reconcile until the cause is removed.
6. `engine.SetNodeHealth` to update the metric.

`announce` emits an Event `Node<Health>` when the health **changes** (the initial assessment produces no event): `NodeHealthy` is Normal, `NodeDegraded`, `NodeUnhealthy`, `NodeUnknown` are Warning; message = `<reason>: <message>`.

## 4. Очередь и конкурентность

### 4.1 Машина состояний `CheckRun`

```text
(нет status) -> Pending -> Running --> Succeeded   verdict Pass
                              |-----> Failed       verdict Fail
                              |-----> Error        verdict Error
                              `-----> TimedOut     verdict Error
```

- Пустой `status.phase` индексируется и трактуется как `Pending` (`IndexCheckRunPhase`, `IsActive`).
- Активный запуск (`engine.IsActive`): фаза `""`, `Pending` или `Running` и пустой `deletionTimestamp`. Только активные занимают бюджет и попадают в `status.active` теста.
- Финальные фазы (`Succeeded`, `Failed`, `Error`, `TimedOut`) не меняются; `CheckRunPhase.Verdict()` отображает их в вердикт ноды.

### 4.2 Бюджет

```text
G = --max-concurrent-runs        (глобальный лимит; 0 = без лимита)
N = --max-concurrent-per-node    (лимит на ноду;     0 = без лимита)
T = NodeTest.spec.maxConcurrentRuns (лимит на тест;  0 = без лимита)

Fits(run)  <=>  (G == 0  или  R        < G)
            и  (N == 0  или  R_node   < N)      для run.spec.node
            и  (T == 0  или  R_test   < T)      для run.namespace/spec.test

Reserve(run):  R += 1;  R_node += 1;  R_test += 1
```

`R` — число активных `Running`-запусков всего, `R_node` — на конкретной ноде, `R_test` — у конкретного `NodeTest`. `T` берётся из *текущих* настроек теста.

### 4.3 Проход диспетчера

```text
dispatch():
  lock(dispatchMu)                                   # один проход на процесс
  pending = List(CheckRun, status.phase == Pending)
  running = List(CheckRun, status.phase == Running)
  SetActive(len(pending), len(running))              # снимок для метрики

  inFlight = { r in pending : key(r) in admittedInFlight }   # диспетчеризованы, но кэш ещё
  admittedInFlight -= ключи, которых нет среди pending       # не показал их Running (или финал)

  budget = NewBudget(G, N)
  for r in running, IsActive(r), r not in inFlight:  budget.Add(r, T(test(r)))
  for r in inFlight:                                 budget.Add(r, T(test(r)))

  candidates = [ r in pending : IsActive(r) и r not in inFlight и test(r) существует ]
                # у кого NodeTest удалён — сразу Error/TestNotFound
  SortPending(candidates)        # priority по убыванию, creationTimestamp по возрастанию, namespace, name

  for c in candidates (по порядку):
    if not budget.Fits(c.run, c.MaxConcurrent): continue     # не влез — пропускаем
    Plugin теста не найден              -> Error/PluginNotFound, continue
    BuildInput(...) вернул ошибку       -> Error/InvalidParams,   continue
    adopt(run, test)                    # controller owner = NodeTest, если его нет; неудача только логируется
    start(run):  Running, startedTime, queueDuration, priority, plugin, image
                 конфликт записи        -> continue
    budget.Reserve(c.run, c.MaxConcurrent)
    admittedInFlight += key(run);  admitted[key(run)] = run
  return admitted
```

Свойства:

- **Порядок.** `engine.SortPending`: `priority` по убыванию → `metadata.creationTimestamp` по возрастанию (FIFO) → `namespace` → `name`. Стабильная сортировка.
- **Нет блокировки головы очереди.** Кандидат, не влезший в бюджет, пропускается; следующие за ним (в том числе с меньшим приоритетом) запускаются, если для них место есть.
- **Лимиты не превышаются при параллельных reconcile.** `dispatchMu` сериализует проходы, а `admittedInFlight` заряжает в бюджет запуски, диспетчеризованные этим процессом, до того как кэш увидит их `Running`, и не даёт диспетчеризовать их повторно.
- **Когда выполняется.** При каждом reconcile `CheckRun`, который ещё не `Running` (фаза `""` или `Pending`: событие создания/обновления и тик 2 с; reconcile `Running`-запуска диспетчер не вызывает), а также сразу после `collect`. Каждый `Pending`-запуск каждые 2 секунды провоцирует полный проход — при очень глубокой очереди это квадратичная работа по спискам (`List` + сортировка на каждый reconcile); это известная плата текущего дизайна.
- **Метрика — снимок.** `node_health_engine_check_runs_active` публикуется в начале прохода и в `finish`; проход, который диспетчеризует все `Pending`, оставит «Pending: N» до следующего прохода.

## 5. Планировщик

### 5.1 Расписание

`engine.ParseSchedule` → `cron.ParseStandard` из `robfig/cron/v3`: 5 полей (минута, час, день месяца, месяц, день недели), дескрипторы `@yearly`/`@annually`, `@monthly`, `@weekly`, `@daily`/`@midnight`, `@hourly`, `@every <duration>`; необязательный префикс `CRON_TZ=<зона>` (или `TZ=`). Без префикса — локальная зона процесса менеджера. Ошибка разбора → `Ready=False` / `InvalidSchedule`, планирование останавливается, триггер-аннотация продолжает работать.

Для `@every` `Next(t) = t + interval` (robfig `ConstantDelaySchedule`): интервал отсчитывается от переданного момента, а не от сетки прошедших слотов.

### 5.2 Какой слот запускать

```text
dueSlot(sched, test, status, now):
  если test.suspend:                                          нет слота
  если status.lastScheduleTime == nil и не test.deferFirstRun:
      slot = MissedSlot(sched, test.creationTimestamp, now)
      вернуть slot, если он найден, иначе now                 # новый тест запускается сразу
  earliest = status.lastScheduleTime, иначе test.creationTimestamp
  если test.startingDeadlineSeconds > 0:
      earliest = max(earliest, now - startingDeadlineSeconds)
  вернуть MissedSlot(sched, earliest, now)
```

- Новый тест (без `deferFirstRun`) запускается при первом reconcile; если с момента создания уже прошёл слот — первым запуском становится этот слот, чтобы сохранить фазу расписания.
- `suspend` останавливает только cron-запуски.
- `startingDeadlineSeconds` сужает окно поиска: слоты старше дедлайна не запускаются. Для `@every` дедлайн должен быть не меньше интервала: `Next(earliest) = earliest + interval`, и при `startingDeadlineSeconds < interval` условие «слот в окне» не выполнится никогда.

### 5.3 `MissedSlot`: бисекция

```text
MissedSlot(sched, earliest, now) -> (slot, найден):
  lo, hi = trunc_to_second(earliest), trunc_to_second(now)
  если sched.Next(lo) > now:  вернуть (найден = false)        # первый слот за earliest ещё впереди
  пока hi - lo > 1s:
      mid = trunc_to_second(lo + (hi - lo) / 2)
      если sched.Next(mid) > now:  hi = mid                   # после mid слотов до now нет
      иначе:                      lo = mid                    # слот после mid существует
  slot = sched.Next(lo)
  вернуть (slot, найден = slot <= now)
```

Инвариант цикла: после `lo` существует слот не позже `now`, а в `[hi, now]` слотов нет. Каждая итерация вдвое уменьшает интервал, поэтому час простоя стоит около 12 вызовов `Next`, год — около 26, вместо одного вызова на каждый пропущенный слот. Целые секунды нужны потому, что `@every` округляет от наносекундной части аргумента; итоговый `slot` проверяется против неусечённого `now`.

Примеры:

| Расписание | `lastScheduleTime` | `now` | Результат |
|---|---|---|---|
| `*/5 * * * *` | 12:00 | 12:43 | один запуск на слот 12:40 |
| `*/5 * * * *`, `startingDeadlineSeconds: 120` | 12:00 | 12:43 | слота в окне нет; `nextScheduleTime` = 12:45 |
| `@every 2m` | L | L + 10 мин | catch-up сразу (`slot ≈ now`), сетка отсчитывается заново |
| любой, новый тест | — | — | запуск немедленно (`slot = now`), если с создания не было слота |

### 5.4 Следующий слот и requeue

```text
base  = status.lastScheduleTime, иначе test.creationTimestamp
next  = NextSlot(sched, base)
если next <= now:  next = NextSlot(sched, now)        # пропущенные слоты не показывать как будущие
status.nextScheduleTime = next                        # пусто при suspend или невалидном расписании
requeue = clamp(next - now + 1s, 1s, 1h)
```

Событийные watch'и (раздел 3.3) покрывают остальное: изменение нод, плагина, запусков или аннотации запускает reconcile немедленно.

## 6. Действия на нодах

### 6.1 План

```text
NodePlan.AddAction(actions, namespace, name):
  taint (если actions.taint задан):
      value  = actions.taint.value  иначе "<namespace>.<name>"
               (длиннее 63 символов -> первые 54 + "." + hash8)
      effect = actions.taint.effect иначе NoSchedule
      значение не проходит IsValidLabelValue -> план.Invalid += причина, действие пропущено
      иначе добавить (key, value, effect), если такой пары (key, effect) ещё нет
  label (если actions.label задан):
      value  = actions.label.value иначе "failing"
      значение не проходит IsValidLabelValue -> план.Invalid += причина, пропуск
      labels[key] = value, если ключа ещё нет (первый тест выигрывает)
```

План строится только из тестов, по которым нода **`failing`** (порог достигнут), а не просто с последним вердиктом `Fail`. Два теста с одинаковыми `key` и `effect` схлопываются в один taint. CRD дополнительно проверяет `value` паттерном корректного label value, так что `plan.Invalid` — страховка: пропущенное действие не мешает обновлять `NodeHealth` и патчить ноду, а о каждой причине выпускается Warning-Event `InvalidAction`.

### 6.2 `PlanNode`: чужое сохраняется, своё заменяется

```text
taints = [t in node.spec.taints : not IsOwnedKey(t.key)]  ++  plan.taints
         отсортировать по (key, effect)
labels = { k: v in node.labels : not IsOwnedKey(k) }  объединённые с plan.labels
changed = not equalTaints(node.spec.taints, taints)
          или ownedLabels(node.labels) != ownedLabels(labels)
```

`equalTaints` сравнивает мультимножество `(key, effect, value)` без учёта порядка; `timeAdded` игнорируется — API server проставляет его для `NoExecute`-taint'ов, и сравнение с ним начинало бы бесконечный цикл патчей.

### 6.3 Патч с optimistic lock

```go
previous := node.DeepCopy()
node.Spec.Taints = taints
node.Labels = labels
r.Patch(ctx, &node, client.MergeFromWithOptions(previous, client.MergeFromWithOptimisticLock{}))
```

- **Merge patch** (RFC 7386) от `previous` к изменённому объекту содержит только то, что действительно поменялось: для `metadata.labels` это по-ключевое слияние (чужие ключи не упоминаются и не затираются), для `spec.taints` — атомарный список, который заменяется целиком.
- **`MergeFromWithOptimisticLock`** добавляет в тело патча `metadata.resourceVersion` из `previous`: если `Node` успел измениться между чтением из кэша и патчем (kubelet пишет conditions каждые несколько секунд, другие контроллеры ставят свои taint'ы), API server ответит `409 Conflict`.
- **Конфликт → requeue.** `requeueOnConflict` превращает его в повтор через миллисекунду, уже по свежим данным из кэша. Поэтому чужие taint'ы и label'ы не теряются: они читаются из той же версии объекта, на которую наложен lock, а любая гонка заканчивается конфликтом, а не потерянным обновлением.

Следствия, о которых стоит помнить:

- Любой `nodehealth.io/*` на ноде, не входящий в план текущих `failing`-тестов, удаляется на следующем reconcile — в том числе добавленный вручную.
- Ручное снятие taint'а движка бесполезно, пока тест `failing`: он вернётся.
- Когда нода перестаёт быть `failing` или тест (или его `spec.actions`) удалён, действия снимаются сами. `suspend` их не снимает: новые запуски останавливаются, а `failing` держится до ближайшего успешного запуска.
- Без работающего движка `nodehealth.io/*` остаётся на нодах — снимать вручную (см. [runbook](runbook.md)).

## 7. Агрегация NodeHealth

Счётчики `NodeHealth.status` по каждой паре (тест, нода) попадают ровно в одну корзину: `failing` (нода `failing` по тесту), `passing` (вердикт `Pass` и не `failing`), `errored` (вердикт `Error` и не `failing`) — либо никуда, если завершённых запусков ещё не было. Поэтому в фазе восстановления (`failing: true`, последний запуск `Pass`) тест считается `failing`, а не `passing`.

`engine.AssessHealth` — первое совпавшее условие:

| # | Условие | Health | Reason | Message |
|---|---|---|---|---|
| 1 | kubelet не Ready | `Unhealthy` | `NodeNotReady` | the kubelet reports Ready=False |
| 2 | `failing > 0` и `passing == 0` | `Unhealthy` | `FailingTests` | N of M tests failing, none passing |
| 3 | (`failing > 0` или `errored > 0`) и `passing == 0` | `Unknown` | `TestErrors` | N of M tests erroring, none evaluated |
| 4 | `failing > 0` (и `passing > 0`) | `Degraded` | `FailingTests` | P passing, F failing, E erroring of T tests |
| 5 | `errored > 0` (и `passing > 0`) | `Degraded` | `TestErrors` | та же строка |
| 6 | `passing > 0` | `Healthy` | `AllTestsPassing` | all N evaluated tests passing |
| 7 | `tests == 0` | `Unknown` | `NoTests` | no NodeTest targets the node |
| 8 | иначе | `Unknown` | `NotEvaluated` | no test has finished on the node yet |

`engine.KubeletState` читает `Node` без запуска плагинов: `ready` (condition `Ready` равна `True`), `unschedulable` (`spec.unschedulable`), `taints` (число taint'ов), `conditions[]` — `"Type=Status"` каждой condition, которая не в норме; для `MemoryPressure`, `DiskPressure`, `PIDPressure`, `NetworkUnavailable` норма — `False`, для остальных — `True`.

## 8. Константы и тайминги

| Константа | Значение | Где | Смысл |
|---|---|---|---|
| `watchInterval` | 2 s | `checkrun_controller.go` | Период пересмотра активного запуска |
| `podGrace` | 15 s | `checkrun_controller.go` | Сколько ждать Pod после `timeoutSeconds`, прежде чем объявить `TimedOut` |
| `logGrace` | 30 s | `checkrun_controller.go` | Сколько retry'ить чтение лога завершённого Pod'а, прежде чем объявить `LogsUnavailable` |
| чтение лога | 15 s | `readLogs` | Дедлайн на поток логов |
| `maxLogBytes` | 1 МиБ | `checkrun_controller.go` | Сколько вывода Pod'а читается |
| `logTailBytes` | 4096 | `checkrun_controller.go` | Хвост вывода в `status.log` неуспешного запуска |
| `maxPodAttempts` | 3 | `checkrun_controller.go` | Сколько Pod'ов создаётся на один запуск |
| сообщение Event | 1000 байт | `record` | Warning на `CheckRun` обрезается по границе руны |
| `MaxResultMetrics` | 128 | `result.go` | Максимум метрик в результате плагина |
| `MaxMetricNameLength` | 128 | `result.go` | Максимум длины имени метрики |
| `maxParamsFileSize` | 4 МиБ | `pkg/sdk/sdk.go` | Лимит файла `--params-file` |
| `deadlineGrace` | 5 s | `pkg/sdk/run.go` | Сколько `sdk.Main` ждёт check после дедлайна |
| `nameMaxLength` | 253 | `names.go` | Лимит DNS-subdomain |
| `PodPrefix` | `nhe-` | `names.go` | Префикс имени Pod плагина |
| `ContainerName` | `plugin` | `names.go` | Имя контейнера плагина |
| `OwnedPrefix` | `nodehealth.io/` | `names.go` | Префикс, принадлежащий движку на нодах |
| leader election ID | `b0f3540e.nodehealth.io` | `cmd/main.go` | — |

Флаги, значения по умолчанию и их смысл — в [README](../README.md#очередь-и-конкурентность).

## 9. Сбои и рестарты

- **Рестарт менеджера.** `Pending`-запуски остаются в etcd. Для `Running`-запуска Pod ищется по детерминированному имени `nhe-<uid>`: на месте — исполнитель продолжает следить; исчез — Pod пересоздаётся (`attempts++`, не больше 3). Пропущенный слот отрабатывается одним catch-up'ом; состояние нод и план действий пересчитываются из истории.
- **Leader election.** `--leader-elect` выключен по умолчанию в бинарнике, включён в Kustomize-манифестах и Helm chart'е; ID `b0f3540e.nodehealth.io`. Реплики без leader'а простаивают. pprof-сервер запускается на каждой реплике (`NeedLeaderElection() == false`).
- **Ошибки API.** Возвращаются из `Reconcile` → backoff controller-runtime; `409 Conflict` → requeue через 1 мс.
- **Терминальные ошибки Pod'а.** `Invalid`/`Forbidden`/`BadRequest` на `Create` сразу дают `Error` / `PodRejected`; фатальные waiting-причины — `Error` с именем причины; превышение `timeoutSeconds` — `TimedOut`.
- **Нода удалена.** `NodeHealth` уходит через owner reference; если GC задержался, `NodeHealthReconciler` удаляет его сам и снимает ряды метрик.
- **Тест удалён.** Его запланированные запуски уходят каскадом — вместе с ручными `CheckRun`, которые уже диспетчеризованы (и потому усыновлены тестом); ручной запуск, ещё стоявший в очереди, при попытке диспетчеризации получает `Error` / `TestNotFound`.
- **Нода NotReady.** NodeHealth сразу `Unhealthy` / `NodeNotReady` независимо от тестов; запуски на ней будут ждать Pod, пока не сработает `--pod-start-timeout` (`PodStuck`) или `timeoutSeconds + 15s` (`TimedOut`).

## 10. Наблюдаемость

| Метрика | Где обновляется | Когда |
|---|---|---|
| `node_health_engine_check_runs_total` | `engine.ObserveRun` | `record` — запуск достиг финальной фазы (в т. ч. решённой движком) |
| `node_health_engine_check_run_duration_seconds` | `engine.ObserveRun` | там же |
| `node_health_engine_check_run_queue_seconds` | `engine.ObserveDispatch` | `start` — запуск диспетчеризован |
| `node_health_engine_check_runs_active` | `engine.SetActive` | начало прохода диспетчера и `finish` |
| `node_health_engine_node_verdict` | `engine.SetTestStates` | конец reconcile `NodeTest` (ряды теста заменяются целиком) |
| `node_health_engine_plugin_metric` | `engine.SetTestStates` | там же — по `status.nodes[].metrics` |
| `node_health_engine_node_health` | `engine.SetNodeHealth` | конец reconcile `NodeHealth` |
| `node_health_engine_dispatch_capacity` | `engine.SetDispatchCapacity` | старт контроллера `checkrun` |

`DeleteTest` и `DeleteNodeHealth` снимают ряды удалённых тестов и нод. Полная таблица метрик с лейблами и примерами PromQL — в [README](../README.md#наблюдаемость-и-метрики-prometheus); готовые алерты — `config/prometheus/alerts.yaml`.

Логи — zap через controller-runtime; диагностические сообщения `V(1)` (`Dispatched CheckRun`, `Scheduled CheckRuns`), ошибки — `log.Error`. Events перечислены в разделе 3 и в [README](../README.md#events).
