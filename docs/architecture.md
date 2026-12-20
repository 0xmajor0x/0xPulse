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

The controllers read objects from the controller-runtime cache and write to the API server. Between a write and the arrival of the watch event in the cache, the cache still serves the old version: a reconcile that follows right after the write may read a stale `resourceVersion`, and its write ends with `409 Conflict`. Four rules protect against this:

1. **A conflict is a requeue, not an error.** All four `Reconcile` methods wrap the inner `reconcile` in `requeueOnConflict`: `apierrors.IsConflict` turns into `ctrl.Result{RequeueAfter: time.Millisecond}`; by the next pass the cache has caught up.
2. **After a write, work with the mutated object.** `dispatch` returns the updated objects in `admitted`, and `reconcile` continues with them without re-reading the run from the cache.
3. **Account for your own writes that the cache does not see yet.** The dispatcher remembers the keys of the dispatched runs in `admittedInFlight` and charges them to the budget even while the cache still lists them as `Pending` (section 4).
4. **Do not hand a stale copy a fresh `resourceVersion`.** A write that follows another write on the same object carries the version the first one returned. The refusal of `--manual-runs-targets-only` is therefore written before the owner patch of the run and not after it (section 4.3): a copy of the run from before the patch has no owner, the patch would give that copy the current version, and the refusal would be recorded a second time.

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

Every controller reference is written with `blockOwnerDeletion: false` (`setControllerOwner`): under the `OwnerReferencesPermissionEnforcement` admission plugin (on by default on OpenShift) an owner reference that blocks deletion demands the `update` verb on the `finalizers` subresource of the owner, which the generated role does not grant, while the engine has no finalizer and never deletes in the foreground, so the ordering guarantee the field buys is not needed and the garbage collector cascades the deletions all the same.

A manual `CheckRun` has no owner reference when it is created. At dispatch the engine makes its `NodeTest` the controller owner (`adopt`, called in the candidate loop of `dispatch` and again on every pass of the executor while the run is active; `setOwner` is the patch itself, a failure of it is logged and costs the run nothing), so the adopted run also goes away with the test. A run that `--manual-runs-targets-only` refuses (section 4.3) gets the same owner right after the refusal. A run that already has a different controller is left alone. A final run that still has no controller owner is adopted once more on its next reconcile, as long as its NodeTest exists (`adoptFinal`); the error of the patch is returned, so the retry comes back with the backoff of the controller, and only a run whose NodeTest is gone stays ownerless, because a retry could never succeed.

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

**Watches.**

| Source | What is enqueued | Predicate / mapping |
|---|---|---|
| `Plugin` | the object itself | - |
| `NodeTest` | the Plugin of `spec.plugin` in the namespace of the test; on a repoint also the Plugin the test left | `nodeTestToPlugins`: create and delete pass; an update passes only when `metadata.generation` changed, and then the Plugin of the old and of the new `spec.plugin` are enqueued, deduplicated. Status writes of a test reach this controller never |

Plugins need no reconcile to work: every `CheckRun` resolves its `Plugin` at dispatch and once more on every `execute`, so a change of the image or the command already applies to the next run, without a controller restart. The NodeTest watch exists only for the report below: without it `status.tests` would be stale from the first `NodeTest` on, because nothing else reconciles a Plugin. The mapping is a `handler.Funcs` rather than `EnqueueRequestsFromMapFunc`, because a plain mapping sees only the new object of an update and would miss the Plugin a repointed test left. The controller only reports:

1. `Get` the plugin.
2. List the `NodeTest` objects of the same namespace with `spec.plugin == name` (`NodeTestPluginIndex`).
3. New status: `observedGeneration`, `image` (`spec.pod.image`), `tests` (the number of tests) and the condition `Ready=True` / `Accepted`.
4. Event `PluginUpdated` (Normal) if the previous `status.image` is not empty and differs from the new one. The event is recorded after the status write of step 5 succeeded (or no write was needed), so a conflict or a failed write does not repeat it (#118, #156).
5. `Status().Update`, only if the status changed.

A change of `status.tests` emits no event of its own: `PluginUpdated` announces an image change of the Plugin and nothing else.

### 3.3 NodeTestReconciler

**Watches.**

| Source | What is enqueued | Predicate / mapping |
|---|---|---|
| `NodeTest` | the object itself | - |
| `CheckRun` | `{namespace, spec.test}` | `checkRunPhaseChanged`: an update passes when `status.phase` moved; create and delete events pass (`UpdateFunc` is the only function set) |
| `Plugin` | the tests with `spec.plugin == name` in the namespace of the plugin | `ResourceVersionChangedPredicate` |
| `Node` | all `NodeTest` objects | `nodeUpdatesOnly` |
| timer | the object itself | `RequeueAfter` until the next slot |

`nodeUpdatesOnly` drops the `Node` update events whose `nodeFingerprint` has not changed: `spec.unschedulable`, the taints (`key=value:effect`), the sorted labels and the `condition Type:Status`, without the timestamps. The kubelet updates the conditions every few seconds; without the predicate every such heartbeat update would reconcile all the tests. A fingerprint change (for example, the engine itself added a taint) enqueues **all** `NodeTest` objects and the `NodeHealth` of that node; this is the price of the current design.

`checkRunPhaseChanged` drops the `CheckRun` update events whose `status.phase` has not moved. Everything the NodeTest status takes from a run moves with its phase or with the run itself: `nodeStates` (and the transition Events built from it) reads only finished runs, whose phase, verdict, summary and metrics are written in the same status update that gave them their final phase, and the engine never touches a final run again; `status.active` counts the active phases; and the GC deletes runs, which passes as a delete event. A status write that leaves the phase alone happens inside the engine (the `attempts` counter of a running run grows when its Pod is recreated) and changes none of these. Without the predicate every dispatch-related write of a deep queue would reconcile all the tests.

**Reconcile step by step.**

1. `Get`. `NotFound` → `engine.DeleteTest` (drop the metric series) and exit.
2. `List` all `Node` objects; `List` the `CheckRun` objects by `CheckRunTestIndex` in the namespace of the test; `Get` the plugin.
3. `settings := engine.SettingsOf(test)`, `targets := engine.SelectNodes(nodes, spec)`, `before := indexStates(status.nodes)`: a snapshot for the transition Events.
4. Copy the status; `observedGeneration = generation`, and when the Plugin was found `observedPluginResourceVersion = plugin.resourceVersion`: the NodeTest controller and the dispatcher read Plugins from the same cache of the manager, so once that field equals the `resourceVersion` of a changed Plugin, a `CheckRun` created afterwards cannot be dispatched with the Plugin as it was before (a missing Plugin leaves the last value).
5. **Scheduling.** `engine.ParseSchedule`. On an error: `scheduleErr`, `nextScheduleTime = nil`, no runs are created. Otherwise `dueSlot` (section 5); if a slot is due: `createRuns(..., TriggerSchedule, RunName)`, `lastScheduleTime = slot`. Then, if not `suspend`, `nextScheduleTime` is the first slot after `lastScheduleTime` (or after `creationTimestamp` if there were no slots yet); if it turned out not to be in the future (slots skipped because of `startingDeadlineSeconds`), the first slot after `now`. `requeue = clamp(next - now + 1s, 1s, 1h)`.
6. **Trigger.** An annotation `nodehealth.io/trigger` with a value different from `status.lastTrigger` → `createRuns(..., now, TriggerByEvent, TriggerRunName)`, `status.lastTrigger = nonce`, Event `Triggered` (unless `disableEvents`). It works under `suspend` and with an invalid schedule too. The runs the slot created in step 5 are already on the list, so a trigger that meets a due slot follows `concurrencyPolicy` against the run of that slot: `Forbid` skips the trigger and consumes the nonce anyway, `Replace` deletes the run of the slot, `Allow` keeps both.
7. `status.nodes = nodeStates(targets, runs, settings)`: for each target, `SortRuns` + `DeriveNodeState`; `status.summary = engine.Summarize(...)`; `status.active` is the number of active runs. The trim of `TrimNodeStates` caps the list at 1000 entries (`MaxStatusNodes`) and at 1 MiB of JSON (`MaxStatusNodesBytes`): the size of an entry is its marshaled JSON, about 19 KB at the worst case of a full-size summary and 128 long metric names, so a metric-heavy plugin is cut by size long before the count cap. Without the byte budget the status write failed with `Request entity too large` - an error, not a conflict - and the status never moved again (#80, reopened as #114). `nodesOmitted` counts what either cap left out; the summary and the metrics registry are computed from the full derivation.
8. `setConditions`: `Ready` and `Expectations`.
9. Transition Events `transitionsOf` computes (unless `disableEvents`), after the trim that fills `status.nodes` and only over the nodes the status lists: a node the status leaves out records nothing, in either direction, so its events cannot repeat on every reconcile, and a node the previous status did not list is reported as new only when the previous status left nothing out (`status.nodesOmitted` was zero) (#97). `record` makes the `Eventf` calls once the status write below has made their cause durable or no write was needed (#118).
10. **GC.** `prune(runs, keep)`, where `keep = engine.RetentionLimit(historyLimit, failureThreshold, successThreshold)`.
11. `Status().Update` if the status differs; `engine.SetTestStates` to update the metrics.

`createRuns`, for each target node: collect the active runs of the test on it; a run with the same name is skipped (a retry of the slot); then `concurrencyPolicy` applies: `Forbid` skips the node, `Replace` deletes the active run, `Allow` does nothing; create a `CheckRun` with the labels `nodehealth.io/managed: true`, `nodehealth.io/test`, `nodehealth.io/node` (the last two with the test name / node name as the value, or empty if the name fails the label value check, for example when it is longer than 63 characters) and a controller reference to the test; `AlreadyExists` is a success. `scheduledTime` is filled in only for `trigger: Schedule`. It returns the runs it created (the objects as created, their status still empty), and `reconcile` appends them to the list of this write before the trigger is evaluated (issue #106).

**Conditions.**

| Condition | `True` | `False`, reason | Note |
|---|---|---|---|
| `Ready` | `Ready` / runs are scheduled | `InvalidSchedule`, `PluginNotFound`, `NoTargetNodes` (checked in this order) | Diagnostics, not a block: with `PluginNotFound` the runs are still created and fail at dispatch with `PluginNotFound` |
| `Expectations` | `MetricsDeclared` | `UndeclaredMetric` | Checked only if the plugin is found and declares `outputs` |

**Events.**

| Reason | Type | Condition |
|---|---|---|
| `Triggered` | Normal | The `nodehealth.io/trigger` annotation fired |
| `NodeCheckFailed` | Warning | The node became `failing` (it was absent in `before` or was not `failing`); nodes the status omits record nothing (#97) |
| `NodeRecovered` | Normal | It was `failing` in `before` and no longer is; nodes the status omits record nothing (#97) |

All three are suppressed by `spec.actions.disableEvents: true`. They are recorded after the status write that makes their cause durable: a write that conflicts is a requeue, the retry recomputes the events and records them once, so a conflict never repeats an event (#118).

**GC.** Finished runs are sorted by `finishedTime` (newest first), then by name; `keep` runs are retained per node, the rest are deleted. Their Pods go away with them through the owner reference. The list is taken by `spec.test`, so manual runs are also subject to GC, as long as the test exists.

### 3.4 CheckRunReconciler

It combines two roles: the **dispatcher** of the queue (`dispatch`) and the **executor** (`execute`, `ensurePod`, `collect`). Watches: `For(CheckRun)` and `Owns(Pod)` - Pod events enqueue its `CheckRun`.

`reconcile`:

1. `Get`; an object with a `deletionTimestamp` or in a final phase is ignored.
2. If the phase is not `Running` → `dispatch()`. If the pass was throttled by the cooldown: `RequeueAfter: rest of the cooldown + a fixed offset of the run`. If this run is not among the dispatched ones: `RequeueAfter: 2s` (still in the queue, or a write conflict).
3. `execute()`; `RequeueAfter: 2s`.

While a run is active, it is re-examined every 2 seconds (`watchInterval`), so timeouts and stuck Pods are noticed without any events. After a run has finished, `collect` calls `dispatch` once more to hand over the freed slot at once (the cooldown wait is ignored there: the requeues of the waiting runs bring the next pass). The dispatcher algorithm is in section 4.

**Dispatcher.** `dispatch` ends a `Pending` run without creating a Pod when it can never run. In the candidate loop, without waiting for capacity: `Error` / `TestNotFound` (its `NodeTest` is gone) and, while the manager runs with `--manual-runs-targets-only`, `Error` / `NodeNotTargeted` (a run created by hand, `spec.trigger: Manual`, names a node its `NodeTest` does not target) and `Error` / `NotEngineMade` (a run that claims `spec.trigger: Schedule` or `Trigger` without the shape the engine gives its own runs - no name computed from the slot of its `spec.scheduledTime`, or no trigger name for the nonce it would have to carry). When the turn of the run comes in the queue: `Error` / `PluginNotFound` and `Error` / `InvalidParams`. Each is a final phase and gets its Warning Event like any other. The lookups behind the refusals for a missing object (`lookupTest`, `lookupPlugin`, the `Node` read of `refuseUntargeted`) do not take a miss of the informer cache for a deletion: the cache is read first, a `NotFound` is confirmed with one read straight from the API server (`APIReader`), an object that only the API server has is used for this pass and put into the cache of the pass, and the run is refused only when the API server does not have the object either; any other error of that read fails the pass and leaves the run `Pending`.

**Executor.** `execute` reads the `NodeTest` and the `Plugin` of the run through the same confirming read as the dispatcher (`getConfirmed`): a miss of the informer cache is confirmed with the API server, and the run ends `Error` / `TestNotFound` or `PluginNotFound` only when the API server does not have the object either. It then looks at the Pod named `engine.PodName(run.UID, ns, name)`:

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

The `checks[]` of a NodeHealth are **derived from the finished runs of the node**, not copied out of `NodeTest.status.nodes[]`: the reconcile lists the CheckRuns of the node through the `spec.node` field index (all namespaces), groups the finished ones by test and namespace and judges them with `engine.SortRuns` and `engine.DeriveNodeState` under the thresholds of `engine.SettingsOf` - the same derivation the NodeTest controller makes (section 3.3). A test counts for the node when `engine.Targets(node, &test.Spec)` says so, whether or not the node has an entry in the status report of the test, which is capped at 1000 entries (issue #80). The conversion of a CheckRun into an `engine.RunView` is one helper (`runViewOf`) shared with the NodeTest controller.

**Watches.**

| Source | What is enqueued | Predicate / mapping |
|---|---|---|
| `NodeHealth` | the object itself (cluster-scoped, name = node name) | - |
| `Node` | the `NodeHealth` with the same name | `nodeUpdatesOnly` |
| `CheckRun` | the NodeHealth of `spec.node` | `checkRunPhaseChanged`: only phase changes pass, deletions too (a pruned history re-derives the same state) |
| `NodeTest` | create and delete pass; an update passes only when `metadata.generation`, the set of names in `status.nodes[]`, `nodesListed` or `nodesOmitted` changed. The requests are the nodes of the old and the new list, and every NodeHealth when `nodesOmitted > 0`. A status write that moves only verdicts, streaks or summaries wakes nobody: the run behind it already did | `nodeTestEvents` |

**Reconcile step by step.**

1. `Get` the `Node`. `NotFound` → `engine.DeleteNodeHealth` (drop the metric series) and delete the leftover `NodeHealth` with that name (a safety net for the case that the GC has not done its job yet).
2. `List` all `NodeTest` objects and the finished CheckRuns of the node (`CheckRunNodeIndex`). The list of tests is sorted by `namespace`, `name` before anything reads it: the informer cache answers a list in an order that changes from one reconcile to the next, and `AddAction` keeps the first action per key, so without the sort two failing tests that claim the same taint or label key would put a different value on the node every time and wake the whole engine through the node fingerprint (issue #121). For every test that targets the node (`engine.Targets`): the state derived from its runs on the node becomes an element of `status.checks[]` (`namespace`, `name`, `verdict`, `failing`, `since`, `lastRunTime`, `summary`, `metrics`), `tests++`; `failing` → `failing++` and `plan.AddAction(actions, namespace, name)`; otherwise `verdict == Pass` → `passing++`, `verdict == Error` → `errored++`. `lastEvaluatedTime` is the maximum of `lastRunTime`.
3. The listed checks come out of `engine.TrimCheckStates`: the failing checks first, then the rest by `namespace`, `name` - within each group the order of the sorted tests of step 2 - capped at `engine.MaxStatusChecks` (1000) entries and at `engine.MaxStatusNodesBytes` (1 MiB) of marshaled checks, the first entry always kept; `checksListed` and `checksOmitted` say how the list is cut (issue #115, the same cut as `status.nodes[]` of a NodeTest). An uncapped list froze the whole status of a busy node: past about 1.5 MiB the API server refuses the write with "Request entity too large" - an error, not a conflict - and the health, the counters, the events and `node_health` of the node freeze while the taints and labels keep moving. The counters of step 2 and `lastEvaluatedTime` stay the numbers of the full set; `status.kubelet = engine.KubeletState(node)`; `health`, `reason`, `message` come from `engine.AssessHealth` (section 7).
4. `engine.PlanNode`; on `changed`, patch the `Node` with the optimistic lock (section 6).
5. `NodeHealth`: `NotFound` → `Create` (the labels `nodehealth.io/managed: true`, `nodehealth.io/node`, an owner reference to the `Node`) and then `Status().Update` (the API server drops status on create); otherwise, if the status differs, `Status().Update` and `announce`. For every action skipped because of an invalid value (`plan.Invalid`), a Warning Event `InvalidAction`, on every reconcile until the cause is removed.
6. `engine.SetNodeHealth` to update the metric.

`announce` emits an Event `Node<Health>` when the health **changes** (the initial assessment produces no event): `NodeHealthy` is Normal, `NodeDegraded`, `NodeUnhealthy`, `NodeUnknown` are Warning; message = `<reason>: <message>`.

## 4. Queue and concurrency

### 4.1 The `CheckRun` state machine

```text
(no status) -> Pending -> Running --> Succeeded   verdict Pass
                              |-----> Failed       verdict Fail
                              |-----> Error        verdict Error
                              `-----> TimedOut     verdict Error
```

- An empty `status.phase` is indexed and treated as `Pending` (`IndexCheckRunPhase`, `IsActive`).
- An active run (`engine.IsActive`): phase `""`, `Pending` or `Running` and an empty `deletionTimestamp`. Only active runs occupy the budget and are counted in the `status.active` of the test.
- Final phases (`Succeeded`, `Failed`, `Error`, `TimedOut`) do not change; `CheckRunPhase.Verdict()` maps them to the node verdict.

### 4.2 Budget

```text
G = --max-concurrent-runs        (global limit;   0 = unlimited)
N = --max-concurrent-per-node    (per-node limit; 0 = unlimited)
T = NodeTest.spec.maxConcurrentRuns (per-test limit; 0 = unlimited)

Fits(run)  <=>  (G == 0  or   R        < G)
            and (N == 0  or   R_node   < N)      for run.spec.node
            and (T == 0  or   R_test   < T)      for run.namespace/spec.test

Reserve(run):  R += 1;  R_node += 1;  R_test += 1
```

`R` is the number of active `Running` runs in total, `R_node` on one particular node, `R_test` for one particular `NodeTest`. `T` is taken from the *current* settings of the test.

### 4.3 A dispatch pass

```text
dispatch():
  lock(dispatchMu)                                   # one pass per process
  start = clock()
  if cooldown - (start - lastPass) > 0:              # a pass ran less than 500 ms ago
    return no runs, rest of the cooldown             # no list is taken at all
  lastPass = start                                   # the time the pass started:
                                                     # a slow pass is followed at once, a fast
                                                     # one not earlier than the cooldown later
  pending = List(CheckRun, status.phase == Pending)
  running = List(CheckRun, status.phase == Running)
  SetActive(len(pending), len(running))              # snapshot for the metric

  inFlight = { r in pending : key(r) in admittedInFlight }   # dispatched, but the cache has not yet
  admittedInFlight -= keys that are not in pending           # shown them Running yet (or final)

  budget = NewBudget(G, N)
  for r in running, IsActive(r), r not in inFlight:  budget.Add(r, T(test(r)))
  for r in inFlight:                                 budget.Add(r, T(test(r)))

  candidates = []
  for r in pending, IsActive(r), r not in inFlight:
    test(r) is gone                     -> Error/TestNotFound, continue     # can never run: no capacity is waited for
    targets-only check (below)          -> Error/NodeNotTargeted or Error/NotEngineMade, continue  # the same
    adopt(run, test)                    # controller owner = NodeTest if there is none; a failure is only logged,
                                        # and the executor repeats the patch on every pass of the run; once the run
                                        # is final, reconcile adopts it again (adoptFinal) - the retry comes from the
                                        # reconcile that the status write woke, with the backoff of the controller
    candidates += r
  SortPending(candidates)        # priority descending, creationTimestamp ascending, namespace, name

  for c in candidates (in order):
    if not budget.Fits(c.run, c.MaxConcurrent): continue     # does not fit - skipped
    Test plugin not found               -> Error/PluginNotFound, continue
    BuildInput(...) returned error      -> Error/InvalidParams, continue
    start(run):  Running, startedTime, queueDuration, priority, plugin, image
                 write conflict         -> continue
    budget.Reserve(c.run, c.MaxConcurrent)
    admittedInFlight += key(run);  admitted[key(run)] = run
  ObserveDispatchPass(clock() - start)               # the pass counters, once per pass that ran
  return admitted, 0                                 # a throttled call returns (no runs, rest)

  targets-only check, only while the manager runs with --manual-runs-targets-only:
    r.spec.trigger == Manual and node(r.spec.node) is not a target of test(r)
      (listed in excludeNodes, a control-plane node while includeControlPlane is false, or a
      nodeSelector miss; a Node the cache does not know is not a target either)
      -> the status write Error/NodeNotTargeted first, the owner patch after it (rule 4 in 1.4)
    r with any other trigger whose name is not what the engine would compute from its spec
      (a scheduled run is named from the slot of its spec.scheduledTime, a trigger run
      from the nonce it carries as the nodehealth.io/trigger annotation)
      -> Error/NotEngineMade, the same status write; every run the engine did not shape
      is held against the targets or the name, and takes no capacity and gets no Pod
```

Properties:

- **Order.** `engine.SortPending`: `priority` descending → `metadata.creationTimestamp` ascending (FIFO) → `namespace` → `name`. A stable sort.
- **No head-of-line blocking.** A candidate that does not fit into the budget is skipped; the candidates after it (lower priority included) are started if there is room for them.
- **The limits are not exceeded by parallel reconciles.** `dispatchMu` serializes the passes, and `admittedInFlight` charges the runs dispatched by this process to the budget before the cache sees them `Running`, and prevents dispatching them again.
- **A run that can never run takes no capacity.** `TestNotFound`, `NodeNotTargeted` and `NotEngineMade` are decided in the candidate loop: such a run never becomes a candidate. The refusal is a status write like any other in a pass: when it conflicts the run stays `Pending` and is refused on its next tick, and it never holds up the other candidates.
- **The targets-only flag is not a security boundary.** Under the flag every run the engine did not shape is refused (`NotEngineMade`), but the shape is no secret: the run name is a deterministic function of public fields and, for a trigger run, of the nonce whoever creates the run picks itself, so a hand-made run can carry the shape of an engine-made one. A run that is already `Running` is not touched either.
- **When it runs.** On every reconcile of a `CheckRun` that is not `Running` yet (phase `""` or `Pending`: a create/update event and the 2 s tick; the reconcile of a `Running` run does not call the dispatcher), and also right after `collect`. A cooldown of 500 ms under `dispatchMu` keeps this at two passes a second per manager process, whatever the number of waiting runs: a call inside the cooldown takes no list at all and returns the remaining wait, and the calling reconcile comes back after that wait plus a fixed offset of the run (FNV-1a over namespace and name, modulo the watch interval), so the throttled runs do not arrive as one burst. A pass that ran and admitted nothing still sends the run back with the 2 s tick, and `collect` ignores the wait.
- **The cooldown costs a little latency, not correctness.** A slot that frees is refilled by the requeues of the waiting runs within one cooldown plus one offset, so between 0.5 s and 2.5 s, and the refusals of a pass (`TestNotFound`, `NodeNotTargeted`, `NotEngineMade`, `PluginNotFound`, `InvalidParams`) are only delayed by it, never skipped.
- **The metric is a snapshot.** `node_health_engine_check_runs_active` is published at the start of a pass and by the final reconcile of a run, which repeats until the informer cache stopped listing the run; a pass that dispatches all `Pending` runs leaves "Pending: N" until a run finishes or the next pass. The passes themselves are counted in `node_health_engine_dispatch_passes_total` and timed in `node_health_engine_dispatch_duration_seconds` (section 8).

## 5. Scheduler

### 5.1 Schedule

`engine.ParseSchedule` → `cron.ParseStandard` from `robfig/cron/v3`: 5 fields (minute, hour, day of month, month, day of week), the descriptors `@yearly`/`@annually`, `@monthly`, `@weekly`, `@daily`/`@midnight`, `@hourly`, `@every <duration>`; an optional prefix `CRON_TZ=<zone>` (or `TZ=`). Without the prefix, the local zone of the manager process. A parse error → `Ready=False` / `InvalidSchedule`: scheduling stops, the trigger annotation keeps working. The same for an expression without an occurrence in the five years after now (`0 0 31 2 *`): the cron library reports the zero time for it, and without the check such a test would be retried every second. A prefix that carries no zone, no space behind it or no expression is rejected by `ParseSchedule` before the library sees it — the library slices the zone out of the spec and panics when the separator is missing — and the parser itself runs behind a recover that turns a panic into the same error: `ParseSchedule` never panics.

For `@every`, `Next(t) = t + interval` (robfig `ConstantDelaySchedule`): the interval is counted from the passed moment, not from the grid of past slots.

### 5.2 Which slot to run

```text
dueSlot(sched, test, status, now):
  if test.suspend:                                              no slot
  if status.lastScheduleTime == nil and not test.deferFirstRun:
      slot = MissedSlot(sched, test.creationTimestamp, now)
      return slot if one is found, else now                 # a new test runs immediately
  earliest = status.lastScheduleTime, else test.creationTimestamp
  if test.startingDeadlineSeconds > 0:
      earliest = max(earliest, now - startingDeadlineSeconds)
  return MissedSlot(sched, earliest, now)
```

- A new test (without `deferFirstRun`) runs on the first reconcile; if a slot has already passed since its creation, that slot becomes the first run, to preserve the phase of the schedule.
- `suspend` stops only the cron runs.
- `startingDeadlineSeconds` narrows the search window: slots older than the deadline are not run. For `@every` the deadline must be at least the interval: `Next(earliest) = earliest + interval`, and with `startingDeadlineSeconds < interval` the "slot within the window" condition is never met.

### 5.3 `MissedSlot`: bisection

```text
MissedSlot(sched, earliest, now) -> (slot, found):
  lo, hi = trunc_to_second(earliest), trunc_to_second(now)
  if sched.Next(lo) > now:  return (found = false)            # the first slot after earliest is still ahead
  while hi - lo > 1s:
      mid = trunc_to_second(lo + (hi - lo) / 2)
      if sched.Next(mid) > now:    hi = mid                   # no slots after mid up to now
      else:                       lo = mid                    # a slot after mid exists
  slot = sched.Next(lo)
  return (slot, found = slot <= now)
```

Loop invariant: after `lo` a slot exists that is not later than `now`, and there are no slots in `[hi, now]`. Every iteration halves the interval, so an hour of downtime costs about 12 `Next` calls and a year about 26, instead of one call per missed slot. Whole seconds are needed because `@every` rounds from the nanosecond part of the argument; the final `slot` is checked against the untruncated `now`.

Examples:

| Schedule | `lastScheduleTime` | `now` | Result |
|---|---|---|---|
| `*/5 * * * *` | 12:00 | 12:43 | one run for the 12:40 slot |
| `*/5 * * * *`, `startingDeadlineSeconds: 120` | 12:00 | 12:43 | no slot within the window; `nextScheduleTime` = 12:45 |
| `@every 2m` | L | L + 10 min | catch-up at once (`slot ≈ now`), the grid starts over |
| any, new test | - | - | a run immediately (`slot = now`) if there was no slot since creation |

### 5.4 The next slot and the requeue

```text
base  = status.lastScheduleTime, else test.creationTimestamp
next  = NextSlot(sched, base)
if next <= now:    next = NextSlot(sched, now)        # do not show missed slots as future ones
status.nextScheduleTime = next                        # empty with suspend or an invalid schedule
requeue = clamp(next - now + 1s, 1s, 1h)
```

The event watches (section 3.3) cover the rest: a change of the nodes, the plugin, the runs or the annotation starts a reconcile immediately.

## 6. Node actions

### 6.1 The plan

```text
NodePlan.AddAction(actions, namespace, name):
  taint (if actions.taint is set):
      value  = actions.taint.value  else "<namespace>.<name>"
               (longer than 63 characters -> first 54 + "." + hash8)
      effect = actions.taint.effect else NoSchedule
      the value does not pass IsValidLabelValue -> plan.Invalid += reason, the action is skipped
      otherwise add (key, value, effect) if there is no such (key, effect) pair yet
  label (if actions.label is set):
      value  = actions.label.value else "failing"
      the value does not pass IsValidLabelValue -> plan.Invalid += reason, skip
      labels[key] = value if the key is not there yet (the first test wins)
```

The plan is built only from the tests under which the node is **`failing`** (the threshold is reached), not merely from those with the latest verdict `Fail`. Two tests with the same `key` and `effect` collapse into one taint, two tests with the same label `key` into one label; "the first test" is the lexically first `namespace/name`, because the reconcile sorts the tests before the loop that feeds `AddAction` (section 3.5, issue #121). The CRD additionally validates `value` against the valid label value pattern, so `plan.Invalid` is a safety net: a skipped action does not prevent updating the `NodeHealth` and patching the node, and a Warning Event `InvalidAction` is emitted for every reason, in the order of the sorted tests.

### 6.2 `PlanNode`: what is not ours stays, what is ours is replaced

```text
taints = [t in node.spec.taints : not IsOwnedKey(t.key)]  ++  plan.taints
         sort by (key, effect)
labels = { k: v in node.labels : not IsOwnedKey(k) }  merged with plan.labels
changed = not equalTaints(node.spec.taints, taints)
          or ownedLabels(node.labels) != ownedLabels(labels)
```

`equalTaints` compares the multiset of `(key, effect, value)` regardless of order; `timeAdded` is ignored: the API server sets it for `NoExecute` taints, and comparing with it would start an endless loop of patches.

### 6.3 The patch with the optimistic lock

```go
previous := node.DeepCopy()
node.Spec.Taints = taints
node.Labels = labels
r.Patch(ctx, &node, client.MergeFromWithOptions(previous, client.MergeFromWithOptimisticLock{}))
```

- **Merge patch** (RFC 7386) from `previous` to the modified object contains only what has really changed: for `metadata.labels` it is a key-by-key merge (foreign keys are neither mentioned nor overwritten), for `spec.taints` it is an atomic list that is replaced as a whole.
- **`MergeFromWithOptimisticLock`** adds `metadata.resourceVersion` from `previous` to the patch body: if the `Node` has changed between the read from the cache and the patch (the kubelet writes conditions every few seconds, other controllers add their own taints), the API server answers `409 Conflict`.
- **Conflict → requeue.** `requeueOnConflict` turns it into a retry a millisecond later, already with fresh data from the cache. This is why foreign taints and labels are not lost: they are read from the same version of the object that the lock is put on, and any race ends in a conflict, not in a lost update.

Consequences worth remembering:

- Any `nodehealth.io/*` on the node that is not part of the plan of the current `failing` tests is removed on the next reconcile - one added by hand included.
- Removing an engine taint by hand is useless while the test is `failing`: it comes back.
- When the node stops being `failing`, or the test (or its `spec.actions`) is deleted, the actions are lifted by themselves. `suspend` does not lift them: new runs stop, and `failing` holds until the next successful run.
- Without a running engine, `nodehealth.io/*` stays on the nodes - remove it by hand (see [runbook](runbook.md)).

## 7. NodeHealth aggregation

The counters of `NodeHealth.status` for each (test, node) pair fall into exactly one bucket: `failing` (the node is `failing` under the test), `passing` (verdict `Pass` and not `failing`), `errored` (verdict `Error` and not `failing`), or into none if there were no finished runs yet. This is why in the recovery phase (`failing: true`, the latest run `Pass`) the test counts as `failing`, not as `passing`.

`engine.AssessHealth` takes the first matching condition:

| # | Condition | Health | Reason | Message |
|---|---|---|---|---|
| 1 | kubelet not Ready | `Unhealthy` | `NodeNotReady` | the kubelet reports Ready=False |
| 2 | `failing > 0` and `passing == 0` | `Unhealthy` | `FailingTests` | N of M tests failing, none passing |
| 3 | (`failing > 0` or `errored > 0`) and `passing == 0` | `Unknown` | `TestErrors` | N of M tests erroring, none evaluated |
| 4 | `failing > 0` (and `passing > 0`) | `Degraded` | `FailingTests` | P passing, F failing, E erroring of T tests |
| 5 | `errored > 0` (and `passing > 0`) | `Degraded` | `TestErrors` | the same string |
| 6 | `passing > 0` | `Healthy` | `AllTestsPassing` | all N evaluated tests passing |
| 7 | `tests == 0` | `Unknown` | `NoTests` | no NodeTest targets the node |
| 8 | otherwise | `Unknown` | `NotEvaluated` | no test has finished on the node yet |

`engine.KubeletState` reads the `Node` without running any plugins: `ready` (the `Ready` condition equals `True`), `unschedulable` (`spec.unschedulable`), `taints` (the number of taints), `conditions[]` as the `"Type=Status"` of every condition that is not normal; for `MemoryPressure`, `DiskPressure`, `PIDPressure`, `NetworkUnavailable` normal is `False`, for the others `True`.

## 8. Constants and timings

| Constant | Value | Where | Meaning |
|---|---|---|---|
| `watchInterval` | 2 s | `checkrun_controller.go` | Period of re-examining an active run |
| `podGrace` | 15 s | `checkrun_controller.go` | How long to wait for the Pod after `timeoutSeconds` before declaring `TimedOut` |
| `logGrace` | 30 s | `checkrun_controller.go` | How long to retry reading the log of a finished Pod before declaring `LogsUnavailable` |
| log read | 15 s | `readLogs` | Deadline on the log stream |
| `maxLogBytes` | 1 MiB | `checkrun_controller.go` | How much of the Pod output is read |
| `logTailBytes` | 4096 | `checkrun_controller.go` | Output tail in `status.log` of an unsuccessful run |
| `maxPodAttempts` | 3 | `checkrun_controller.go` | How many Pods are created per run |
| Event message | 1000 bytes | `record` | The Warning on the `CheckRun` is cut on a rune boundary |
| `MaxResultMetrics` | 128 | `result.go` | Maximum number of metrics in a plugin result |
| `MaxMetricNameLength` | 128 | `result.go` | Maximum length of a metric name |
| `MaxSummaryBytes` | 512 | `result.go` | Length the `summary` of a result is cut to |
| `MaxResultDetails` | 32 | `result.go` | Number of `details` entries that are kept |
| `MaxDetailBytes` | 256 | `result.go` | Length every text field of a `details` entry is cut to |
| `MaxStatusNodes` | 1000 | `nodestate.go` | Maximum number of entries `status.nodes[]` carries; the failing nodes are kept first and `status.nodesOmitted` says how the list is cut |
| `MaxStatusNodesBytes` | 1 MiB | `nodestate.go` | Byte budget of `status.nodes[]` as JSON; the trim stops at whichever cap is reached first |
| `MaxStatusChecks` | 1000 | `nodestate.go` | How many checks `status.checks[]` of a NodeHealth carries; the failing ones are kept first and `checksOmitted` says how the list is cut; the same byte budget `MaxStatusNodesBytes` applies |
| `MaxParamsBytes` | 64 KiB | `pod.go` | Bound on the whole Input of a plugin as JSON in `NHE_INPUT`; params beyond it are refused at dispatch, because one environment string of a Linux process is at most 128 KiB (`MAX_ARG_STRLEN`) and the Input carries more than the params |
| `maxParamsFileSize` | 4 MiB | `pkg/sdk/sdk.go` | Size limit of the `--params-file` file |
| `deadlineGrace` | 5 s | `pkg/sdk/run.go` | How long `sdk.Main` waits for the check after the deadline |
| `nameMaxLength` | 253 | `names.go` | DNS-subdomain limit |
| `MaxTriggerNonceBytes` | 128 | `names.go` | The cap on the `nodehealth.io/trigger` nonce, in bytes; a longer nonce is refused before anything is created, with `Ready=False` / `InvalidTrigger` and a `TriggerRejected` event |
| `PodPrefix` | `nhe-` | `names.go` | Prefix of the plugin Pod name |
| `ContainerName` | `plugin` | `names.go` | Name of the plugin container |
| `OwnedPrefix` | `nodehealth.io/` | `names.go` | The prefix that the engine owns on nodes |
| leader election ID | `b0f3540e.nodehealth.io` | `cmd/main.go` | - |
| `--manual-runs-targets-only` | off | `cmd/main.go` | End a run created by hand on a node its `NodeTest` does not target as `Error` / `NodeNotTargeted`, and a run that claims the trigger of the engine without the name of a slot or the nonce of a trigger as `Error` / `NotEngineMade` (section 4.3) |
| `gracefulShutdownTimeout` | 0 (off) | `cmd/main.go` | How long a stopping manager waits for its runnables before it releases its lease; 0, so it releases at once (§9) |
| lease duration, renew deadline, poll period | 15 s, 10 s, 2 s | controller-runtime defaults | A lease that was not released expires 15 s after it was last seen renewed; the renew deadline also bounds the release of the lease; a candidate polls every 2 s, jittered to at most 4.4 s |

The flags, their defaults and their meaning are described in the [README](../README.md#queue-and-concurrency).

## 9. Failures and restarts

- **Manager restart.** `Pending` runs stay in etcd. For a `Running` run the Pod is looked up by the deterministic name `nhe-<uid>`: if it is there, the executor keeps watching it; if it is gone, the Pod is created again (`attempts++`, at most 3). The missed slot is worked off by a single catch-up; the node states and the action plan are recomputed from the history.
- **Leader election.** `--leader-elect` is off by default in the binary and on in the Kustomize manifests and the Helm chart; ID `b0f3540e.nodehealth.io`. Replicas without the leader idle. The pprof server starts on every replica (`NeedLeaderElection() == false`).
- **Handover of the lease on a rolling restart.** With one replica the Deployment (default `RollingUpdate`: one extra Pod allowed, none may be missing; `minReadySeconds` 0) starts the new Pod first and terminates the old one as soon as the new one answers `/readyz`. `/readyz` is a ping, so a candidate is Ready before it is leader. That is what makes the rollout work at all: a readiness gate on leadership would never let the old Pod go, because the successor cannot become leader while the old Pod lives. The successor is polling already when the old Pod gets `SIGTERM`, or finds the lease free at its first attempt.
  - *What `SIGTERM` does.* The old manager stops its runnables and then releases its lease, in that order: controller-runtime v0.25.0 cancels the leader election in a deferred call of its stop procedure, once the runnables stopped or `GracefulShutdownTimeout` expired (`pkg/manager/internal.go`, `engageStopProcedure`), and until then the leader keeps renewing. The manager sets that timeout to 0. With the default of 30 s a manager whose runnables took longer than the 10 s the kubelet gave its Pod (`terminationGracePeriodSeconds`) was killed before it released, and its successor had to wait for the lease to expire: about 13 to 24 s after the old manager died. The about 28 s of the e2e run of 2026-12-20 are the same gap, counted from the first attempt of the new manager, a few seconds before the old Pod was terminated. Waiting buys nothing here, because the same stop procedure cancels the contexts of the runnables: a reconcile that is still in flight ends as it would after a crash.
  - *How long the gap is.* The release is one `Get` and one `Update` of the Lease, milliseconds on a healthy API server; client-go gives up after the renew deadline (10 s), which the grace period of the Pod (15 s) covers with 5 s to spare. The successor takes a released lease at its next poll. A rolling restart therefore leaves the cluster without a manager for a few seconds (the release plus at most one poll interval, 2 to 4.4 s), and for at most about 15 s (the renew deadline plus one poll) when the API server is slow. When a leader dies without releasing (SIGKILL, a node crash, `kill -9`), the successor takes over about 13 s to 24 s later: the lease expires one lease duration (15 s) after the renewal its view is built on, which is 0 to 2 s behind the death because the holder renews flat every 2 s and up to 4.4 s more behind because a candidate's jittered attempts learn of it late, and the attempt that takes the lease lands up to one more poll of 4.4 s after that (`TestLeaseHandoverWindowMatchesTheArchitectureDocument` pins both ends). `terminationGracePeriodSeconds` must therefore stay at 15 s or more; `cmd/main_test.go` pins that for the Kustomize manifests and the chart.
- **API errors.** Returned from `Reconcile` → the controller-runtime backoff; `409 Conflict` → a requeue in 1 ms.
- **Terminal Pod errors.** `Invalid`/`Forbidden`/`BadRequest` on `Create` give `Error` / `PodRejected` at once; fatal waiting reasons give `Error` with the name of the reason; exceeding `timeoutSeconds` gives `TimedOut`.
- **A Pod that is being deleted.** A drain, an eviction or a manual delete can leave the plugin Pod in `Terminating` indefinitely (it tolerates every taint, so nothing removes it from a node whose kubelet is gone); inside `timeoutSeconds + 15s` the run keeps waiting for it, and once it is gone the Pod is created again — past that deadline the run ends `TimedOut` / `DeadlineExceeded` even though the Pod never finished, so a stuck `Terminating` Pod cannot hold its queue slot forever. `PodStuck` and the fatal waiting reasons never fire on a Pod that is on its way out; the next Pod is judged by them.
- **The logs of a finished Pod.** A failed read inside the grace (`timeoutSeconds + 30s`) is a poll — `collect` returns a sentinel (`errLogsNotReady`) that `Reconcile` answers with one line at Info and a requeue on the 2 s watch tick instead of an error, so the run holds its slot without paying the exponential backoff of the queue, and ends `Error` / `LogsUnavailable` at the first reconcile after the grace.
- **The Pod of a final run.** Every path that makes a run final is followed by one more pass over the run — the same look that gives it its owner at the last moment — and that pass is the net under the immediate Pod cleanup: it deletes the Pod of a final run that the finishing path never looked at (`PluginNotFound`, `TestNotFound`, `LogsUnavailable`, a delete that failed), whenever the run succeeded or failed Pods are not kept, and a delete that failed there is retried with the backoff of the controller. A kept Pod (`--keep-failed-pods` with a run that did not succeed) is never touched, and the status of the run is never written on that pass.
- **Node deleted.** `NodeHealth` goes away through the owner reference; if the GC is late, `NodeHealthReconciler` deletes it itself and drops the metric series.
- **Test deleted.** Its scheduled runs go away in a cascade, together with the manual `CheckRun` objects that were already dispatched (and therefore adopted by the test); a manual run that was still waiting in the queue gets `Error` / `TestNotFound` when a dispatch is attempted. A run that ended `Error` / `TestNotFound` is the history of no `NodeTest`: the test created later under the same name never inherits it and never adopts it, the engine leaves it in place, and `prune` may remove it as the oldest finished run of its node.
- **Manual run outside the targets.** With `--manual-runs-targets-only` a run created by hand on a node its `NodeTest` does not target gets `Error` / `NodeNotTargeted` the first time the dispatcher sees it: no Pod is created, the run takes no capacity, and it gets its `NodeTest` as owner all the same. A run that claims the trigger of the engine (`Schedule` or `Trigger`) without the shape the engine gives its own runs - the slot name of a scheduled run, the nonce name of a trigger run - is refused the same way as `Error` / `NotEngineMade`. A run that is already `Running` is left to finish.
- **Node NotReady.** NodeHealth is `Unhealthy` / `NodeNotReady` at once, regardless of the tests; runs on it wait for the Pod until `--pod-start-timeout` fires (`PodStuck`) or `timeoutSeconds + 15s` (`TimedOut`).

## 10. Observability

| Metric | Updated in | When |
|---|---|---|
| `node_health_engine_check_runs_total` | `record` via `engine.ObserveRun` / `engine.CountRun` | the run reached a final phase (one decided by the engine included); a run that never started — refused at dispatch — counts too, through `engine.CountRun` |
| `node_health_engine_check_run_duration_seconds` | `engine.ObserveRun` | same place |
| `node_health_engine_check_run_queue_seconds` | `engine.ObserveDispatch` | `start`: a run is dispatched |
| `node_health_engine_check_runs_active` | `engine.SetActive` | start of a dispatcher pass and the final reconcile of a run |
| `node_health_engine_node_verdict` | `engine.SetTestStates` | end of the `NodeTest` reconcile (the series of the test are replaced as a whole) |
| `node_health_engine_plugin_metric` | `engine.SetTestStates` | same place, from `status.nodes[].metrics` |
| `node_health_engine_node_health` | `engine.SetNodeHealth` | end of the `NodeHealth` reconcile |
| `node_health_engine_dispatch_capacity` | `engine.SetDispatchCapacity` | start of the `checkrun` controller |
| `node_health_engine_dispatch_passes_total` | `engine.ObserveDispatchPass` | end of every dispatcher pass that ran (a throttled call counts none) |
| `node_health_engine_dispatch_duration_seconds` | `engine.ObserveDispatchPass` | same place: how long the pass took, from the cooldown check to the last admission |

`DeleteTest` drops the series of a deleted test from `node_verdict`, `plugin_metric`, `check_runs_total`, `check_run_duration_seconds` and `check_run_queue_seconds`; `DeleteNodeHealth` drops the series of a deleted node from `node_health`, `node_verdict`, `plugin_metric`, `check_runs_total` and `check_run_duration_seconds` (`check_run_queue_seconds` has no node label). A counter of a test that is deleted and created again under the same name starts at zero. The full table of metrics with labels and PromQL examples is in the [README](../README.md#observability-and-prometheus-metrics); ready-made alerts are in `config/prometheus/alerts.yaml`.

Logs are zap through controller-runtime; diagnostic messages at `V(1)` (`Dispatched CheckRun`, `Scheduled CheckRuns`), errors through `log.Error`. Events are listed in section 3 and in the [README](../README.md#events).
