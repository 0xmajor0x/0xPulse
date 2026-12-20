# node-health-engine — Project Brain

> The single source of truth for every agent (and human) working in this repository.
> It replaces the generic kubebuilder scaffold that lived here before.
> Keep it true: whatever you learn the hard way goes into §5 (trap) or §10 (open
> defect) before you finish your task.
>
> Readers in a hurry: worker → §0, §2, §5, §7, §8. Reviewer → §4, §8, §10.
> Cluster work → §7, §11.
>
> Last revised 2026-12-20 by `agent-architect`: every row of §10 re-read from the
> code (17 fixed, 6 partly fixed, 2 open, 2 not verifiable without a build) and the
> facts that went stale since the 2026-12-19 audit and red-team of the same day
> corrected: manager flags and the `PodStuck` relation, run names, `ParseResult`,
> retention, lint exclusions, CI, e2e, the repository map.
>
> Revised again on 2026-12-20, after the merges of #20, #21, #22, #38, #40, #44
> and #47: rows NHE-14, NHE-23 and NHE-32 fixed, the traps T28 to T30, the e2e
> script that no longer creates a cluster, the scenarios the suite gained.

## 0. The rules that cost the most when broken

1. **Static binaries only.** Build with `CGO_ENABLED=0` (see T1). Distroless has no glibc.
2. **Never `kind load docker-image`.** Use `hack/kind-load.sh` / `make kind-load` (T2).
3. **`make manifests` needs `crd:allowDangerousTypes=true`.** Never run controller-gen
   by hand without it, and sync the copies under `charts/` afterwards (T3, T17).
4. **Never dereference `taint.TimeAdded`.** It is nil on control-plane taints (T4).
5. **`MissedSlot` bisects over whole seconds.** Do not turn it into a slot-by-slot walk (T5).
6. **Params are decoded case-sensitively on purpose.** `sdk.DecodeParams` checks keys
   itself because `encoding/json` matches case-insensitively (T6).
7. **`sdk.ReadInput` never reads stdin.** Stdin is the WSL heredoc script here (T7).
8. **After a `Status().Update`, use the object you mutated**, never a re-read from the
   informer cache; conflicts are turned into requeues by `requeueOnConflict` (T8).
9. **Run Linux commands through a quoted heredoc** (T9). `$VAR` on the outer command
   line is expanded by Git Bash and silently breaks the command.
10. **controller-runtime is v0.25.** Use the API shapes listed in T10.
11. **Every pointer coming out of a status is nil until proven otherwise.** Guard
    `run.Status.Result` (fixed 2026-12-19), `StartedTime`, `FinishedTime`, and never
    let an `Error` run wipe the last known metrics (T11, T12).
12. **The engine's own taints are taints too.** A taints-plugin NodeTest with
    `actions.taint` must put its taint key into `params.ignoreKeys` (T13).
13. **Do not import `sort`.** `.golangci.yml` forbids it; use `slices` (§6).
14. **Nothing is verified until you pasted the command output.** Not `make test`,
    not `make lint`, not "it should work" (§7, §8).
15. **Stay inside your file ownership.** Other agents edit this tree at the same
    moment (§9).
16. **Everything is in English.** Code, comments, Markdown, YAML comments, test
    data: the repository carries no Russian (rule of the owner, 2026-12-20).

## 1. What the system is (60 seconds)

`node-health-engine` is a Kubernetes operator (module
`github.com/nodehealth-io/node-health-engine`, group `nodehealth.io/v1alpha1`) that
runs health checks as short-lived **plugin Pods on the nodes under test**.

```
Plugin ──used by──> NodeTest (cron schedule + targets + thresholds + actions)
                        │  one slot / one trigger
                        ▼
                  CheckRun (Pending) ──dispatch──> Running ──plugin Pod──> Succeeded | Failed | Error | TimedOut
                        │ finished runs = retained history
                        ▼
          NodeTest.status.nodes[]  (pure function of that history)
                        │
                        ▼
          NodeHealth (one per node) + taints/labels under nodehealth.io/ on the Node
```

- **Plugin** (namespaced): the Pod template of a check. Changed at any time, takes
  effect on the next CheckRun. Nothing reconciles a Plugin except usage reporting.
- **NodeTest** (namespaced): binds a Plugin to nodes (`nodeSelector`, `excludeNodes`,
  `includeControlPlane`, default true) and a schedule; owns the runs it schedules.
- **CheckRun** (namespaced): one execution on one node; `spec` is immutable (CEL);
  the unit the queue works on. Manual runs may target any node, unless the manager
  runs with `--manual-runs-targets-only` (§3.2).
- **NodeHealth** (cluster-scoped, named after the node, owned by the Node): the
  aggregate answer to "is this node okay"; written only by the engine.

Exit codes of a plugin: `0` = the single JSON line on stdout is the verdict (Pass or
Fail); anything else = the plugin could not finish, the run is an Error. `sdk.Main`
exits `2` when no Input could be read, the check returned an error, or the result is
invalid.

## 2. Repository map and module boundaries

| Path | Lives there | May import | Must not import | Notes |
|---|---|---|---|---|
| `api/v1alpha1/` | CRD types + kubebuilder markers | `apimachinery`, `k8s.io/api/core/v1` | `controller-runtime`, `internal/*`, `pkg/sdk` | `zz_generated.deepcopy.go` is generated; never edit |
| `pkg/sdk/` | The plugin contract: `Input`, `Result`, `ReadInput`, `DecodeParams`, `Main`, `KubernetesClient` | stdlib, `client-go` | `api/*`, `internal/*` | Public contract for plugin authors; changes are breaking |
| `internal/engine/` | Pure logic: names, schedule, queue budget, Pod builder, result judging, node state, health, node plan, targeting, Prometheus collectors | `api/v1alpha1`, `pkg/sdk`, `apimachinery`, `k8s.io/api/core/v1`, `robfig/cron`, `prometheus` | `client-go/kubernetes`, `controller-runtime` client/manager/handler | No API I/O. `metrics.go` is the only stateful file (package-level collectors) |
| `internal/controller/` | Four thin reconcilers + field indexes | everything above, `controller-runtime`, `client-go` (events, pod logs) | — | All Kubernetes I/O happens here |
| `plugins/taints/` | Reference plugin (`package main`) | `pkg/sdk`, `client-go` | `internal/*`, `api/*` | Counts node taints; reports only, never decides |
| `test/plugins/params/` | Reference Go plugin (`package main`), built by `make build-plugins` and run by the suite | `pkg/sdk` | `internal/*`, `api/*` | Reports every param with the Go type it was read as (the number contract, #20); `docs/writing-a-go-plugin.md` is built from it |
| `cmd/main.go` | Wiring: flags, manager, field indexes, controllers, probes | — | — | Keep the `+kubebuilder:scaffold:*` markers |
| `config/` | Kustomize: `crd/bases` + `rbac/role.yaml` (generated), `samples/`, `manager/`, `default/`, `prometheus/`, `network-policy/` | — | — | Generated files are never edited by hand |
| `charts/node-health-engine/` | Helm chart | — | — | **Manual mirror**: `crds/*.yaml` and `templates/clusterrole.yaml` copy the generated files |
| `hack/` | `kind-load.sh`, `e2e.sh`, `kind/cluster.yaml`, `boilerplate.go.txt` | — | — | Shell scripts; keep `set -euo pipefail` |
| `test/integration/` | Integration suite, build tag `integration`: one scenario per file (`scenarios_test.go`, `params_test.go`, `helm_test.go`, `manual_targets_test.go`, `handover_test.go`, `prometheusrule_test.go`) and the helpers in `helpers_test.go` | `api/v1alpha1`, `internal/engine`, `controller-runtime` client | `internal/controller` | Needs the kind cluster (§7, §11); every wait is a poll with a deadline, never a `time.Sleep` |
| `docs/runbook.md` | Operations runbook | — | — | English only (§0.16) |
| `docs/architecture.md` | Architecture: principles, controllers, queue, scheduler, node actions, NodeHealth aggregation, constants and timings, failures and restarts, observability | — | — | English only (§0.16) |
| `docs/plugin-contract.md` | Plugin contract: how the engine runs a plugin, Input and Result schemas, stdout and exit codes, deadline, Pod security and RBAC, params and `DecodeParams`, Go SDK reference, shell plugins, author checklist | — | — | English only (§0.16) |
| `docs/writing-a-go-plugin.md` | Walkthrough that takes a Go plugin from zero to its first `CheckRun`; every snippet is copied from `test/plugins/params` or `plugins/taints` and says from which file | — | — | English only (§0.16); a snippet that changes in its source changes here |
| `README.md` | Project README: what it is, quick start (`make e2e`, Kustomize, Helm), CRD reference, scheduler, queue and manager flags, thresholds and node actions, the taints plugin, metrics, writing a plugin, dev commands | — | — | English only (§0.16) |
| `examples/` | Five commented walkthroughs: `manual-probe`, `multi-schedule-timezones`, `priority-queue`, `shell-custom-plugin`, `taint-recovery-actions` | — | — | `taint-recovery-actions.yaml` is the worked example of T13 |
| `.zcode/agents/` | Agent definitions of the fleet (`agent-architect`, `k8s-operator-engineer`, `integration-qa-engineer`, `flash-worker`) | — | — | Tooling configuration, not product code; every profile runs on the coding plan of the owner (`account:zai-individual-coding-plan/`): GLM-5.4 for the architect and the engineers, GLM-5.3-Flash for `flash-worker`. A profile is read when a session starts: one changed mid-session takes effect after a resume |

Import direction, never upwards: `cmd` → `internal/controller` → `internal/engine` →
`pkg/sdk`; `api/v1alpha1` is a leaf used by the three layers above it.

Kubebuilder rules that still apply: generated files (`config/crd/bases`,
`config/rbac/role.yaml`, `zz_generated.*.go`, `PROJECT`) are only produced by
`make manifests generate`; scaffold markers stay; new kinds are scaffolded with
`kubebuilder create api`, never typed by hand.

## 3. Life of a CheckRun (the invariants behind the code)

### 3.1 Phases and verdicts

```
(no status) → Pending → Running → Succeeded | Failed | Error | TimedOut
Phase "" counts as Pending (IndexCheckRunPhase) and as active (engine.IsActive).
Final: Succeeded, Failed, Error, TimedOut.   Verdict: Pass, Fail, Error, Error.
```

Reasons (`internal/engine/result.go`): `CheckFailed`, `ExpectationViolated`,
`MetricMissing` (an expectation names a metric the plugin did not report), `PluginExited`,
`InvalidOutput`, `LogsUnavailable`, `OOMKilled`, `DeadlineExceeded`, `PodStuck`,
`PodLost` (Pod vanished `maxPodAttempts` = 3 times), `PodFailed`, `PodRejected`
(the API server refused the Pod: `Invalid`, `Forbidden`, `BadRequest`),
`TestNotFound`, `PluginNotFound`, `InvalidParams`, `NodeNotTargeted` (a manual run
on a node its NodeTest does not target, only with `--manual-runs-targets-only`);
a fatal waiting reason
(`ImagePullBackOff`, `InvalidImageName`, `ErrImageNeverPull`,
`CreateContainerConfigError`, `CreateContainerError`) is recorded verbatim.

Timings (`checkrun_controller.go`): `watchInterval` 2 s (every active run is looked at
again), `podGrace` 15 s (a run is `TimedOut`/`DeadlineExceeded` once its start is
more than `timeout + podGrace` ago, 75 s at the default `timeoutSeconds` of 60),
`logGrace` 30 s (retries to read a finished Pod's output, each read bounded to 15 s),
`maxLogBytes` 1 MiB, `logTailBytes` 4096 (kept on unsucceeded runs), `maxPodAttempts` 3.
`PodStuck` (`Error`) fires when the Pod is still not `Running` after
`--pod-start-timeout` (default 30 s, `cmd/main.go`). `execute` tests the deadline
before the start timeout, so `PodStuck` is reachable only while
`pod-start-timeout < timeout + podGrace`: with the defaults it is; a NodeTest with
`timeoutSeconds` of 15 or less can never show it (NHE-17). The plugin Pod is deleted
when the run is final, unless `--keep-failed-pods` (default false) keeps the Pods of
runs that did not succeed.

### 3.2 The queue

- Pending CheckRuns **are** the queue. `CheckRunReconciler.dispatch` is the only place
  that moves a run to `Running`; it lists Pending and Running runs cluster-wide through
  the field index `status.phase`, charges Running runs against a `engine.Budget`
  (global `--max-concurrent-runs` 20, per node `--max-concurrent-per-node` 2, per
  NodeTest `maxConcurrentRuns`; 0 = unlimited) and admits candidates ordered by
  priority (higher first), creation time, namespace, name.
- Every Pending run requeues itself every 2 s, and `collect` calls `dispatch` again when
  a run finishes.
- The budget is computed from the informer cache, which lags behind the dispatcher's
  own status writes (T8). `dispatch` therefore holds `dispatchMu` and keeps what it
  admitted in `admittedInFlight`, charged against the budget, until the cache lists
  the run as Running (NHE-01, fixed). The limits are still per manager process, not
  cluster wide. Do not add a second dispatcher.
- A manual CheckRun gets its NodeTest as controller owner when `dispatch` first
  sees it (`adopt`, NHE-22). With `--manual-runs-targets-only` (default off,
  `cmd/main.go`; chart value `queue.manualRunsTargetsOnly`) `dispatch` refuses a
  manual run whose node is not a target of its NodeTest as `Error`/`NodeNotTargeted`
  **before** the owner patch (#21): a stale copy of the run, listed as Pending once
  more by the cache that lags (T8), can then only write with an old
  `resourceVersion`, which is a conflict and a requeue, never a second refusal and a
  second event. Scheduled runs and trigger runs are not checked.

### 3.3 Node state is derived, never accumulated

`NodeTest.status.nodes[]` is recomputed on every reconcile from the retained finished
runs: `nodeStates` → `engine.SortRuns` (finish time, then name) → `engine.DeriveNodeState`.
A Fail grows the failure streak, a Pass the success streak, an Error is neutral. The node
is `Failing` once the failure streak reaches `failureThreshold` and stops once the
success streak reaches `successThreshold`. Consequences:

- Nothing is lost on restart; the same history always gives the same state.
- The state is only as correct as the retained history (NHE-07: retention must be at
  least `failureThreshold + successThreshold − 1` runs; `engine.RetentionLimit` makes
  `prune` keep `max(historyLimit, failureThreshold + successThreshold − 1)` finished
  runs per node).
- `metav1.Time` has second precision: runs finishing in the same second are ordered
  by name.

### 3.4 The `NHE_INPUT` contract

The engine injects `NHE_INPUT` (JSON `sdk.Input`: `apiVersion`, `run{name, namespace,
uid, test, plugin, trigger}`, `node`, `deadline`, `params`) plus `NHE_NODE`, `NHE_RUN`,
`NHE_TEST`, `NHE_PLUGIN`, `NHE_TRIGGER`. A plugin prints one JSON line to stdout
(`status` Pass|Fail, `summary`, `metrics` as numbers, `details`) and exits 0, and sends
its logs to stderr. `engine.ParseResult` takes the **last** stdout line that is a JSON
object with `status` `Pass` or `Fail` and decodes cleanly, so a banner or any other
line before it is tolerated and a line that is not a JSON object is skipped. A
`{...}` line that does not decode, or a result with more than 128 metrics or a metric
name over 128 characters, is an error: with exit code 0 the run ends
`Error`/`InvalidOutput`, with `malformed result JSON: ...` (the first decode failure)
or `no result line: ...` when no result line was found, or with the message of the
violated limit (NHE-12, NHE-20). At most 1 MiB of Pod output is read, and the
last 4096 bytes are kept as `status.log` on runs that did not succeed. Unknown params
fail the run, at the top level, in nested objects and in arrays of objects (T6).

### 3.5 The engine owns `nodehealth.io/` on Nodes

Only keys with the prefix `nodehealth.io/` are ever written to or removed from a Node
(`engine.OwnedPrefix`; the CRD enforces the prefix on `actions.*.key`). On every
NodeHealth reconcile `engine.PlanNode` rebuilds that part of the node: everything not
owned is kept as is, everything owned is replaced by the plan built from the tests the
node is **failing** (threshold reached, not merely a Fail verdict). Labels get their
`value` or `failing`; taints get their `value` or `<namespace>.<NodeTest>` shortened to
63 characters. Two tests claiming the same taint key+effect collapse into the first.
A taint is compared by key + effect + value only (T4). An action whose value
Kubernetes rejects as a label value is skipped and reported as an `InvalidAction`
event on the NodeHealth, never sent to the Node (NHE-02).

Corollaries to remember: a human who adds a `nodehealth.io/*` label or taint loses it
on the next reconcile; when no test targets a node any more (or all tests were
deleted) every engine taint on it disappears within seconds, without a recovery; the
same taints survive an uninstall of the engine and must be removed by hand
(`docs/runbook.md` has the commands).

### 3.6 Scheduling

`engine.ParseSchedule` accepts a 5-field cron expression, `@descriptor` or `@every 1m`,
optionally prefixed with `CRON_TZ=`. A new NodeTest runs immediately unless
`deferFirstRun` is set; after downtime or `suspend` exactly one catch-up run (the most
recent missed slot) is made; `startingDeadlineSeconds` drops slots older than the
deadline. Run names are deterministic (§4.3): a retry of the same slot creates nothing
new. The `nodehealth.io/trigger` annotation fires a run on every target node when its
value differs from `status.lastTrigger`; the value is a nonce and must be new.

## 4. Architectural invariants

1. `internal/engine` is pure. Functions take values, return values, never touch the
   API. If a change needs a client, it belongs in `internal/controller`.
2. Controllers are level-triggered and idempotent: running a reconcile twice in a row,
   or after a restart, changes nothing the second time. Status is written only when it
   differs (`apiequality.Semantic.DeepEqual`), which is what stops the reconcile loops.
3. Names are deterministic, therefore creates are idempotent: `engine.RunName`
   (`<test>.<node>.<slot unix>`), `engine.TriggerRunName`
   (`<test>.<node>.trg-<hash of nonce>`), `engine.PodName` (`nhe-<CheckRun UID>`).
   The parts of a run name are sanitized and joined with a dot, which sanitizing
   never produces, so hyphens inside a part cannot collide; a name that lost
   information or exceeds 253 characters gets a hash suffix (`internal/engine/names.go`,
   NHE-16). `IsAlreadyExists` on Create is success.
4. Ownership is the garbage collector: NodeTest → CheckRun → plugin Pod
   (`SetControllerReference`), Node → NodeHealth (plain owner reference). Deleting a
   NodeTest deletes its runs and their Pods; nothing needs a finalizer. A CheckRun
   created by hand gets its NodeTest as controller owner when `dispatch` admits it
   (`CheckRunReconciler.adopt`, best effort; NHE-22).
5. The engine writes status only through the status subresource. `spec` of a CheckRun
   is immutable (CEL `self == oldSelf`).
6. Every status write is optimistic; `requeueOnConflict` (indexes.go) turns a conflict
   into a requeue instead of an error. All four `Reconcile` methods wrap `reconcile`
   with it.
7. The plugin Pod is pinned (`spec.nodeName`), never restarted (`restartPolicy: Never`),
   bounded (`activeDeadlineSeconds = timeout`), tolerates every taint unless the Plugin
   sets its own tolerations, and gets hardened defaults unless the Plugin sets its own
   security context: drop `ALL`, no privilege escalation, seccomp `RuntimeDefault`.
   The container gets requests of 10m CPU / 16Mi and limits of 1 CPU / 256Mi unless
   the Plugin sets its own. A token is mounted when the Plugin names a
   ServiceAccount, unless the Plugin says otherwise through
   `automountServiceAccountToken` (`engine.BuildPod`).
8. Node watches only react to the fingerprint `unschedulable; taints; sorted labels;
   condition type:status` (`nodeFingerprint`), never to heartbeat timestamps (T18).
9. Field indexes are registered twice: on the manager (`cmd/main.go`) and on the fake
   client in unit tests (`newClient` in `reconciler_test.go`). A `MatchingFields` list
   without both registrations panics.
10. Public API types use `metav1.Time`, `metav1.Duration`, `metav1.Condition`
    (`listType=map`), and defaults live in two places that must agree: the Go constants
    in `nodetest_types.go` and the `+kubebuilder:default` markers.
11. A stopping manager releases its lease at once. `GracefulShutdownTimeout` is 0
    (`gracefulShutdownTimeout` in `cmd/main.go`): controller-runtime cancels the
    leader election once the runnables stopped or the timeout expired, and client-go
    bounds the release by the renew deadline (10 s by default), which the
    `terminationGracePeriodSeconds` of the Pod covers. A reconcile that is cut short
    ends no differently from one cut short by a crash. The scenario
    `TestHandoverOnRollingRestartIsBounded` measures the gap without a leader (#22).

## 5. Hard-won traps: symptom → cause → fix

**T1 — Static builds are mandatory.**
Symptom: the manager or plugin container fails before the first log line; a run ends
`Error` with `CreateContainerError`/`RunContainerError`. `file bin/manager` reports
`dynamically linked, interpreter /lib64/ld-linux-x86-64.so.2`.
Cause: both images are `gcr.io/distroless/static-debian12:nonroot` and copy the binary
built on the host; this WSL has gcc, so `CGO_ENABLED` defaults to `1` and Go links glibc.
Fix: build only with `make build build-plugins` or
`CGO_ENABLED=0 go build -trimpath -o bin/manager ./cmd`. Gate:
`file bin/manager | grep -q 'statically linked'`.

**T2 — `kind load docker-image` is broken here.**
Symptom: `kind load docker-image` fails with `ctr: content digest ... not found`.
Cause: Docker 29 uses the containerd image store (`docker info` shows
`driver-type=io.containerd.snapshotter.v1`), which `kind load` cannot read.
Fix: `make kind-load` or `hack/kind-load.sh --cluster nhe IMG...`, which streams
`docker save IMG | docker exec -i <node> ctr -n k8s.io images import -` into every
node. Check with `docker exec nhe-worker crictl images | grep nodehealth-engine`.

**T3 — controller-gen refuses the CRDs without `allowDangerousTypes`.**
`NodeState.Metrics`, `NodeCheckState.Metrics` and `PluginResult.Metrics` are
`map[string]float64`; the `manifests` target therefore passes
`crd:allowDangerousTypes=true`. Calling `controller-gen crd` yourself without it fails
on those maps.

**T4 — `equalTaints` must not touch `taint.TimeAdded`.**
`TimeAdded *metav1.Time` is set only by the node controller for `NoExecute` taints and
is nil on control-plane taints. `equalTaints` compares key, effect and value; a taint
the API server stamped with a time is still "equal" to the one in the plan, so no
patch loop starts. Any new comparison of taints follows the same rule.

**T5 — `MissedSlot` bisects over whole seconds.**
`lo, hi` are truncated to whole seconds, the loop keeps the invariant "a slot exists
after `lo` and not after `now`, none in `[hi, now]`", and the final `Next(lo)` is checked
against the untruncated `now`. A year of downtime with `*/1 * * * *` costs a few dozen
`Next` calls instead of about half a million. robfig's `Next` returns a zero time only
when nothing matches within five years, and `MissedSlot` does not filter that zero
out: it returns it with `ok == true` (read from source on 2026-12-20, pinned by no
test; `TestMissedSlot` has no zero-time case). Whole seconds matter because
`@every` schedules round from the nanosecond part of the argument. Do not rewrite it
as a step-by-step walk.

**T6 — `sdk.DecodeParams` enforces exact, case-sensitive keys.**
`encoding/json` matches field names case-insensitively, so `DisallowUnknownFields`
alone happily turns `"maxtaints"` into `maxTaints`. `fieldSet`/`checkKeys` walk the
JSON object first and reject any key the struct does not declare, including nested
objects and objects inside arrays (`checkValue`); the keys of a map are data and pass
as they are. Missing params leave the defaults. Keep the tests in `pkg/sdk`:
`TestDecodeParams` (no params keep the defaults),
`TestDecodeParamsRejectsUnknownKeysExactly` (unknown top-level key, unknown nested
key, wrong-case key, unexported field) and
`TestDecodeParamsRejectsUnknownKeysInSlicesOfStructs`.

**T7 — `sdk.ReadInput` reads `NHE_INPUT` and the flags, nothing else.**
It must never fall back to stdin: inside a piped script or a WSL heredoc stdin is the
script itself, so the plugin either hangs forever or eats its caller's input. Local
runs pass `--node`, `--params`, `--params-file`, `--kubeconfig`.

**T8 — The informer cache lags behind your own writes.**
Right after `Status().Update` the cache still serves the old object. Two rules follow:
`dispatch` returns the mutated objects and `reconcile` uses `admitted[key]` instead of
reading the run again; and `requeueOnConflict` turns the optimistic-concurrency error
of a stale write into an immediate retry. Never "simplify" either away.

**T9 — WSL execution pattern.**
The project lives in WSL Ubuntu-24.04; the Bash tool is Git Bash on Windows, which
expands `$VAR`, `$(...)` and mangles arguments starting with `/`. Always:

```
wsl.exe -d Ubuntu-24.04 -- bash -l -s <<'EOF'
cd /home/danil/projects/node-health-engine
<commands>
EOF
```

The quoted `EOF` keeps the outer shell out, `-s` reads the script from stdin, `-l`
puts Go, docker, kind and kubectl on PATH. Start every block with `cd` (the working
directory resets between calls), send long output to a file under `/tmp` and print
`EXIT_CODE=$?` at the end. Files are read and written with the UNC prefix
`\\wsl.localhost\Ubuntu-24.04\home\danil\projects\node-health-engine\`.

Git Bash also converts a script path given as an argument: `wsl.exe ... -- bash -l
/tmp/x.sh` reached bash as a Windows path. Pass the script through stdin as above,
or set `MSYS_NO_PATHCONV=1` for that call.

**T10 — controller-runtime v0.25 API, as used in this tree.**
- Merge patch with optimistic lock: `r.Patch(ctx, obj, client.MergeFromWithOptions(old, client.MergeFromWithOptimisticLock{}))`.
- Pod logs: `clientset.CoreV1().Pods(ns).GetLogs(name, opts).Stream(ctx)`; `GetLogs`
  takes no context.
- Controller options: `controller.Options{MaxConcurrentReconciles: n}` in
  `WithOptions` (`controller.Options` is an alias of `controller.TypedOptions[reconcile.Request]`).
- Node watch predicate: `predicate.Funcs{UpdateFunc: func(e event.TypedUpdateEvent[client.Object]) bool {...}}`
  with the other funcs left unset, so create and delete events pass.
- `ctrl.Result{Requeue: true}` is deprecated (lint fails on it): use `RequeueAfter`.
  `mgr.GetEventRecorderFor` is deprecated as well, but `mgr.GetEventRecorder` returns
  controller-runtime's own `recorder.EventRecorder`, not client-go's
  `record.EventRecorder` that the reconcilers and `record.NewFakeRecorder` use, so
  the tree keeps `GetEventRecorderFor` behind `//nolint:staticcheck` (`cmd/main.go`).
- A panic inside `Reconcile` is recovered by controller-runtime and turned into an
  error for that request. A nil dereference therefore wedges one object (retried with
  backoff forever) instead of crashing the manager. Guard, do not rely on the crash.

**T11 — `run.Status.Result` is nil on every run that did not come out of a plugin.**
`Error` and `TimedOut` runs carry no result (missing output, Pod evicted, image pull
failure, timeout), and `status` is a writable API surface anyway. `nodeStates` and
`summaryOf` (nodetest_controller.go) check `run.Status.Result != nil` before reading
it; a missing guard was a real nil dereference, fixed 2026-12-19. The same rule applies
to `StartedTime` (NHE-08; read it through `startedAt`, which falls back to the
creation time), `FinishedTime` (use only after `Phase.Final()` and a nil
check), `Since`, `LastRunTime`, `Expectations[].Actual`, `Expectation.Value`,
`Spec.IncludeControlPlane`, `Spec.TimeoutSeconds` and friends: read optional status
and spec pointers through a nil check or `engine.valueOr`.

**T12 — An `Error` run must not wipe the last known metrics.**
In `engine.DeriveNodeState`:
`if run.Verdict != v1alpha1.VerdictError || len(run.Metrics) > 0 { state.Metrics = run.Metrics }`.
An error run without metrics keeps the previous `state.Metrics` (they feed
`node_health_engine_plugin_metric` and NodeHealth `checks[].metrics`); an error run
that did report metrics replaces them. The unconditional assignment it replaced threw
the metrics of every erroring node away, fixed 2026-12-19. Keep the unit test that
pins it.

**T13 — `actions.taint` feeds the taints plugin its own taint.**
The taints plugin counts every taint on the node, including the engine's
`nodehealth.io/*` taints, and it has no built-in "ignore owned keys" switch (params:
`ignoreKeys`, `ignoreWellKnown` for `node.kubernetes.io/`, `countEffects`, `maxTaints`).
A NodeTest that fails on `taints` (`expect: taints Le 0` or `maxTaints`) **and** sets
`actions.taint` can never recover: once failing, the engine's own taint keeps the
count above the limit, so every further run fails again. Rule: such a NodeTest lists
its own taint key (and any `nodehealth.io/*` key another test may add) in
`params.ignoreKeys`, or uses a label action. The shipped sample
`config/samples/nodetest-taints.yaml` uses a label action, not a taint action;
`examples/taint-recovery-actions.yaml` does use a taint action and lists its own key
under `ignoreKeys`.

**T14 — The real API server drops `status` on create; the fake client keeps it.**
For a CRD with the status subresource the API server deletes `status` from a create
request ("create cannot set status"). NodeHealth status set at creation is ignored in
a real cluster and converges through the reconcile that the create event triggers. A
unit test that asserts status right after `Create` proves nothing about the cluster.
The fake client also applies no defaulting, no validation and no admission, and is
strongly consistent: it cannot reproduce cache lag, PSA rejection or invalid values.

**T15 — `make test` and `make lint` are not read-only.**
`make test` runs `manifests`, `generate`, `go fmt ./...` and `go vet`, i.e. it rewrites
files that other agents own (CI does not call it any more, §11). `make lint` re-runs the tool recipe (the `golangci-lint custom`
build; two agents doing it at once race on the binary) whenever the `bin/` directory
is newer than the tool, which every `make build` causes. In the shared tree verify with the commands of
§7 instead; only the owner of a file runs `gofmt -w` or `make lint-fix` on it.

**T16 — The repository is on GitHub: `0xmajor0x/0xPulse`.**
The project is 0xPulse (it started as `node-health-engine`; the module path, the
images and the chart carry the old name until the rename lands). Default branch
`main`. Work on a branch, open an issue for every defect first, reference it from the
pull request (`Fixes #N`), and let CI (lint, unit tests, e2e on kind) go green before
merging. Never commit to `main` directly. Everything is in English (§0.16).
Stacked pull requests: retarget the one above to `main` before the branch below is
deleted, because deleting its base closes it and a closed pull request cannot be
retargeted (recovery: push `main` to the old base name, reopen, retarget, delete the
temporary branch). Right after a reopen or a retarget `mergeable` is `UNKNOWN` and
GitHub may start the checks on the head commit alone: rebase first.

**T17 — Generated files have a second copy under `charts/`.**
`make manifests` updates `config/crd/bases` and `config/rbac/role.yaml` only. After
changing API markers copy the four CRDs to `charts/node-health-engine/crds/` and the
rules to `charts/node-health-engine/templates/clusterrole.yaml`. They were in sync
on 2026-12-20; keep them so (check: the drift block in §7 covers the CRDs,
`role.yaml` and deepcopy; compare `templates/clusterrole.yaml` with `role.yaml` by
hand, the block does not).

**T18 — Node heartbeats must not wake the controllers.**
Kubelets update Node conditions every few seconds. `nodeUpdatesOnly` compares only the
fingerprint (invariant 8). Anything else in the fingerprint reconciles every NodeTest
on every heartbeat. A fingerprint change enqueues **every** NodeTest (`allTests`) and
the node's NodeHealth; that is the price of the current design, not a bug to "fix"
with a RequeueAfter.

**T19 — A toleration cannot match a key prefix.**
Symptom: `kubectl apply` rejects the Deployment with `spec.template.spec.tolerations[0].
key: Invalid value: "nodehealth.io/": name part must be non-empty`.
Cause: a toleration key is a label key; `Exists` matches one exact key or, with no key
at all, every key.
Fix: there is no middle ground for "everything under my prefix". The manager
tolerations are ordered on purpose: the two Kubernetes defaults towards a NotReady node
(`tolerationSeconds: 300`) come first, a keyless `Exists`/`NoExecute` last, because the
taint manager applies the first toleration that matches a taint (NHE-29).

**T20 — `metav1.Time` in apimachinery v0.37 has no `After` of its own.**
`Equal` and `Before` take a `*Time`; `After` is the promoted `time.Time.After`.
staticcheck QF1008 flags only `.Time.After(...)` and `.Time.Add(...)` selectors: drop
`.Time` there and nowhere else, or the build breaks (`cannot use ... as *Time`). It was
broken exactly that way once.

**T21 — `helm lint` does not know the Kubernetes fields.**
Symptom: the chart lints clean and installs, yet a field is silently dropped, or
rejected by a strict API server: the Pod security context was rendered under
`podSecurityContext` for a day (NHE-30).
Fix: `helm template <release> charts/node-health-engine | kubectl apply --dry-run=server
-f -` against a real API server. `hack/e2e.sh` runs it on every e2e run.

**T22 — An expression without an occurrence is a busy loop.**
See NHE-28. `cron.ParseStandard` accepts `0 0 31 2 *`; `Next` then returns the zero
time, which `MissedSlot` used to hand out as a slot of year 1. `engine.ParseSchedule`
is the only door into a schedule for that reason: no controller calls
`cron.ParseStandard` itself.

**T23 — Adoption is best effort, so it is repeated.**
`adopt` runs where a run is first seen with its NodeTest and again on every pass of the
executor (NHE-22 in short). One call before `start` was not enough: a single refused
patch on a busy API server left a manual run ownerless for good.

**T24 — A mechanical edit gets a compile right after it.**
Two mechanical edits without one broke the tree on 2026-12-20: a `sed` over
`.Time.Equal(` that did not compile (T20), and an Edit that joined two lines of
`monitor.yaml`. Run `go vet ./...` and build what you touched, and read the lines you
just edited, before moving on.

**T25 — The repository uses SHA-256 object ids.**
Symptom: every workflow of GitHub Actions failed at "Clone the code" with
`fatal: couldn't find remote ref <64 hex characters>`; a fetch started by hand from a
SHA-1 repository says `fatal: mismatched algorithms: client sha1; server sha256`.
Cause: the repository was initialized with `git init --object-format=sha256`
(`extensions.objectformat = sha256` in `.git/config`). Anything that runs `git init` on
its own before fetching gets a SHA-1 repository, and `actions/checkout` does.
Fix: `GIT_DEFAULT_HASH: sha256` in the environment of every clone step of
`.github/workflows`. `git clone` takes the format of the remote and needs nothing, and
`go mod download` works through proxy.golang.org and with `GOPROXY=direct`.

**T26 — A file rewritten through the UNC path loses its executable bit.**
Symptom: `./hack/e2e.sh` answers `Permission denied`; `git ls-files -s hack/e2e.sh`
shows `100644` and the commit carries `mode change 100755 => 100644` (issue #15).
Cause: the Edit and Write tools of the agent harness write the file anew through
`\\wsl.localhost\Ubuntu-24.04\...`, and the new file is not executable.
Fix: after editing a script that way, `chmod +x` inside WSL; before every commit read
`git diff --cached --summary`, a `mode change` line is never wanted. Scripts under
`hack/` are edited with `sed` or a script inside WSL, not with the Edit tool.

**T27 — `SKIP_BUILD` used to skip the deploy as well.**
Symptom: on a fresh cluster, which is every run of GitHub Actions, `make e2e`
stopped with `Error from server (NotFound): namespaces "node-health-engine-system"
not found` before the suite started.
Cause: `make e2e` exports `SKIP_BUILD=true` for `hack/e2e.sh`, and the build block
of the script was the only place that ran `make install` and `make deploy`. The
developer machine never showed it: its cluster always had the engine (NHE-36).
Fix: the deploy stands after the block and runs on every invocation; busybox goes
through `make kind-load`. Rule: a flag that skips work must not skip a step another
path depends on, and every "reuses the existing cluster" shortcut is a fresh
cluster on CI.

**T28 — A plain rebase replays the whole old stack.**
Symptom: `git rebase origin/main` on a branch that was cut from another branch of the
fleet brings back commits that are already on `main`, with conflicts in every file
both touched.
Cause: when a base branch was itself rebased before it was merged, its commits are
not ancestors of `main`; `git merge-base` falls back to the fork point of the whole
stack, and the rebase replays everything after it.
Fix: `git log --oneline origin/main..<branch>` to see what is yours, then
`git rebase --onto origin/main <last commit that is not yours>`. Two branches of the
fleet that touch the same file (`cmd/main.go` twice in one night) still conflict on
their own commits: keep both sides, run `gofmt`, `go vet`, the unit tests and the
lint before the `--force-with-lease=<branch>:<old head>` push.

**T29 — One kind cluster at a time, or the machine dies.**
Symptom: the ZCode runtime exited ("the system ran out of memory") and every
background worker died with it; `kind get clusters` listed three clusters and the
lock stayed behind with a dead `owner`.
Cause: a worker created a second throwaway cluster next to `nhe` (three nodes each)
and then a third; the VM has 7 GB.
Fix: a worker holds at most one throwaway cluster, under the lock; its script checks
`kind get clusters` (only `nhe`) and `free -m` (3000 MB available) before
`kind create cluster`, and its `EXIT` trap deletes the cluster, the private
kubeconfig and the lock. Local proof of a multi-version matrix is one leg; CI
proves the rest. After a crash: delete the stale clusters, check `pgrep` before
removing a lock, restore `nodehealth-engine/manager:dev` on `nhe`, then read what
each dead worktree holds before relaunching anything.

**T30 — `apiserver_request_total` has no `userAgent` label.**
Symptom: a filter of `apiserver_request_total` by user agent finds nothing on
Kubernetes 1.37.
Cause: the counter carries `code, component, dry_run, group, resource, scope,
subresource, verb, version` only; the label was dropped upstream.
Fix: the requests of the manager are counted by the manager itself:
`rest_client_requests_total{code, host, method}` on its metrics endpoint, read
through the service proxy of the API server.

## 6. Lint: what actually fails `make lint`

`.golangci.yml` (golangci-lint v2.16, custom build with `logcheck`) enables
`copyloopvar, depguard, dupl, errcheck, ginkgolinter, goconst, gocyclo, govet,
ineffassign, lll, modernize, misspell, nakedret, prealloc, revive, staticcheck,
unconvert, unparam, unused`. On 2026-12-19 the tree stood at 77 findings (26 in
shipping code, NHE-05). That is history: keep the tree at zero and this table as the
reference. The ones that bite:

One file that does not compile hides everything else: golangci-lint then reports
`1 issues: typecheck` and checks nothing else in the whole tree. Compile first
(`go vet ./...`), then lint; a lint run that shows only typecheck is not a pass.

| Linter | Fails on | Write instead |
|---|---|---|
| depguard | any import of `sort` | `slices.Sort`, `slices.SortFunc`, `slices.SortStableFunc`, `slices.Contains` |
| govet (`inline`) | `reflect.Ptr` | `reflect.Pointer` |
| modernize | `for i := 0; i < t.NumField(); i++`, `ptr.To(x)`, `if x < 1 { x = 1 }`, reverse index loops, membership loops | `for field := range t.Fields()`, `new(x)`, `max(x, 1)`, `for i := range slices.Backward(xs)`, `slices.Contains` |
| staticcheck | `Result{Requeue: true}`, `GetEventRecorderFor` (kept behind `//nolint:staticcheck`, T10), `!(a \|\| b)` with a negated body, `a.Time.After(b.Time)`, copy loops with `append` | `RequeueAfter`, De Morgan applied, `a.After(b.Time)` (only for `After` and `Add`, T20), `append(dst, src...)` |
| errcheck | `defer x.Close()` | `defer func() { _ = x.Close() }()` |
| goconst | a string literal three times in shipping code (label names in `metrics.go`; `_test.go` files are exempt) | a named constant |
| unparam | a `reconcile` that only returns a zero `ctrl.Result`, unused parameters | return `error` only, drop the parameter |
| lll | lines over 120 columns everywhere except under `api/` and `internal/`; the tests of `cmd/`, `pkg/`, `plugins/` and `test/` are linted too | wrap |
| gocyclo | functions over complexity 30 in shipping code (table tests grow silently, but `_test.go` files are exempt) | split the table |
| revive | `//Comment`, a local name shadowing an import | `// Comment`, another name |

Exclusions (`.golangci.yml`, every path anchored): `lll` is off under `api/` and
`internal/` (`^api/`, `^internal/`); `dupl` is off under `internal/`; every
`_test.go` file is exempt from `goconst`, `gocyclo`, `modernize` and `unparam`, so
those four rows apply to shipping code only.

`modernize` does not suggest `omitzero` (disabled); the API types use `omitzero` for
metadata on purpose. Imports are grouped stdlib / third-party / `github.com/nodehealth-io/...`
(`goimports`). Logging follows the Kubernetes style: capitalized start, no trailing
period, balanced key-value pairs.

## 7. Verification commands

All inside WSL (T9). They are ordered from cheapest to most expensive; run the first
four after every edit of a Go file, the rest when your task touches that layer.

```bash
wsl.exe -d Ubuntu-24.04 -- bash -l -s <<'EOF'
cd /home/danil/projects/node-health-engine
gofmt -l . | grep -v '^bin/'                      # must print nothing
go vet ./... && go vet -tags=integration ./test/...  # also compiles the integration suite
./bin/golangci-lint run ./...                     # the check behind `make lint`, without rebuilding the tool
go test -race -count=1 ./...                      # unit tests with the race detector
EOF
```

- **The `cd` above names the main tree.** A worker in a worktree of its own (§9)
  changes into that directory and uses the tools of the main tree: lint with
  `/home/danil/projects/node-health-engine/bin/golangci-lint run ./...`, generate with
  `make manifests generate LOCALBIN=/home/danil/projects/node-health-engine/bin`. Never
  let make download a second copy of a tool. With a Makefile that is younger than
  the tools (every fresh worktree) make runs the tool recipes once; they only
  re-create the symlinks, nothing is rebuilt.
- **API or RBAC markers changed:** `make manifests generate`, then the drift block
  below (it writes to `/tmp`, never into the tree), then sync `charts/` (T17).
- **Binaries/images:** `make build build-plugins` then
  `file bin/manager bin/plugin-taints | grep -c 'statically linked'` (must be 2).
- **Cluster:** `make e2e` (kind up → images → deploy → integration suite). It builds
  the images once and deploys on every run (T27); the script renders the chart and
  validates it with a server-side dry run (T21), and installs the chart with Helm
  when `helm` is on the host (`HELM_CHART_DIR`, scenario `TestHelmChartRunsACheck`);
  after `make kind-load` run `SKIP_BUILD=true ./hack/e2e.sh KIND_CLUSTER=nhe` instead.
- **`hack/e2e.sh` creates no cluster** (#44): without `KIND_CLUSTER` it stops with the
  command that creates one; with the name it exports the kubeconfig of that cluster
  into a private file (`kind export kubeconfig --kubeconfig`, mode 600, removed on
  exit) and points `KUBECONFIG` at it, so the kubeconfig of the user is neither read
  nor changed. `make deploy` and `make build-installer` render on a temporary copy of
  `config/`: `IMG=<other tag>` no longer rewrites `config/manager/kustomization.yaml`.
- **One scenario at a time:** `go test -tags=integration -count=1 -run '<Name>'`
  with the variables `TestMain` reads (read them in `test/integration/helpers_test.go`);
  `TestMain` talks to the cluster, so never compile the suite with `go test` without
  the lock: `go vet -tags=integration ./test/...` or `go test -c` compile it without
  running it.
- **The lint run covers the integration suite:** `test/integration` carries the build
  tag `integration`, and `.golangci.yml` sets `run.build-tags` so `make lint` sees it.
- **Nothing here replaces the race run.** CI's unit job runs `go test -race -count=1 ./...`;
  the Makefile target `make test` does not use `-race`.
- **A file you do not own breaks the build:** report it, and verify on an isolated
  copy of the tree, saying so in the report:

```bash
wsl.exe -d Ubuntu-24.04 -- bash -l -s <<'EOF'
rm -rf /tmp/nhe-diag && mkdir -p /tmp/nhe-diag
cd /home/danil/projects/node-health-engine
tar --exclude=./bin --exclude=./.git -cf - . | tar -xf - -C /tmp/nhe-diag
rm -f /tmp/nhe-diag/<path of the broken file>
cd /tmp/nhe-diag && go test -race -count=1 ./...; echo "EXIT_CODE=$?"
EOF
```

Drift block (generated files must be identical):

```bash
wsl.exe -d Ubuntu-24.04 -- bash -l -s <<'EOF'
cd /home/danil/projects/node-health-engine
rm -rf /tmp/nhe-gen && mkdir -p /tmp/nhe-gen/{crd,rbac,obj}
./bin/controller-gen rbac:roleName=manager-role crd:allowDangerousTypes=true webhook paths="./..." \
  output:crd:artifacts:config=/tmp/nhe-gen/crd output:rbac:artifacts:config=/tmp/nhe-gen/rbac
for f in config/crd/bases/*.yaml charts/node-health-engine/crds/*.yaml; do
  diff -q "$f" "/tmp/nhe-gen/crd/$(basename "$f")" && echo "ok $f"
done
diff -q config/rbac/role.yaml /tmp/nhe-gen/rbac/role.yaml && echo "ok role.yaml"
./bin/controller-gen object:headerFile="hack/boilerplate.go.txt",year=$(date +%Y) paths="./..." output:dir=/tmp/nhe-gen/obj
diff -q api/v1alpha1/zz_generated.deepcopy.go /tmp/nhe-gen/obj/zz_generated.deepcopy.go && echo "ok deepcopy"
EOF
```

Integration suite by hand (after the images are loaded and CRDs and manager are
deployed):

```bash
INTEGRATION_NAMESPACE=nhe-it TAINTS_PLUGIN_IMAGE=nodehealth-engine/plugin-taints:dev \
BUSYBOX_IMAGE=busybox:1.36 SYSTEM_NAMESPACE=node-health-engine-system \
go test -tags=integration -v -count=1 -timeout=10m ./test/integration/...
```

## 8. Definition of Done and review checklist

### 8.1 Definition of Done (every task, no exceptions)

- [ ] Only files inside the declared ownership changed; the report lists each one.
- [ ] Each target file was read right before every edit (the tree changes under you).
- [ ] New files carry the license header from `hack/boilerplate.go.txt`.
- [ ] `gofmt -l` prints nothing for the touched files; `go vet` is clean.
- [ ] `git diff --cached --summary` shows no `mode change` (T26), and
  `git diff --cached --stat` only the files of the task.
- [ ] `./bin/golangci-lint run ./...` reports no new finding in the touched files
  (count before and after when the tree is not at zero).
- [ ] `go test -race -count=1 ./...` output pasted verbatim into the report, not
  paraphrased.
- [ ] The proof is a test that CI runs. What the fake client cannot show
  (admission, what the API server stores, cache lag, real Pods, a rollout) has a
  scenario in `test/integration` that fails without the change. A command run by
  hand on a cluster is triage; it is never reported as verification, by a worker
  or by the architect.
- [ ] Every new `internal/engine` function has a table-driven test that includes the
  empty, nil and zero-time inputs; every new controller branch has a fake-client test
  in `internal/controller`.
- [ ] No `time.Sleep` for synchronization, no fixed ports, no order-dependent maps in
  tests; nothing is weakened, skipped or deleted to make a test pass.
- [ ] API changes: markers complete, defaults in Go and markers agree, CRDs and RBAC
  regenerated, `charts/` synced, `config/samples` still valid.
- [ ] Behavior visible to users is documented where it lives (README, plugin README,
  `docs/runbook.md`).
- [ ] The report separates "verified (with output)" from "not verified".

### 8.2 Review checklist (use it on your own diff and on everybody else's)

1. **Idempotent and level-triggered:** twice in a row, and after a restart, the result
   is the same? Can a crash between two writes leave a duplicate, an orphan or a stuck
   object?
2. **Nil safety:** every pointer read from status or spec is guarded (T11).
3. **Cache lag:** nothing trusts the cache right after the code's own write; every
   stale write can only end in a conflict that requeues (T8).
4. **Error classification:** retriable errors (conflict, timeout, 5xx, 429) are
   returned; terminal errors (Invalid, Forbidden, NotFound, BadRequest) are recorded on
   the status with a reason instead of being retried forever (NHE-03; `ensurePod`
   now ends such a run as `PodRejected`).
5. **Limits:** input from plugins and users (result size, metric names, summaries,
   events over 1024 bytes) is capped, truncated or rejected (NHE-12).
6. **Leaks:** readers are closed, the plugin Pod is deleted on every final path,
   goroutines and contexts end, streams have a deadline (NHE-11).
7. **Node writes:** only `nodehealth.io/*` keys, only through `PlanNode`, with the
   optimistic-lock patch.
8. **RBAC:** every new API call has a marker, no verb is granted "for later"; the
   chart mirrors `role.yaml`.
9. **Events and metrics:** reasons are CamelCase and short, messages at most 1024
   bytes; new metric labels are bounded (no node, pod or metric name from a plugin
   without a cap).
10. **Security:** plugin Pod defaults (invariant 7) are intact; a Plugin or CheckRun
    cannot grant more than the docs promise (NHE-14).
11. **API surface:** new fields have `+optional` or `+required`, bounds and patterns;
    nothing is removed or renamed in `v1alpha1` (there is no conversion webhook); the
    SDK (`pkg/sdk`) is treated the same way.
12. **Tests:** they would fail if the fix were reverted; they assert values, not the
    absence of errors.

## 9. Multi-agent working protocol

- **One file, one owner at a time.** Files outside the ownership named in your brief
  are read-only; when they are broken, report it instead of fixing it.
- **One issue, one branch, one worktree.** Every worker gets
  `git worktree add /home/danil/projects/nhe-wt/<name> -b <branch> <base>` and works
  there; the main tree belongs to the architect. The branch is pushed and becomes one
  pull request (`Fixes #N`, based on the branch it was cut from). The architect reviews
  it; requested changes go back to the same worker, the cluster proof is run by the
  architect.
- **The cluster `nhe` is shared through a lock.** The machine has 7 GB of memory:
  nobody creates a second kind cluster unless the brief grants one. A command that
  uses `nhe` runs inside a script that takes `/tmp/nhe-cluster.lock` (`mkdir`, it is
  atomic), writes its name into `owner` of the lock, and removes the lock in an EXIT
  trap, also when the command fails. One run per acquisition; image tags of its own,
  never `:dev`; the reference manager (`nodehealth-engine/manager:dev`) back on the
  cluster before the lock goes. Never remove a lock whose `owner` is somebody else.
- **Re-read before every edit.** Another agent may have changed the file since your
  last read; an edit applied to stale content corrupts the file silently.
- **Never leave the tree broken.** A file that does not compile blocks every other
  agent's `go test ./...`. Finish a new file in one go, then run `go vet` on its
  package before anything else.
- **Shared resources:** `bin/` (build output; only static binaries), the kind cluster
  `nhe` (never `make kind-down`; name your objects `nhe-<agent>-...` and delete them),
  `/tmp` (prefix your files with `nhe-`), and `/home/danil/projects/nhe-wt/` (one
  directory per worker, removed with `git worktree remove` after the merge).
- **Reporting:** end with status (`DONE`, `DONE_WITH_CONCERNS`, `BLOCKED`), files
  changed, commands and their real output, choices made, what is not verified, and
  findings outside your scope. An unverified claim is a defect.
- **Escalation:** the brief contradicts the code, the fix needs a file you do not own,
  or the same error survives three attempts: stop and report.

## 10. Open defects (snapshot 2026-12-20, highest first)

Kept here so nobody rediscovers them or "fixes" them twice; add what you learn. A
fixed defect stays in the table, marked `FIXED` with the evidence, because the "why"
prevents regressions. Every row was re-read from the code on 2026-12-20 between 01:05
and 01:35, by reading only: nothing was compiled, linted or run, so two rows could not
be decided and say so. Other agents were editing `checkrun_controller.go`,
`test/integration` and the API doc comments during that window; the rows marked
"in flux" describe what was there at that moment and deserve a second look.

| ID | Severity | Where | What is wrong | Fix direction |
|---|---|---|---|---|
| NHE-01 | HIGH | `CheckRunReconciler.dispatch` | FIXED `dispatch` runs under `dispatchMu`, and `admittedInFlight` keeps the runs it just admitted charged against the budget until the cache lists them as Running. In-process only: the limits are still soft across manager replicas | (`internal/controller/checkrun_controller.go:91-92` fields, `:151-152` lock, `:168-186` and `:207-217` tracking and charging, `:275-281` registration after `start`) |
| NHE-02 | HIGH | `TaintAction.Value`, `LabelAction.Value` | FIXED both markers carry the label-value `Pattern` and `MaxLength=63`; `NodePlan.AddAction` still validates with `IsValidLabelValue`, skips a bad action and collects it in `plan.Invalid`, and the NodeHealth reconcile emits an `InvalidAction` event per skipped action instead of freezing | (`api/v1alpha1/shared_types.go:110-113`, `:133-136`; `internal/engine/health.go:119-151`; `internal/controller/nodehealth_controller.go:160-164`) |
| NHE-03 | HIGH | `ensurePod` | FIXED a Pod Create rejected with `Invalid`, `Forbidden` or `BadRequest` finishes the run at once as `Error`/`PodRejected` with the API message, instead of being retried until `TimedOut` | (`internal/controller/checkrun_controller.go:465-471` `ensurePod`; `internal/engine/result.go:52`) |
| NHE-04 | HIGH | `engine.IsControlPlane` | FIXED both role labels are tested by key presence (`_, ok := node.Labels[...]`), so the empty value no longer matters | (`internal/engine/targeting.go:52-65`) |
| NHE-05 | HIGH | tree | FIXED `./bin/golangci-lint run ./...` reports 0 issues on 2026-12-20, with the `integration` build tag in `.golangci.yml` so the suite of `test/integration` is linted as well. The one suppression left is `cmd/main.go` (`GetEventRecorderFor`, T10) | (`.golangci.yml`, `run.build-tags`; keep it at zero) |
| NHE-06 | HIGH | `internal/controller/reconciler_extra_test.go` | FIXED `go vet ./...` and `go test -race -count=1 ./...` pass on 2026-12-20 (controller 94.1 %, engine 93.5 %) | (§7) |
| NHE-07 | MEDIUM | `NodeTestReconciler.prune` | FIXED `prune` keeps `engine.RetentionLimit(...)` = `max(historyLimit, failureThreshold + successThreshold − 1)` finished runs per node | (`internal/controller/nodetest_controller.go:187-190`; `internal/engine/nodestate.go:54-56`) |
| NHE-08 | MEDIUM | `CheckRunReconciler.execute`, `collect`, `ensurePod` | FIXED every read of `StartedTime` goes through `startedAt(run)`, which falls back to the creation time; `finish` sets `Duration` only when `StartedTime` is set | (`internal/controller/checkrun_controller.go:430-435` `startedAt`, used at `:406`, `:446`, `:480`, `:495`; `:539-541`) |
| NHE-09 | MEDIUM | `pkg/sdk.checkKeys` | FIXED for arrays (`checkValue` recurses into slices and arrays of structs, `unknown field "items[1].typo"`). Maps are not visited on purpose, their keys are data, and `docs/plugin-contract.md` §8 says so | (`pkg/sdk/sdk.go` `checkValue`; `pkg/sdk/regressions_test.go`) |
| NHE-10 | MEDIUM | `.github/workflows/test-e2e.yml` | FIXED the workflow runs `make e2e`, and that target exists (`e2e: kind-up kind-load test-integration`) | (`.github/workflows/test-e2e.yml:44`; `Makefile:84-89`) |
| NHE-11 | MEDIUM | `readLogs`, `SetupWithManager` | FIXED the log request runs under `context.WithTimeout(ctx, 15*time.Second)`, so a hung kubelet blocks a reconcile worker for at most 15 s | (`internal/controller/checkrun_controller.go:594-596` `readLogs`) |
| NHE-12 | MEDIUM | `ParseResult` | FIXED more than 128 metrics or a name over 128 characters is rejected, and the rest of the text is cut instead of rejected: `summary` to 512 bytes (`MaxSummaryBytes`), `details` to the first 32 (`MaxResultDetails`) with every text field cut at 256 bytes (`MaxDetailBytes`); the NodeTest transition events are cut like the others (NHE-19) | (`internal/engine/result.go` constants, `ParseResult`, `Truncate`; `TestParseResultKeepsTextWithinBounds`) |
| NHE-13 | MEDIUM | `plugins/taints` | FIXED by documentation, no `ignoreOwned` param: README section "Thresholds and node actions", `docs/plugin-contract.md` §7 and §12, the worked example `examples/taint-recovery-actions.yaml`, and the plugin's own README ("The engine's own taints count too") | (`plugins/taints/README.md`) |
| NHE-14 | MEDIUM | `CheckRunSpec.Node` | FIXED behind a flag (#21, merged as `892d514`): `--manual-runs-targets-only` (default off) makes `dispatch` end a manual CheckRun whose node is not a target of its NodeTest as `Error`/`NodeNotTargeted`, before the owner patch, never admitted, never charged, never given a Pod. Off by default: an installation keeps the right to probe any node; the flag is not a security boundary (a hand-made run with `trigger: Schedule` or `Trigger` bypasses it, #31). Chart value `queue.manualRunsTargetsOnly`; integration scenario `TestManualRunTargetsOnly`, which fails against a manager without the wiring, against one that checks scheduled runs too, and against one that refuses every manual run | (`internal/controller/checkrun_controller.go` `refuseUntargeted`; `internal/engine/result.go`; `test/integration/manual_targets_test.go`) |
| NHE-15 | MEDIUM | `NodeHealth.reconcile`, `engine.Summarize` | FIXED NodeHealth counts a node as `passing` only when it is not failing, so the health is no longer `Degraded` with "1 passing, 1 failing of 1 tests". `engine.Summarize` still counts a recovering node in both `summary.pass` and `summary.failing`; the field doc now says so | (`internal/controller/nodehealth_controller.go:103-108`; `internal/engine/nodestate.go:104-123`; `api/v1alpha1/nodetest_types.go:162-164`) |
| NHE-16 | MEDIUM | `engine.RunName` | FIXED run names are `<test>.<node>.<slot unix>`: sanitized parts joined with a dot, which sanitizing never produces, plus a hash suffix when sanitizing lost information or the name is too long | (`internal/engine/names.go:46-78`) |
| NHE-17 | LOW | `cmd/main.go` | FIXED `--pod-start-timeout` defaults to 30 s, shorter than `timeout + podGrace` (75 s at the default `timeoutSeconds` of 60), so `PodStuck` is reachable. Nothing validates the relation: a NodeTest with `timeoutSeconds` of 15 or less still cannot show it (§3.1) | (`cmd/main.go:100-101`; `internal/controller/checkrun_controller.go:413-426`; `api/v1alpha1/nodetest_types.go:27`; chart default `charts/node-health-engine/values.yaml:49-52`) |
| NHE-18 | LOW | `engine.Tail` | FIXED `Tail` steps forward to a rune start and then to the next line boundary, so the kept tail is valid UTF-8 | (`internal/engine/result.go:277-289`) |
| NHE-19 | LOW | `CheckRunReconciler.record` | FIXED the event message of a run is cut with `truncateUTF8(msg, 1000)` before `Eventf`, and so are `NodeCheckFailed` and `NodeRecovered` in `emitTransitions`; the text a plugin reports is already bounded by `ParseResult` (NHE-12) | (`internal/controller/checkrun_controller.go` `record`; `internal/controller/nodetest_controller.go` `emitTransitions`; `TestCheckRunCutsTheEventMessageOfALongOutcome`) |
| NHE-20 | LOW | `ParseResult`, `Judge` | FIXED a `{...}` line that does not decode is reported as `malformed result JSON: <err>` when no result line exists; a Pod that failed without reason or message gets "the plugin Pod failed before the container started" | (`internal/engine/result.go:90-131`, `:262-273`) |
| NHE-21 | LOW | `engine.BuildPod` | FIXED the Plugin's `spec.pod.env` comes first and the `NHE_*` variables are appended after it, so the engine's variables win | (`internal/engine/pod.go:150-154`) |
| NHE-22 | LOW | `CheckRunReconciler.adopt` | FIXED `dispatch` makes the NodeTest the controller owner of every run that has none, before the capacity check and whatever else can fail, and the executor repeats the patch on every pass while the run is active (a single refused patch on a busy API server used to leave the run ownerless for good; seen once in the e2e suite on 2026-12-20, the error line of that run is lost). Left: a run whose NodeTest is gone fails `TestNotFound` before it can be adopted and stays | (`internal/controller/checkrun_controller.go` `adopt`; `TestCheckRunAdoptsRunsWithoutController`, `TestCheckRunRetriesAdoptionWhileActive`; the integration scenario `TestManualRunTriggerIdempotencyHistoryGCAndPluginHotSwap` asserts the owner and that deleting the NodeTest deletes the manual run) |
| NHE-23 | LOW | `pkg/sdk` | FIXED (#20, merged as `d4f4a79`): a number in `params` is decoded as `json.Number` and moves into an `int64` or `uint64` with every digit (`engine.parseParams` validates the JSON first, `sdk.decodeJSON` uses `UseNumber`); `SetLogger` writes under `loggerMu`; `--params-file` is read through `io.LimitReader` and rejected above 4 MiB; `ReadInput` refuses another `apiVersion`. The limit that stays is the API server's: it keeps an integer exact up to 2^63-1 and stores anything bigger as the nearest `float64` (`test/integration/params_test.go`, both cases) | (`pkg/sdk/sdk.go`; `internal/engine/pod.go`; `test/plugins/params`) |
| NHE-24 | LOW | RBAC markers | FIXED every marker grants only what is called: the NodeTest reconciler `get;list;watch;create;delete` on `checkruns`, the CheckRun reconciler `patch` (`adopt`); the chart's `clusterrole.yaml` mirrors `role.yaml` rule for rule | (`config/rbac/role.yaml`; `charts/node-health-engine/templates/clusterrole.yaml`; the check is in §7) |
| NHE-25 | LOW | `go.mod`, `Makefile`, `.golangci.yml` | FIXED ginkgo and gomega are gone from `go.mod`; the exclusion paths are anchored; `make e2e` builds the images once (the target exports `SKIP_BUILD=true` for the script); the tools are rebuilt when the Makefile changes, not whenever `bin/` changes (order-only prerequisite) | (`Makefile`) |
| NHE-26 | LOW | `test/integration` | FIXED the sleeps are gone: `waitForQueuedBehind` waits for the queue state its scenario needs, `waitForReconcileAfter` waits for `status.observedGeneration`. The suite passed four times in a row on 2026-12-20 | (`test/integration/helpers_test.go`; what is still weak is NHE-31) |
| NHE-27 | LOW | `dispatch`, `runToTest` | OPEN every Pending run still calls `dispatch` on each 2 s tick, and every CheckRun event still maps to its NodeTest through `Watches(&v1alpha1.CheckRun{}, ...)` with no predicate; `dispatchMu` serializes those calls but does not rate-limit them | Rate-limit dispatch; predicate on phase changes (`internal/controller/checkrun_controller.go:122-134`, `:143`; `internal/controller/nodetest_controller.go:504`, `:513-519`) |
| NHE-28 | HIGH | `engine.ParseSchedule` | FIXED an expression without an occurrence (`0 0 31 2 *`) parsed, was reported `Ready`, created one run for the zero slot and was then retried every second with a failed Create per target node; now rejected with `InvalidSchedule`, and `MissedSlot` reports no slot for such a schedule (T22) | (`internal/engine/schedule.go`; `TestParseScheduleRejectsExpressionsWithoutOccurrence`, `TestMissedSlotWithoutAnyOccurrence`, `TestNodeTestRejectsScheduleWithoutOccurrence`) |
| NHE-29 | HIGH | `config/manager/manager.yaml`, chart | FIXED the manager had no toleration for `NoExecute` taints, so its own taint action evicted it, and on a cluster without another node it could never lift the taint again (the integration suite evicted the manager once). Now two default tolerations towards a NotReady node (300 s) and a keyless `Exists`/`NoExecute`; a toleration cannot match a key prefix, `nodehealth.io/` alone is rejected by the API server (T19) | (`config/manager/manager.yaml`; `charts/node-health-engine/values.yaml` `tolerations`) |
| NHE-30 | MEDIUM | `charts/node-health-engine/templates/deployment.yaml` | FIXED the Pod security context was rendered under `podSecurityContext`, a field that does not exist: a strict API server rejects it, a lenient one drops it, so the manager installed through Helm was not `restricted`. Found by a server-side dry run of the rendered chart; `hack/e2e.sh` runs that check on every e2e run (T21)  The integration suite installs the chart with Helm and reads the Pod security context of the Deployment back (#38, `TestHelmChartRunsACheck`), so the defect fails CI today | (`charts/node-health-engine/templates/deployment.yaml`; `hack/e2e.sh`) |
| NHE-31 | MEDIUM | `test/integration` | PARTLY FIXED the restart scenario passed on the old process, back-to-back runs failed on a Terminating namespace, unguarded Get+Update conflicted with the engine, and the first scenario tainted the node of the manager: all four are fixed. Open: the queue scenario verifies the per-test cap, not the priority order (unit-tested in `engine.SortPending`); the hot-swap has no barrier before the next trigger; two negative assertions read the Node right after the run is final | (`test/integration/scenarios_test.go`) |
| NHE-32 | MEDIUM | `cmd/main.go`, manager Deployment | FIXED (#22, merged as `762f07d`): `GracefulShutdownTimeout` is 0, so a manager that is asked to stop releases its lease at once instead of waiting up to 30 s for its runnables and being killed first (the kubelet gives the Pod 10 s). `TestHandoverOnRollingRestartIsBounded` measures the gap without a leader from the Lease and its events: 1 to 4 s with the fix, 27 to 32 s against the manager without it. The blocker of the original run of the e2e suite was never identified; the review left four remarks in #52 | (`cmd/main.go` `gracefulShutdownTimeout`; `test/integration/handover_test.go`) |
| NHE-33 | HIGH | `.github/workflows` | FIXED (PR #17, merged as `b6f6a89`) the repository uses SHA-256 object ids and `actions/checkout` could not clone it: every workflow, on `main` and on every pull request, failed at "Clone the code" with `couldn't find remote ref <64 hex characters>` (#14). `GIT_DEFAULT_HASH: sha256` on the four clone steps (T25) | (`.github/workflows/*.yml`; T25) |
| NHE-34 | LOW | `hack/e2e.sh` | FIXED (PR #11) the commit that added the Helm check to the script carried `mode change 100755 => 100644`, so `make e2e` failed on a fresh clone with `Permission denied` (#15). The bit is restored inside that commit; a CI check for it is proposed in #27 | (`hack/e2e.sh`; T26) |
| NHE-35 | LOW | `.github/workflows` | FIXED (PR #17, merged as `b6f6a89`) a push to a branch with an open pull request started every workflow twice, for `push` and for `pull_request` (#16); the push trigger is limited to `main` | (`.github/workflows/*.yml`; §11) |
| NHE-36 | HIGH | `hack/e2e.sh`, `Makefile` | FIXED (PR #17, merged as `b6f6a89`; T27) `make e2e` exports `SKIP_BUILD=true`, and the build block of the script was the only place that installed the CRDs and deployed the manager: on a fresh cluster, which is every run of GitHub Actions, the suite never started (`namespaces "node-health-engine-system" not found`). Hidden on the developer machine by the cluster that always had the engine. The deploy now stands after the block and runs on every invocation, busybox goes through `make kind-load`; proven on a fresh cluster (`ok ... 124.909s` and, with `SKIP_BUILD=true`, `ok ... 106.973s`) | (`hack/e2e.sh`; `Makefile`; #18) |
| NHE-37 | LOW | `docs/architecture.md`, `test/integration/handover_test.go`, manifests | OPEN (#52) the review of #22 left four remarks: the figure "15 to 26 s" of the handover is not derived from the timings (about 13 to 24 s), a comment claims a jitter on renewals that does not exist, the diagnostics of the scenario accuse the manager on the path "the connection never breaks", and `terminationGracePeriodSeconds: 10` equals the release budget | (#52) |
| NHE-38 | MEDIUM | `dispatch` | OPEN (#31) a `CheckRun` created by hand with `trigger: Schedule` or `Trigger` is not checked by `--manual-runs-targets-only` and runs the Plugin on any node. Decision: option 1 of the issue (refuse a run whose name is not what the engine would have created) | (`internal/controller/checkrun_controller.go`; `engine.RunName`, `engine.TriggerRunName`) |
| NHE-39 | LOW | CI, `hack/`, `examples/` | OPEN (#48) nothing runs `shellcheck` over the scripts under `hack/`, and nothing applies `examples/` or `config/samples/` against an API server, so a renamed field leaves them wrong | (#48) |
| NHE-40 | MEDIUM | CI, dependencies | OPEN (#49) no `dependabot.yml`, no `govulncheck`: a vulnerable module or an outdated action is noticed by nobody | (#49) |
| NHE-41 | LOW | `test/integration/helpers_test.go` | OPEN (#46) the comment of `workerWithoutManager` says the manager tolerates no taint; stale since NHE-29 | (#46) |

## 11. Environment facts (2026-12-20)

Re-read on 2026-12-20 by reading files only. What is marked "carried over" comes from
2026-12-19 and was not re-checked, because a read-only revision may not run the tools.

- WSL Ubuntu 24.04.5 LTS (carried over); Go 1.27.5 (`/usr/local/go/VERSION`; `go.mod`
  says `go 1.26.0`); `CGO_ENABLED=1` by default and `GOPATH=/home/danil/go` (carried
  over).
- The WSL VM has 14 cores and 7 GB of memory: `nhe` plus **one** throwaway kind cluster of three nodes is the limit (T29; three clusters at once killed the ZCode runtime on 2026-12-20), a parallel build is fine. A second cluster also needs `fs.inotify.max_user_instances` raised
  (`sudo sysctl -w fs.inotify.max_user_instances=1024`; the default of 128 lets six
  nodes crash-loop with `too many open files`, and the change does not survive a
  restart of WSL).
  are the limit, a parallel build is fine and a third cluster is not. A second
  cluster also needs `fs.inotify.max_user_instances` raised
  (`sudo sysctl -w fs.inotify.max_user_instances=1024`; the default of 128 lets six
  nodes crash-loop with `too many open files`, and the change does not survive a
  restart of WSL).
- Docker 29.10.2 with the containerd image store (T2). kind v0.33.0, kubectl client
  v1.38.0, helm v3.22.2 (tool versions carried over).
- kind cluster `nhe`: `nhe-control-plane`, `nhe-worker`, `nhe-worker2`. The kubeconfig
  context `kind-nhe` is the current one; whether the cluster is up was not re-checked.
  `hack/kind/cluster.yaml` names one control-plane node and two workers and pins no
  image: `kindest/node:v1.37.0` is the default image baked into the installed `kind`
  binary.
- Local tooling lives in `bin/`: `controller-gen` v0.22.0, `kustomize` v5.8.1,
  `golangci-lint` v2.16.0 (custom build; an older `golangci-lint-v2.13.1` binary is
  still there). `kubectl` and `kind` are on PATH.
- Images: `nodehealth-engine/manager:dev`, `nodehealth-engine/plugin-taints:dev`,
  `nodehealth-engine/plugin-params:dev`, `busybox:1.36` (the two plugins and busybox are run by
  the integration suite). All four must be in every kind node (T2); `make kind-load` pulls and
  loads all four (`PARAMS_PLUGIN_IMG` is the variable of the third).
  `busybox:1.36` (used by the integration suite as a plugin image). All three must be
  in every kind node (T2); `make kind-load` pulls and loads all three.
- Integration suite: namespace `nhe-it`, manager in `node-health-engine-system`
  (`deploy/node-health-engine-controller-manager`), ServiceAccount `plugin-taints`
  with ClusterRole `nhe-it-plugin-taints` (`get` on nodes), created and removed by
  `TestMain`. Default wait timeout 90 s, poll interval 500 ms. `hack/e2e.sh` sets
  `HELM_CHART_DIR` when `helm` is on the host, which switches the Helm scenario on; a
  scenario of its own is run with `-run` under the lock (§7). The suite is the only
  proof of the cluster that counts (§8.1).
  (`deploy/node-health-engine-controller-manager`), ServiceAccount `plugin-taints`
  with ClusterRole `nhe-it-plugin-taints` (`get` on nodes), created and removed by
  `TestMain`. Default wait timeout 90 s, poll interval 500 ms.
- Manager defaults (`cmd/main.go`): `--max-concurrent-runs=20`,
  `--max-concurrent-per-node=2`, `--pod-start-timeout=30s`, `--keep-failed-pods=false`,
  `--nodetest-concurrency=4`, `--checkrun-concurrency=8`, `--nodehealth-concurrency=4`,
  `--metrics-bind-address=0` (off; the Kustomize manifests and the chart enable it),
  `--health-probe-bind-address=:8081`, `--pprof-bind-address=""` (off),
  `--leader-elect=false` (on in the Kustomize manifests and in the chart),
  `--manual-runs-targets-only=false`, `--zap-devel=true` (a leftover of the scaffold:
  every deployment logs at debug level today, #39). The
  Kustomize manifests pass `--leader-elect`, `--health-probe-bind-address=:8081` and
  the two limits (`config/manager/manager.yaml`); the chart renders every flag from
  `values.yaml` (`queue.podStartTimeout: 30s`, `queue.keepFailedPods: false`,
  `leaderElection.enabled: true`).
- Repository: `github.com/0xmajor0x/0xPulse` (public), default branch `main`, project
  name 0xPulse (T16). It is a SHA-256 repository (T25): object ids have 64 hex
  characters. Worktrees of the workers live under `/home/danil/projects/nhe-wt/`
  (§9); the local directory keeps the old name until the owner renames it.
- Manager Pod: tolerations `node.kubernetes.io/not-ready` and `unreachable` with
  `tolerationSeconds: 300`, then a keyless `Exists`/`NoExecute` (NHE-29, T19), both in
  the Kustomize manifests and as the chart default; `LeaderElectionReleaseOnCancel` is
  on and `GracefulShutdownTimeout` is 0 (NHE-32, fixed); `terminationGracePeriodSeconds: 10`
  in both places, which the unit tests of `cmd` pin against the release budget.
- CI (`.github/workflows`): `lint.yml` builds the lint tool with `make golangci-lint`,
  runs `make lint-config` and `make lint`, fails when a `*.sh` known to git is not stored as
  `100755` (#44), and lints the chart with
  `helm lint charts/node-health-engine`; `test.yml` runs `go test -race -count=1 ./...`
  directly (no `go mod tidy`, no `make test`; the integration suite stays out through
  its build tag); `test-e2e.yml` installs kind v0.33.0 and runs `make e2e` (NHE-10,
  fixed), exporting the kind logs on failure. The workflows run on `pull_request` and
  on `push` to `main` only (issue #16). A push to the base branch or a retarget does
  not re-run the checks of a pull request; a rebase and push of its head branch does.
  `dependabot.yml` opens dependency pull requests weekly on Monday (gomod and
  github-actions, label `dependencies`, prefix `chore(deps)`, the action updates
  grouped into one pull request), `test.yml` runs `govulncheck` after the unit tests
  on every pull request, and `dependencies.yml` reports vulnerabilities and
  `go mod tidy -diff` drift once a day as the issue
  `Dependency report: vulnerabilities or drift`.
- Kubernetes support matrix: `hack/k8s-versions.txt` holds one line per supported
  minor (`<minor> <kind node image>`, oldest first), the rule being the three most
  recent minors upstream maintains (version skew policy; stable is resolved from
  `https://dl.k8s.io/release/stable.txt`). `hack/k8s-versions.sh image <minor>` and
  `hack/k8s-versions.sh minors` read it. The e2e workflow runs one
  `Run on kind (<minor>)` job per minor; locally `make e2e KIND_NODE_IMAGE=<image>`
  picks one (`kind create cluster --image`; `hack/e2e.sh` logs
  `==> Kubernetes <gitVersion> on cluster <name>` before the suite).
- kind node images and binaries: `kindest/node` has no image for 1.38, so the file
  lists `gcr.io/k8s-staging-kind/node:v1.38.0`, the staging image kind `main`
  declares as its default since commit `e0225587c286c597798d06d9603b54597f07cc84`.
  Every CI leg runs the same kind binary, the release v0.33.0: it created a Ready
  three-node cluster from that staging image (server `v1.38.0`, verified locally on
  2026-12-20), so no kind built from `main` is needed until a kind release ships a
  `kindest/node` image for 1.38. The scheduled workflow `k8s-matrix-drift.yml`
  (daily 03:17 UTC) compares the file with the minors derived from `stable.txt`
  and checks that every listed image still resolves in its registry; on drift -
  a minor the file lacks, or a listed image its registry no longer serves - it
  opens or updates the issue `Kubernetes support matrix is behind upstream` and
  names every missing image with its minor; it never fails.
