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
>
>> Revised a third time on 2026-12-20, after the merges of #53, #54, #59, #55,
> #60, #63, #72, #64, #73 and #62: the traps T31 to T38 (a mock client that lost
> its executable bit, the toolchain that CI installs, the metrics endpoint that
> the service proxy cannot reach, a chart that renders `--flag=true`, the
> seconds of `metav1.Time` in a proof of order, a renamed required check, a
> script that changed the shared cluster), rows NHE-31 and NHE-38 and
> NHE-40 to NHE-48, the compatibility matrix over the three Kubernetes minors
> upstream supports, the refusal order at dispatch, and the facts of §7 and §11.
>
> Revised a fourth time on 2026-12-20, after the merges of #75, #76, #82, #81,
> #88, #83, #87, #84, #85, #92, #91 and #79: the traps T39 and T40 (a second
> `EXIT` trap in the e2e script and the shellcheck version that judges it; the
> flags of kubectl 1.38), rows NHE-41 and NHE-49 to NHE-56 (the minors
> Dependabot may bump, the startup line with the Kubernetes version, the cap on
> `status.nodes[]` and what it left open, the owner patch after a refusal, the
> cooldown of the dispatcher, the size cap on params), the adoption of a final
> run and the cooldown of §3.2, the phase predicate of §3.3, seven required
> checks, and the facts of §7 and §11.

> Revised a fifth time on 2026-12-20, after the merges of #94, #110 to #113, #119, #101,
> #120, #129 to #133, #138, #140, #141, #145 to #147, #134, #148 to #151, #139, #143,
> #152, #153, #155, #154, #158 and #159: every row up to NHE-87 fixed and marked with
> its evidence, the derivation of the NodeHealth and the transitions under the cap
> (§3.3), the net under the Pod cleanup (§3.1), a miss of the cache confirmed with the
> API server (§3.2), the byte budgets of both status lists, the events after the status
> write, the order of the action plan (§3.5), the Go side of the enum defaults (§4),
> `make verify-generated` (§7, T17), the trial merge before every merge (T41), the
> CI-first gate (§7, §8.1, §9) and the facts of §11.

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

- **Plugin** (namespaced): the Pod template of a check. Changed at any time, takes effect on
  the next CheckRun. Its controller only reports: the usage (`status.tests`) and an image
  change; it is reconciled when the Plugin changes and when a NodeTest that uses it is
  created, repointed or deleted (#95).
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
| `cmd/main.go`, `cmd/*_test.go` | Wiring: flags, manager, field indexes, controllers, probes; unit tests that keep the repository honest where a shell check would be the alternative (the README against the tree and against the metrics of `engine`, the recipes of the Makefile, the ClusterRole of the chart against `role.yaml`, the issue body of the dependency report, the constants table of `docs/architecture.md`) | — | — | Keep the `+kubebuilder:scaffold:*` markers |
| `config/` | Kustomize: `crd/bases` + `rbac/role.yaml` (generated), `samples/`, `manager/`, `default/`, `prometheus/`, `network-policy/` | — | — | Generated files are never edited by hand |
| `charts/node-health-engine/` | Helm chart | — | — | **Manual mirror**: `crds/*.yaml` and `templates/clusterrole.yaml` copy the generated files |
| `hack/` | `kind-load.sh`, `e2e.sh`, `k8s-versions.sh` and `k8s-versions.txt` (the supported Kubernetes minors and their kind node images), `kind/cluster.yaml`, `boilerplate.go.txt`, `verify-generated.sh` (NHE-69), `dependency-report.sh` (NHE-66) | — | — | Shell scripts; keep `set -euo pipefail`; executable (`100755`, T26) |
| `.github/` | `workflows/` (`lint.yml`, `test.yml`, `test-e2e.yml` with one leg per Kubernetes minor, `k8s-matrix-drift.yml`, `dependencies.yml`; the job `Generated files` lives in `lint.yml`, NHE-69), `dependabot.yml`, `ISSUE_TEMPLATE/` (`bug.yml`, `config.yml`) | — | — | Action pins are commit hashes with the version in a comment; every clone step sets `GIT_DEFAULT_HASH: sha256` (T25) |
| `CONTRIBUTING.md`, `SECURITY.md`, `LICENSE` | How a defect is reported and a change proposed; private vulnerability reporting; Apache-2.0 | — | — | English only (§0.16) |
| `test/integration/` | Integration suite, build tag `integration`: one scenario per file (`scenarios_test.go`, `params_test.go`, `helm_test.go`, `manual_targets_test.go`, `handover_test.go`, `prometheusrule_test.go`) and the helpers in `helpers_test.go`; `load_test.go` is the opt-in load scenario of the dispatcher (`LOAD_TEST=1`, never run by `make e2e`) | `api/v1alpha1`, `internal/engine`, `controller-runtime` client | `internal/controller` | Needs the kind cluster (§7, §11); every wait is a poll with a deadline, never a `time.Sleep` (the measurement window of the load scenario is the one deliberate wait); the marker of the suite on cluster-scoped objects is the label key `nhe.io/scenario` (`scenarioLabel` in `helpers_test.go`): a scenario that creates Nodes sets it and keeps its own cleanup, and `TestMain` deletes every Node that carries the key before the first scenario, waits for them to be gone (60 s) and fails the run over survivors, so a killed run leaves nothing behind (NHE-85, #144) |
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
on a node its NodeTest does not target, only with `--manual-runs-targets-only`),
`NotEngineMade` (with the same flag: a run that claims `trigger: Schedule` or
`Trigger` without the name, slot or nonce the engine gives its own runs, §3.2);
a fatal waiting reason
(`ImagePullBackOff`, `InvalidImageName`, `ErrImageNeverPull`,
`CreateContainerConfigError`, `CreateContainerError`) is recorded verbatim.

Timings (`checkrun_controller.go`): `watchInterval` 2 s (every active run is looked at
again), `podGrace` 15 s (a run is `TimedOut`/`DeadlineExceeded` once its start is more than
`timeout + podGrace` ago, 75 s at the default `timeoutSeconds` of 60), `logGrace` 30 s
(retries to read a finished Pod's output, each read bounded to 15 s); a failed read inside
the grace is a poll, not a reconcile error: `collect` returns `errLogsNotReady` and
`reconcile` requeues on the watch interval instead of handing the key to the backoff of the
queue, so the grace is a bound (#104), `maxLogBytes` 1 MiB, `logTailBytes` 4096 (kept on
unsucceeded runs), `maxPodAttempts` 3. `PodStuck` (`Error`) fires when the Pod is still not
`Running` after `--pod-start-timeout` (default 30 s, `cmd/main.go`). `execute` tests the
deadline before the start timeout, so `PodStuck` is reachable only while `pod-start-timeout
< timeout + podGrace`: with the defaults it is; a NodeTest with `timeoutSeconds` of 15 or
less can never show it (NHE-17). The plugin Pod is deleted when the run is final, unless
`--keep-failed-pods` (default false) keeps the Pods of runs that did not succeed. The final
pass of the reconciler is the net under that cleanup (#98): a run finished by a path that
never looked at its Pod (`PluginNotFound`, `TestNotFound`, `LogsUnavailable`, a delete that
failed) loses the Pod there (`cleanupFinalPod`), and a failed delete comes back as the
reconcile error. A Pod that is being deleted no longer short-circuits the deadline (#103):
past `timeout + podGrace` its run ends `TimedOut`/`DeadlineExceeded` all the same; inside
the deadline it is waited for, and `PodStuck` and the fatal waiting reasons never apply to
it.

### 3.2 The queue

- Pending CheckRuns **are** the queue. `CheckRunReconciler.dispatch` is the only place
  that moves a run to `Running`; it lists Pending and Running runs cluster-wide through
  the field index `status.phase`, charges Running runs against a `engine.Budget`
  (global `--max-concurrent-runs` 20, per node `--max-concurrent-per-node` 2, per
  NodeTest `maxConcurrentRuns`; 0 = unlimited) and admits candidates ordered by
  priority (higher first), creation time, namespace, name.
- Every Pending run requeues itself every 2 s, and `collect` calls `dispatch` again when
  a run finishes. A pass runs at most every `dispatchCooldown` (500 ms) per manager
  process (NHE-27, #91): a call inside the cooldown takes no list at all and returns
  the rest of it, and the reconcile comes back after that plus a fixed offset of the
  run (`dispatchJitter`: FNV-1a over namespace and name, below the 2 s tick), so the
  waiting runs do not return as one burst. A slot that frees is refilled within
  0.5 s to 2.5 s. The passes are counted in
  `node_health_engine_dispatch_passes_total` and timed in
  `node_health_engine_dispatch_duration_seconds` (`engine.ObserveDispatchPass`);
  `TestDispatchPassesAreBounded` is the proof (40 NodeTests, 20 s, at most 100
  passes; 0.5 cores of manager CPU before the cooldown, 0.10 to 0.16 after). The
  clock is the field `now` (nil is the wall clock; `newRunReconciler` gives the
  tests a `steppedClock`, a test of the cooldown itself sets its own).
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
  second event.
- **Every refusal at dispatch goes through `refuse`**: the status write first, the
  owner patch after (`refuseUntargeted`, `refuseUndispatchable` for a missing Plugin
  or params that can never reach a plugin, `refuseNotEngineMade`), and the decision
  is made before the capacity check, so such a run never waits for a slot. The
  owner patch is a plain merge patch: done first, it hands the still Pending copy
  of the lagging cache the current `resourceVersion`, and the refusal lands a
  second time (NHE-43). A refused run is adopted all the same, so it is deleted
  with its NodeTest. The owner patch is best effort: a final run is adopted
  again on its next reconcile (`adoptFinal` in `reconcile`) while its NodeTest
  exists, and the error of that patch is returned (NHE-53). In the suite,
  ownership is asserted on the object `waitForRunOwner` returns, never on the
  snapshot of `waitForRunFinal`: the refusal is written before the owner
  patch, and a poll can fall between the two.
- Under the same flag a run that claims `trigger: Schedule` or `Trigger` is held against the
  shape the engine gives its own runs (NHE-38): a scheduled run is `engine.RunName(test,
  node, spec.scheduledTime)`, a trigger run is `engine.TriggerRunName(test, node, nonce)`
  with the nonce stamped on the run as the `nodehealth.io/trigger` annotation
  (`engine.NameOfEngineRun`). The NodeTest controller stamps it on every trigger run it
  creates: the annotation on the NodeTest alone would not do, a human may change it while
  the run waits in the queue. Anything else is `Error`/`NotEngineMade`. A trigger run whose
  nonce is longer than `engine.MaxTriggerNonceBytes` (128 bytes) is refused the same way
  (#128). It is a consistency check, not a boundary: a hand-made run that carries a forged
  name, slot and nonce passes.
- **A miss of the informer cache is not a deletion (NHE-62, #100).** `lookupTest`,
  `lookupPlugin`, the Node read of `refuseUntargeted` and `adoptFinal` go through
  `getConfirmed`: a NotFound of the cache is confirmed with one read from the API server
  (`APIReader`, `mgr.GetAPIReader()`); only a NotFound of both refuses a run or ends an
  adoption, any other error is returned and retried. An object that only the API server has
  is used for the pass and kept in the cache of the pass. The executor reads the NodeTest
  and the Plugin of a `Running` run through the same door (#137): the run ends
  `TestNotFound` or `PluginNotFound` only when the API server does not have the object
  either, and an error of that read is returned and leaves the run `Running`.
- `node_health_engine_check_runs_total` counts every final run exactly once, the
  ones refused at dispatch included (they carry no duration): `record` calls
  `engine.CountRun`, and the counter has a `reason` label (NHE-42).

### 3.3 Node state is derived, never accumulated

`NodeTest.status.nodes[]` is recomputed on every reconcile from the retained finished runs:
`nodeStates` → `engine.SortRuns` (finish time, then name) → `engine.DeriveNodeState`. A Fail
grows the failure streak, a Pass the success streak, an Error is neutral, and a run that
ended `Error`/`TestNotFound` is the history of no NodeTest (NHE-70, #109): `runViewOf`
leaves it out here and in the checks of the NodeHealth, `adoptFinal` never adopts it, and a
NodeTest created later under the same name neither inherits nor deletes it. The node is
`Failing` once the failure streak reaches `failureThreshold` and stops once the success
streak reaches `successThreshold`. Consequences:

- Nothing is lost on restart; the same history always gives the same state.
- The state is only as correct as the retained history (NHE-07: retention must be at
  least `failureThreshold + successThreshold − 1` runs; `engine.RetentionLimit` makes
  `prune` keep `max(historyLimit, failureThreshold + successThreshold − 1)` finished
  runs per node).
- `metav1.Time` has second precision: runs finishing in the same second are ordered
  by name.
- `status.nodes[]` holds at most `engine.MaxStatusNodes` (1000) entries (NHE-51):
  `nodeStates` derives every target, `engine.TrimNodeStates` keeps the failing ones first
  and the rest by name, and `status.nodesListed` / `status.nodesOmitted` say how the list is
  cut, and so does the byte budget: at most `engine.MaxStatusNodesBytes` (1 MiB) of JSON,
  whichever limit is reached first (NHE-71, #114). The size of an entry is its marshaled
  JSON, about 220 bytes bare and about 19 KB at the worst case of a 512-byte summary and 128
  metric names of 128 bytes, so a metric-heavy plugin is cut by size long before by count;
  the first entry is always kept. The summary, the transition events and the metrics
  registry are computed from the full derivation (`engine.SetTestStates` is fed that one,
  not the status). The cap keeps the status writable: above about 2500 to 7000 targets, by
  the size of an entry, the API server refused the whole write. Closed by #90 (PR #101): the
  NodeHealth of a node is derived from the runs of the node, not out of this list (the
  paragraph at the end of this section).
- A status write that leaves `status.phase` alone (the `attempts` counter of a running run
  whose Pod was recreated) does not reach the NodeTest controller: its `CheckRun` watch
  carries `checkRunPhaseChanged`, an update passes only when the phase moved, create and
  delete pass (NHE-27). What the NodeTest status takes from a run moves with the phase or
  with the run: finished runs are written in one status update, `status.active` counts
  phases, `prune` deletes. The events of a reconcile (`Triggered`, `NodeCheckFailed`,
  `NodeRecovered`) are computed where their cause is derived and recorded after the status
  write succeeded, or when no write was needed (NHE-75, #118): a conflict is a requeue, and
  the retry records each of them once. `PluginUpdated` follows the same order in the Plugin
  controller (NHE-86, #156); `CheckRunReconciler.finish` and `NodeHealthReconciler.announce`
  always did: an event follows the status write that makes its cause durable.

The NodeHealth of a node is derived the same way, never copied out of this list (NHE-52,
#90). `NodeHealthReconciler` lists the finished runs of the node through the field index
`CheckRunNodeIndex` on `spec.node` (registered in `cmd/main.go` and in `newClient`), groups
them by namespace and test, and replays them with `engine.SortRuns` and
`engine.DeriveNodeState` under `engine.SettingsOf`; a test counts for the node when
`engine.Targets` says so, listed in its status or not, so the cap takes neither the check
nor the taint of a node away. The conversion of a run is `runViewOf` (`runview.go`), shared
by the NodeTest and the NodeHealth controller. What wakes it: the fingerprint of the Node, a
phase change of a run of the node (`checkRunPhaseChanged`, `checkrun_predicate.go`), and a
NodeTest event through `nodeTestEvents` (`nodehealth_watches.go`): create and delete pass,
an update passes when the generation moved or the shape of the status list changed, and then
wakes the nodes the old and the new object list, so a node the test stops targeting drops
its check and its actions on that reconcile (#102); every NodeHealth wakes while
`nodesOmitted` is above zero. `status.checks[]` is capped like `status.nodes[]` (NHE-72,
#115): `engine.TrimCheckStates` keeps the failing checks first and the rest by namespace and
name, at most `engine.MaxStatusChecks` (1000) entries and `engine.MaxStatusNodesBytes` (1
MiB) of JSON, the first entry always kept; `checksListed` and `checksOmitted` say how the
list is cut, and the counters, the plan and the health come from the full set.

The transition events cover only the nodes the status lists (#97): `transitionsOf` walks the
trimmed list; a node the cap leaves out records nothing in either direction (its signal is
`summary.failing` and its `NodeHealth`); a node the previous status did not list is reported
as new only when the previous status left nothing out. The rule reads `status.nodesOmitted`
of the previous status, so the call stands before `test.Status` is replaced.

### 3.4 The `NHE_INPUT` contract

The engine injects `NHE_INPUT` (JSON `sdk.Input`: `apiVersion`, `run{name, namespace, uid,
test, plugin, trigger}`, `node`, `deadline`, `params`) plus `NHE_NODE`, `NHE_RUN`,
`NHE_TEST`, `NHE_PLUGIN`, `NHE_TRIGGER`. A plugin prints one JSON line to stdout (`status`
Pass|Fail, `summary`, `metrics` as numbers, `details`) and exits 0, and sends its logs to
stderr. `engine.ParseResult` takes the **last** stdout line that is a JSON object with
`status` `Pass` or `Fail` and decodes cleanly, so a banner or any other line before it is
tolerated and a line that is not a JSON object is skipped. A `{...}` line that does not
decode, or a result with more than 128 metrics or a metric name over 128 characters, is an
error: with exit code 0 the run ends `Error`/`InvalidOutput`, with `malformed result JSON:
...` (the first decode failure) or `no result line: ...` when no result line was found, or
with the message of the violated limit (NHE-12, NHE-20). At most 1 MiB of Pod output is
read, and the last 4096 bytes are kept as `status.log` on runs that did not succeed. Unknown
params fail the run, at the top level, in nested objects and in arrays of objects (T6). The
Input as JSON is bounded by `engine.MaxParamsBytes` (64 KiB): one environment string of a
Linux process carries at most 128 KiB, and the Input holds more than the params. Above the
bound `BuildInput` returns an error that names the size, and every run of the test ends
`Error`/`InvalidParams` at dispatch, without a Pod (NHE-56). Measured without the bound: 128
KiB of params end `Error`/`PluginExited` with a message that names neither params nor size.

### 3.5 The engine owns `nodehealth.io/` on Nodes

Only keys with the prefix `nodehealth.io/` are ever written to or removed from a Node
(`engine.OwnedPrefix`; the CRD enforces the prefix on `actions.*.key`). On every NodeHealth
reconcile `engine.PlanNode` rebuilds that part of the node: everything not owned is kept as
is, everything owned is replaced by the plan built from the tests the node is **failing**
(threshold reached, not merely a Fail verdict). Labels get their `value` or `failing`;
taints get their `value` or `<namespace>.<NodeTest>` shortened to 63 characters. Two tests
claiming the same taint key+effect, or the same label key, collapse into the action of the
lexically first `namespace/name`: the NodeHealth reconcile sorts the NodeTests by namespace
and name right after the `List`, because the informer cache answers in an order that changes
between reconciles and `NodePlan.AddAction` keeps the first action per key (NHE-76, #121);
the `InvalidAction` events come out in the same order. A taint is compared by key + effect +
value only (T4). An action whose value Kubernetes rejects as a label value is skipped and
reported as an `InvalidAction` event on the NodeHealth, never sent to the Node (NHE-02).

Corollaries to remember: a human who adds a `nodehealth.io/*` label or taint loses it
on the next reconcile; when no test targets a node any more (or all tests were
deleted) every engine taint on it disappears within seconds, without a recovery; the
same taints survive an uninstall of the engine and must be removed by hand
(`docs/runbook.md` has the commands).

### 3.6 Scheduling

`engine.ParseSchedule` accepts a 5-field cron expression, `@descriptor` or `@every 1m`,
optionally prefixed with `CRON_TZ=`. A prefix that carries no zone, no space or no
expression (#127) is an error before the library is called (robfig/cron v3.0.1 slices the
zone out of the spec and panics without the space), and `engine.ParseSchedule` turns any
panic of the library into an error. A new NodeTest runs immediately unless `deferFirstRun`
is set; after downtime or `suspend` exactly one catch-up run (the most recent missed slot)
is made; `startingDeadlineSeconds` drops slots older than the deadline. Run names are
deterministic (§4.3): a retry of the same slot creates nothing new. The
`nodehealth.io/trigger` annotation fires a run on every target node when its value differs
from `status.lastTrigger`; the value is a nonce and must be new. It is at most
`engine.MaxTriggerNonceBytes` (128) bytes long (NHE-83, #128): a longer nonce is refused
before anything is created, with `Ready=False`/`InvalidTrigger` and a `TriggerRejected`
event that repeats on every reconcile until the annotation is changed. A trigger that meets
a due slot (#106): `createRuns` returns what it created and `reconcile` appends it before
the trigger is judged, so the trigger follows `concurrencyPolicy` against the run of that
slot: `Forbid` skips it and consumes the nonce, `Replace` replaces the run of the slot,
`Allow` keeps both.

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
   (`SetControllerReference`), Node → NodeHealth (plain owner reference). The controller
   references carry `blockOwnerDeletion: false` (`setControllerOwner`, #124): this engine
   has no finalizer and never deletes in the foreground, and the flag would demand `update`
   on the `finalizers` subresource of the owner wherever
   `OwnerReferencesPermissionEnforcement` runs. Deleting a NodeTest deletes its runs and
   their Pods; nothing needs a finalizer. A CheckRun created by hand gets its NodeTest as
   controller owner when `dispatch` admits it (`CheckRunReconciler.adopt`, best effort;
   NHE-22).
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
    (`listType=map`), and defaults live in two places that must agree: the Go constants in
    `nodetest_types.go` and the `+kubebuilder:default` markers. The two enum defaults hold
    in Go as well (NHE-80, #125): `engine.SettingsOf` maps an empty `concurrencyPolicy` to
    `Forbid`, and every read of `spec.trigger` of a run goes through `engine.TriggerOf`,
    which maps an empty one to `Manual`; the API server applies both on write, the fake
    client does not (T14).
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

**T5 — `MissedSlot` bisects over whole seconds.** `lo, hi` are truncated to whole seconds,
the loop keeps the invariant "a slot exists after `lo` and not after `now`, none in `[hi,
now]`", and the final `Next(lo)` is checked against the untruncated `now`. A year of
downtime with `*/1 * * * *` costs a few dozen `Next` calls instead of about half a million.
robfig's `Next` returns a zero time only when nothing matches within five years;
`MissedSlot` reports no slot for it (`slot.IsZero()`, `TestMissedSlotWithoutAnyOccurrence`),
and `engine.ParseSchedule` rejects such a schedule before anything calls `MissedSlot`
(NHE-28, T22). The sentence that said the opposite stood here for a day: a claim read from
the source is re-read before it is written down. Whole seconds matter because `@every`
schedules round from the nanosecond part of the argument. Do not rewrite it as a
step-by-step walk.

**T6 — `sdk.DecodeParams` enforces exact, case-sensitive keys.**
`encoding/json` matches field names case-insensitively, so `DisallowUnknownFields`
alone happily turns `"maxtaints"` into `maxTaints`. `fieldSet`/`checkKeys` walk the
JSON object first and reject any key the struct does not declare, including nested
objects and objects inside arrays, and the struct values of maps (#117); the keys of a map are data and pass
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

**T17 — Generated files have a second copy under `charts/`.** `make manifests` updates
`config/crd/bases` and `config/rbac/role.yaml` only. After changing API markers copy the
four CRDs to `charts/node-health-engine/crds/` and the rules to
`charts/node-health-engine/templates/clusterrole.yaml`. They were in sync on 2026-12-20;
keep them so (check: `make verify-generated` compares the CRDs of `config/crd/bases`, their
copies under the chart, `role.yaml` and deepcopy with what the markers generate, and the job
`Generated files` runs it on every pull request, NHE-69;
`TestChartClusterRoleMirrorsRoleYaml` compares `templates/clusterrole.yaml` with
`role.yaml`. Neither needs a by-hand step any more).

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
through a port-forward with a token (T36). The baseline of 2026-12-20, 300
NodeTests with 292 runs waiting and 4 running: 1.7 requests/s in total over a
minute (PUT 1.17, POST 0.28, DELETE 0.13, GET 0.13), all of it the traffic of
the runs that start and finish. Waiting runs cost the manager no API requests;
what they cost is dispatch passes (NHE-27).

**T31 — A mock on `PATH` that was written through the UNC path is not executable,
and the real client runs.**
Symptom: a dry-run of the issue script of `dependencies.yml` opened two junk
issues on the real repository (#57 and #58, deleted on 2026-12-20).
Cause: the mock `gh` was rewritten with the Write tool through `\\wsl.localhost\`,
which gives a `100644` file (the pattern of T26); `PATH` skipped it, and the
authenticated `gh` of the machine ran with the arguments of the dry-run.
Fix: `chmod +x` the mock inside WSL right before the run and prove it with
`test -x`; every dry-run that calls a client able to write runs with `GH_TOKEN`
and `GITHUB_TOKEN` emptied, so that the real client cannot authenticate whatever
happens to `PATH`.

**T32 — `actions/setup-go` with `go-version-file: go.mod` installs one exact
release, and pins the go command to it.**
Symptom: `govulncheck ./...` reported 46 findings in CI and 9 on the developer
machine ("... and the Go standard library"); the job log said `Successfully set
up Go version 1.26.0` while the machine has go1.27.5.
Cause: without a `toolchain` line setup-go takes the `go` line (`1.26.0`) and
installs that release, patches not included; it also sets `GOTOOLCHAIN=local`,
so the go command cannot switch to anything newer. The standard library of
go1.26.0 lacks the fixes of the patch releases up to go1.26.12, and every image
CI built was compiled with it.
Fix: `go.mod` carries `toolchain go1.27.5`; setup-go honours it (the log then
says `Successfully set up Go version 1.27.5`). The `go` directive stays
`1.26.0`: it is the minimum for plugin authors who import `pkg/sdk`. Raise
the `toolchain` line with every Go patch release. The toolchain of a job is
read in its "Setup Go" step (`Successfully set up Go version 1.27.5`), never
in the output of the scan: govulncheck v1.11.0 prints no banner that names
the Go version.

**T33 — The service proxy speaks plain HTTP unless the path names the scheme.**
Symptom: `kubectl get --raw /api/v1/namespaces/<ns>/services/<name>:<port>/proxy/...`
answers `BadRequest` for a Service whose backend serves TLS (the metrics Service
of the manager, HTTPS on 8443).
Cause: without a scheme the API server proxies HTTP to a TLS port.
Fix: `services/https:<name>:<port>/proxy/...`, with the port name read from the
Service. For the metrics endpoint of the manager the proxy is a dead end even
with it (T36).

**T34 — A chart renders a boolean flag as `--flag=true`; a test that pins the
bare `--flag` goes red on the next change of the chart.**
Symptom: `TestHelmChartRunsACheck` failed on a pull request that made the chart
helper render `--leader-elect=true`: `want --leader-elect among them`.
Cause: the scenario asserted `slices.Contains(container.Args, "--leader-elect")`.
Fix: assertions on container args go through `helmFlagIsOn` (`helm_test.go`),
which accepts the bare flag and `--flag=true` and rejects `--flag=false`; a new
assertion on args uses it too, never a literal.

**T35 — A proof of order over API objects must control the seconds of
`metav1.Time`.**
Symptom: the priority scenario of the suite passed against an engine whose
dispatcher ignored the priority (found by changing the engine on purpose, #63).
Cause: the low and the high run were created within one second. Creation times
are stored with second precision, so `engine.SortPending` fell back to its
tiebreak by name, and the name of the high run happened to sort first.
Fix: `waitForNextSecond` (a probe ConfigMap that the API server stamps) between
the two creations, and the order of admission is read from a watch on the
CheckRuns: one stream delivers the status writes in the order of the API server,
which polling and `status.startedTime` (seconds only) cannot show.

**T36 — The metrics endpoint of the manager cannot be scraped through the service
proxy: it authenticates, and the proxy forwards no token.**
Symptom: the proxy path of T33 answers `401`, with the kubeconfig of kind (a
client certificate) and with a kubeconfig that carries nothing but a
ServiceAccount token allowed to do it.
Cause: `--metrics-secure` (default true) installs
`filters.WithAuthenticationAndAuthorization`: the manager checks a bearer token
through TokenReview and a SubjectAccessReview on `/metrics`. The proxy of the
API server does not forward the `Authorization` header, so the request reaches
the manager unauthenticated whoever called the proxy.
Fix: `kubectl port-forward service/<metrics service> <free port>:<port name>`
and a token of a ServiceAccount bound to `get` on the non-resource URL
`/metrics` (`kubectl create token`, short lived), over TLS without verifying
the self-signed serving certificate: `setupMetricsScraper` and
`startMetricsForward` in `test/integration/load_test.go`. A kubectl flag cannot
express a subresource for a rule (`kubectl create clusterrole
--resource=services.proxy` is rejected): such a rule needs a manifest.

**T37 — A pull request that renames a required check can never satisfy it.**
Symptom: #62 turned `Run on kind` into `Run on kind (1.36)`, `(1.37)` and
`(1.38)`; every check was green and the pull request stayed `BLOCKED`, because
the protection of `main` still required `Run on kind`, a name that branch no
longer reports.
Cause: the protection matches the names of checks literally, and the branch
that changes the names cannot report the old one.
Fix: merge that one pull request with `gh pr merge --admin` (the administrator
is not bound by the protection: `enforce_admins` is off), and change the
required checks in the same minute (`gh api -X PATCH
repos/<owner>/<repo>/branches/main/protection/required_status_checks
-f 'contexts[]=<check>' ...`), so that the next pull request is judged by the
new names.

**T38 — A script that changes a cluster proves first which cluster that is.**
Symptom: the first attempt of the local 1.36 leg ran `hack/e2e.sh` against the
shared cluster `nhe`: it deployed the default images and re-applied the CRDs
of `main` there, while its owner held the lock and believed to be elsewhere.
Cause: the script reads its settings from the environment (`KIND_CLUSTER`,
`IMG`, `PLUGIN_*_IMG`), and the attempt passed them as arguments, where nothing
reads them; the kubeconfig of the shell was still the one of the user.
Fix: `VAR=value ./hack/e2e.sh` on the command line of the script, or `export`;
the script that wraps it prints `kind get clusters` and
`kubectl config current-context` first and stops unless the context is the one
it created; and after the run the reference manager is read back on `nhe`
(`kubectl -n node-health-engine-system get deploy -o jsonpath=...`), not
assumed. Nothing was left behind on `nhe` that time; the check is what makes
that a fact and not luck.

**T39 — One `EXIT` trap, one `cleanup` function; shellcheck 0.12 is the gate.**
Symptom: a block added to `hack/e2e.sh` set a second `trap ... EXIT` and
repeated the kubeconfig cleanup of the line above in it, with a comment that
says why ("bash replaces an EXIT trap instead of stacking one"). True, and a
trap for the next editor: a third trap would silently drop the namespace
deletion, and the copied line goes stale when the original changes. The single
function was then flagged by shellcheck 0.12.0 as never invoked (`SC2329`),
while the older binary of the host (0.9.0) reports `SC2317` infos instead.
Cause: bash keeps one `EXIT` trap per script; and shellcheck 0.12.0 loses the
linkage between `trap cleanup EXIT` and a function in a script of this size (a
bisect over the file showed that no single line causes it).
Fix: `hack/e2e.sh` has one trap, `trap cleanup EXIT`, and the function stands
above it; a later block adds its step inside the function through a variable
it reads (`${EXAMPLES_NS_CREATED:-0}`: unset when the script fails before the
block, and `set -u` would abort the cleanup itself). The
`# shellcheck disable=SC2329` sits on that function with its reason. The
version that counts is the one CI pins (`shellcheck-py==0.12.0.1` in
`lint.yml`): check a change of a script with that one, in a scratch venv under
`/tmp`, before trusting a local run.

**T40 — kubectl 1.38: `apply --validate=strict`, no `--validation`, no `-o none`.**
Symptom: a server-side dry run stopped with an unknown flag, the next attempt
with `unable to match a printer suitable for the output format "none"`.
Cause: `kubectl apply` takes `--validate=strict` (there is no `--validation`),
and `none` is not an output format of 1.38.
Fix: `kubectl apply --dry-run=server --validate=strict -f <file> >/dev/null`,
in a namespace that exists: a dry run through the API server needs it.

**T41 — A green pull request can break `main`: the protection is not strict, and a clean merge can redeclare.**
Symptom: PR #153 was green on nine checks and `CLEAN`; merged, it would have put two
declarations of `MaxStatusNodesBytes` into `internal/engine/nodestate.go` (found on
2026-12-20 by a trial merge; it never reached `main`). #152 had added the constant
while #153 ran its legs, the texts did not overlap, and git merges such a pair without
a word.
Cause: the required checks of `main` are not `strict`, so GitHub judges a pull request
by the checks of a merge commit with the `main` of its day, and mergeability is a
textual test only. Two pull requests that add a constant, a helper of the same name or
an import to one file are the usual case; a branch that removes what another restores
is the other one: the auto-merge keeps the removal and drops the import.
Fix: nothing is merged on green alone. The head is merged into today's `main` in a
temporary worktree first, and `go build -p 2 ./... && go vet -p 2 ./...` must pass on
the result, and so must the tests of the two cheap packages (`go test -count=1 -p 2
./cmd/ ./internal/engine/`), which compare the documents with the code; a conflict, a
redeclaration, a missing import or a failing one of them sends the pull request back
to its worker with `git merge origin/main` (the merge helper of the architect does the
trial merge before every merge; a worker does it in a scratch worktree before the push:
`git merge --no-commit --no-ff <head>`). Read the merged file, not only the conflicts:
the import block of a file both sides touched is where the auto-merge is wrong.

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

All inside WSL (T9). They are ordered from cheapest to most expensive; run the first four
after every edit of a Go file, the rest when your task touches that layer. When many workers
share the machine (the CI-first flow of §9), a worker runs only the cheap gate: `gofmt`,
both vets, the build and its own tests, every `go` command with `-p 2`; the race run of the
tree and the lint are the jobs `Unit tests` and `golangci-lint` of its pull request. The
commands below are what a quiet machine runs before a push and what the architect runs on
`main` after a batch of merges.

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
- **API or RBAC markers changed:** `make manifests generate`, then sync `charts/` (T17),
  then `make verify-generated` (NHE-69): it regenerates into a temporary directory, never
  into the tree, and the check `Generated files` of the pull request runs the same script.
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
- **Dependencies:** CI runs `govulncheck ./...` after the unit tests (the step
  "Vulnerable functions" of `test.yml`, a called vulnerable function fails the pull
  request) and `go mod tidy -diff` once a day (`dependencies.yml`, NHE-40). Locally:
  `GOBIN=/tmp/nhe-govulncheck go install golang.org/x/vuln/cmd/govulncheck@v1.11.0`
  (the version of the step), `/tmp/nhe-govulncheck/govulncheck ./...` exits 0 and
  `go mod tidy -diff` exits 0. The toolchain decides what the standard library
  reports (T32). Dependabot proposes patches weekly; the minors of `k8s.io/*` are
  ignored on purpose (#71).
- **Another Kubernetes minor:** `make e2e KIND_CLUSTER=<cluster of your own>
  KIND_NODE_IMAGE=$(./hack/k8s-versions.sh image 1.36)` (one throwaway cluster at a
  time, T29). CI runs every minor of `hack/k8s-versions.txt` on each pull request;
  the daily `k8s-matrix-drift.yml` opens an issue when the list falls behind
  upstream or an image of the list no longer resolves.
- **The load scenario** (`TestDispatcherLoad`, opt-in): under the lock, with the
  variables of `TestMain` plus `LOAD_TEST=1` and `-run TestDispatcherLoad`. It
  prints requests per second, CPU cores and dispatch passes of the manager over a
  minute and asserts nothing; the bound CI enforces is in the regular suite
  (`TestDispatchPassesAreBounded`, NHE-27). The scrape of the metrics endpoint
  needs a token and a port-forward (T36).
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

Generated files (a drifted file fails the check `Generated files`; NHE-69):

```bash
wsl.exe -d Ubuntu-24.04 -- bash -l -s <<'EOF'
cd /home/danil/projects/node-health-engine
make verify-generated; echo "EXIT_CODE=$?"
EOF
```

`hack/verify-generated.sh` runs controller-gen with exactly the arguments of
`make manifests generate` into a temporary directory (the tree is never written)
and compares what came out with the CRDs of `config/crd/bases/`, their copies
under `charts/node-health-engine/crds/` (a copy without a generated file, and a
generated CRD without a copy, count as drift too), `config/rbac/role.yaml` and
`api/v1alpha1/zz_generated.deepcopy.go`. It prints the diff of every drifted file
and exits 1; in a worktree give `LOCALBIN` as in the bullet above. The job
`Generated files` of `lint.yml` runs it on every pull request. It does not
compare `charts/node-health-engine/templates/clusterrole.yaml` with `role.yaml`:
`TestChartClusterRoleMirrorsRoleYaml` (`cmd/generated_test.go`, the job
`Unit tests`) does.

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
- [ ] `go test -race -count=1 ./...` output pasted verbatim into the report, not paraphrased
  (in the CI-first flow: the green `Unit tests` and `golangci-lint` jobs of the pull
  request, pasted, plus the output of the worker's own tests).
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
9. **Events and metrics:** reasons are CamelCase and short, messages at most 1024 bytes,
   whatever they are built from: every message goes through `truncateUTF8(msg, 1000)`, the
   one of a plugin summary or of two image names included (NHE-19, NHE-77); new metric
   labels are bounded (no node, pod or metric name from a plugin without a cap).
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
- **One issue, one branch, one worktree.** Every worker gets `git worktree add
  /home/danil/projects/nhe-wt/<name> -b <branch> <base>` and works there; the main tree
  belongs to the architect. The branch is pushed and becomes one pull request (`Fixes #N`,
  based on the branch it was cut from). The architect reviews it and merges it when its
  checks are green and a trial merge into today's `main` builds and vets (T41),
  fast-forwards the main tree and removes the worktree; requested changes go back to the
  same worker. The cluster proof is the three legs of CI: nobody runs the suite on `nhe` for
  a pull request any more.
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

Kept here so nobody rediscovers them or "fixes" them twice; add what you learn. A fixed
defect stays in the table, marked `FIXED` with the evidence, because the "why" prevents
regressions. Every row was re-read from the code on 2026-12-20 between 01:05 and 01:35, by
reading only: nothing was compiled, linted or run, so two rows could not be decided and say
so. Other agents were editing `checkrun_controller.go`, `test/integration` and the API doc
comments during that window; the rows marked "in flux" describe what was there at that
moment and deserve a second look. The rows NHE-42 to NHE-48 were added later the same day,
from the pull requests that closed their issues, with the CI runs of those pull requests as
the evidence, like NHE-49 (#71, PR #75). Open at the end of the day: no row of this table;
every defect found on 2026-12-20 is fixed and marked so with its evidence. What stays open
is not a defect of the code: #77 (the upgrade to controller-runtime v0.26 with the
Kubernetes libraries v0.38), #51 (the release workflow) and #10 (the rename to 0xPulse).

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
| NHE-09 | MEDIUM | `pkg/sdk.checkKeys` | FIXED for arrays (`checkValue` recurses into slices and arrays of structs, `unknown field "items[1].typo"`). Until #117 (PR #141) maps were not visited at all; since then the struct values of a map are checked and only its keys are left alone as data, and `docs/plugin-contract.md` §8 says so | (`pkg/sdk/sdk.go` `checkValue`; `pkg/sdk/regressions_test.go`) |
| NHE-10 | MEDIUM | `.github/workflows/test-e2e.yml` | FIXED the workflow runs `make e2e`, and that target exists (`e2e: kind-up kind-load test-integration`) | (`.github/workflows/test-e2e.yml:44`; `Makefile:84-89`) |
| NHE-11 | MEDIUM | `readLogs`, `SetupWithManager` | FIXED the log request runs under `context.WithTimeout(ctx, 15*time.Second)`, so a hung kubelet blocks a reconcile worker for at most 15 s | (`internal/controller/checkrun_controller.go:594-596` `readLogs`) |
| NHE-12 | MEDIUM | `ParseResult` | FIXED more than 128 metrics or a name over 128 characters is rejected, and the rest of the text is cut instead of rejected: `summary` to 512 bytes (`MaxSummaryBytes`), `details` to the first 32 (`MaxResultDetails`) with every text field cut at 256 bytes (`MaxDetailBytes`); the NodeTest transition events are cut like the others (NHE-19) | (`internal/engine/result.go` constants, `ParseResult`, `Truncate`; `TestParseResultKeepsTextWithinBounds`) |
| NHE-13 | MEDIUM | `plugins/taints` | FIXED by documentation, no `ignoreOwned` param: README section "Thresholds and node actions", `docs/plugin-contract.md` §7 and §12, the worked example `examples/taint-recovery-actions.yaml`, and the plugin's own README ("The engine's own taints count too") | (`plugins/taints/README.md`) |
| NHE-14 | MEDIUM | `CheckRunSpec.Node` | FIXED behind a flag (#21, merged as `892d514`): `--manual-runs-targets-only` (default off) makes `dispatch` end a manual CheckRun whose node is not a target of its NodeTest as `Error`/`NodeNotTargeted`, before the owner patch, never admitted, never charged, never given a Pod. Off by default: an installation keeps the right to probe any node; the flag is not a security boundary (a forged run that carries the name, the slot and the nonce of an engine-made run passes, NHE-38). Chart value `queue.manualRunsTargetsOnly`; integration scenario `TestManualRunTargetsOnly`, which fails against a manager without the wiring, against one that checks scheduled runs too, and against one that refuses every manual run | (`internal/controller/checkrun_controller.go` `refuseUntargeted`; `internal/engine/result.go`; `test/integration/manual_targets_test.go`) |
| NHE-15 | MEDIUM | `NodeHealth.reconcile`, `engine.Summarize` | FIXED NodeHealth counts a node as `passing` only when it is not failing, so the health is no longer `Degraded` with "1 passing, 1 failing of 1 tests". `engine.Summarize` still counts a recovering node in both `summary.pass` and `summary.failing`; the field doc now says so | (`internal/controller/nodehealth_controller.go:103-108`; `internal/engine/nodestate.go:104-123`; `api/v1alpha1/nodetest_types.go:162-164`) |
| NHE-16 | MEDIUM | `engine.RunName` | FIXED run names are `<test>.<node>.<slot unix>`: sanitized parts joined with a dot, which sanitizing never produces, plus a hash suffix when sanitizing lost information or the name is too long | (`internal/engine/names.go:46-78`) |
| NHE-17 | LOW | `cmd/main.go` | FIXED `--pod-start-timeout` defaults to 30 s, shorter than `timeout + podGrace` (75 s at the default `timeoutSeconds` of 60), so `PodStuck` is reachable. Nothing validates the relation: a NodeTest with `timeoutSeconds` of 15 or less still cannot show it (§3.1) | (`cmd/main.go:100-101`; `internal/controller/checkrun_controller.go:413-426`; `api/v1alpha1/nodetest_types.go:27`; chart default `charts/node-health-engine/values.yaml:49-52`) |
| NHE-18 | LOW | `engine.Tail` | FIXED `Tail` steps forward to a rune start and then to the next line boundary, so the kept tail is valid UTF-8 | (`internal/engine/result.go:277-289`) |
| NHE-19 | LOW | `CheckRunReconciler.record` | FIXED the event message of a run is cut with `truncateUTF8(msg, 1000)` before `Eventf`, and so are `NodeCheckFailed` and `NodeRecovered` (in `transitionsOf`, named `emitTransitions` until #118); the text a plugin reports is already bounded by `ParseResult` (NHE-12) | (`internal/controller/checkrun_controller.go` `record`; `internal/controller/nodetest_controller.go` `transitionsOf`, `record`; `TestCheckRunCutsTheEventMessageOfALongOutcome`) |
| NHE-20 | LOW | `ParseResult`, `Judge` | FIXED a `{...}` line that does not decode is reported as `malformed result JSON: <err>` when no result line exists; a Pod that failed without reason or message gets "the plugin Pod failed before the container started" | (`internal/engine/result.go:90-131`, `:262-273`) |
| NHE-21 | LOW | `engine.BuildPod` | FIXED the Plugin's `spec.pod.env` comes first and the `NHE_*` variables are appended after it, so the engine's variables win | (`internal/engine/pod.go:150-154`) |
| NHE-22 | LOW | `CheckRunReconciler.adopt` | FIXED `dispatch` makes the NodeTest the controller owner of every run that has none, before the capacity check and whatever else can fail, and the executor repeats the patch on every pass while the run is active (a single refused patch on a busy API server used to leave the run ownerless for good; seen once in the e2e suite on 2026-12-20, the error line of that run is lost). A final run without a controller owner is adopted again on its next reconcile (`adoptFinal`, NHE-53); only a run whose NodeTest is gone stays ownerless | (`internal/controller/checkrun_controller.go` `adopt`, `adoptFinal`; `TestCheckRunAdoptsRunsWithoutController`, `TestCheckRunRetriesAdoptionWhileActive`; the integration scenario `TestManualRunTriggerIdempotencyHistoryGCAndPluginHotSwap` asserts the owner and that deleting the NodeTest deletes the manual run) |
| NHE-23 | LOW | `pkg/sdk` | FIXED (#20, merged as `d4f4a79`): a number in `params` is decoded as `json.Number` and moves into an `int64` or `uint64` with every digit (`engine.parseParams` validates the JSON first, `sdk.decodeJSON` uses `UseNumber`); `SetLogger` writes under `loggerMu`; `--params-file` is read through `io.LimitReader` and rejected above 4 MiB; `ReadInput` refuses another `apiVersion`. The limit that stays is the API server's: it keeps an integer exact up to 2^63-1 and stores anything bigger as the nearest `float64` (`test/integration/params_test.go`, both cases) | (`pkg/sdk/sdk.go`; `internal/engine/pod.go`; `test/plugins/params`) |
| NHE-24 | LOW | RBAC markers | FIXED every marker grants only what is called: the NodeTest reconciler `get;list;watch;create;delete` on `checkruns`, the CheckRun reconciler `patch` (`adopt`); the chart's `clusterrole.yaml` mirrors `role.yaml` rule for rule | (`config/rbac/role.yaml`; `charts/node-health-engine/templates/clusterrole.yaml`; the check is in §7) |
| NHE-25 | LOW | `go.mod`, `Makefile`, `.golangci.yml` | FIXED ginkgo and gomega are gone from `go.mod`; the exclusion paths are anchored; `make e2e` builds the images once (the target exports `SKIP_BUILD=true` for the script); the tools are rebuilt when the Makefile changes, not whenever `bin/` changes (order-only prerequisite) | (`Makefile`) |
| NHE-26 | LOW | `test/integration` | FIXED the sleeps are gone: `waitForQueuedBehind` waits for the queue state its scenario needs, `waitForReconcileAfter` waits for `status.observedGeneration`. The suite passed four times in a row on 2026-12-20 | (`test/integration/helpers_test.go`; what is still weak is NHE-31) |
| NHE-27 | MEDIUM | `dispatch`, `runToTest` | FIXED (#8, PR #91, merged as `16552ea`) every Pending run called `dispatch` on each of its 2 s ticks, so N waiting runs meant N passes per tick, each one two indexed Lists and a sort over the whole queue; the manager burned 0.5 cores at 300 waiting runs. A cooldown of 500 ms under `dispatchMu` bounds it at two passes a second per process: a call inside the cooldown takes no list and returns the rest of it, and the reconcile requeues after that plus a fixed offset of the run. The `CheckRun` watch of the NodeTest controller carries `checkRunPhaseChanged` (§3.3). `node_health_engine_dispatch_passes_total` and `node_health_engine_dispatch_duration_seconds` make the bound visible; `TestDispatchPassesAreBounded` fails against a manager without it (35 passes in 20 s with the cooldown, at most 100 allowed). The limits stay per manager process | (`internal/controller/checkrun_controller.go` `dispatch`, `dispatchCooldown`, `dispatchJitter`; `nodetest_controller.go` `checkRunPhaseChanged`; `internal/engine/metrics.go` `ObserveDispatchPass`; `test/integration/dispatch_test.go`) |
| NHE-28 | HIGH | `engine.ParseSchedule` | FIXED an expression without an occurrence (`0 0 31 2 *`) parsed, was reported `Ready`, created one run for the zero slot and was then retried every second with a failed Create per target node; now rejected with `InvalidSchedule`, and `MissedSlot` reports no slot for such a schedule (T22) | (`internal/engine/schedule.go`; `TestParseScheduleRejectsExpressionsWithoutOccurrence`, `TestMissedSlotWithoutAnyOccurrence`, `TestNodeTestRejectsScheduleWithoutOccurrence`) |
| NHE-29 | HIGH | `config/manager/manager.yaml`, chart | FIXED the manager had no toleration for `NoExecute` taints, so its own taint action evicted it, and on a cluster without another node it could never lift the taint again (the integration suite evicted the manager once). Now two default tolerations towards a NotReady node (300 s) and a keyless `Exists`/`NoExecute`; a toleration cannot match a key prefix, `nodehealth.io/` alone is rejected by the API server (T19) | (`config/manager/manager.yaml`; `charts/node-health-engine/values.yaml` `tolerations`) |
| NHE-30 | MEDIUM | `charts/node-health-engine/templates/deployment.yaml` | FIXED the Pod security context was rendered under `podSecurityContext`, a field that does not exist: a strict API server rejects it, a lenient one drops it, so the manager installed through Helm was not `restricted`. Found by a server-side dry run of the rendered chart; `hack/e2e.sh` runs that check on every e2e run (T21)  The integration suite installs the chart with Helm and reads the Pod security context of the Deployment back (#38, `TestHelmChartRunsACheck`), so the defect fails CI today | (`charts/node-health-engine/templates/deployment.yaml`; `hack/e2e.sh`) |
| NHE-31 | MEDIUM | `test/integration` | FIXED (#63, merged as `9a8f8e3`) all four gaps are closed, and every fix was shown to fail against an engine changed to be wrong: the priority is proven by `TestQueuePriorityGivesTheFirstFreeSlotToTheHighPriorityRun` (two slow runs hold both slots of a node; a low and a high run are queued, the low one first and in an earlier second, T35; the order of admission is read from a watch on the CheckRuns, one stream in the order of the status writes), the hot-swap waits for `status.observedPluginResourceVersion` to equal the `resourceVersion` of the Plugin (`waitForPluginObserved`; the NodeTest controller and the dispatcher read Plugins from one cache), the negative assertions on node actions wait for the NodeHealth to carry the state derived from the run (`waitForRunInNodeHealth`), and the immutability scenario repeats its update on a conflict (`retryOnConflict`) and asserts the 422 with the CEL message | (`test/integration/scenarios_test.go`, `helpers_test.go`; `api/v1alpha1/nodetest_types.go` `ObservedPluginResourceVersion`; `TestNodeTestReportsTheVersionOfThePluginItRead`) |
| NHE-32 | MEDIUM | `cmd/main.go`, manager Deployment | FIXED (#22, merged as `762f07d`): `GracefulShutdownTimeout` is 0, so a manager that is asked to stop releases its lease at once instead of waiting up to 30 s for its runnables and being killed first (the kubelet gives the Pod 10 s). `TestHandoverOnRollingRestartIsBounded` measures the gap without a leader from the Lease and its events: 1 to 4 s with the fix, 27 to 32 s against the manager without it. The blocker of the original run of the e2e suite was never identified; the review left four remarks in #52 | (`cmd/main.go` `gracefulShutdownTimeout`; `test/integration/handover_test.go`) |
| NHE-33 | HIGH | `.github/workflows` | FIXED (PR #17, merged as `b6f6a89`) the repository uses SHA-256 object ids and `actions/checkout` could not clone it: every workflow, on `main` and on every pull request, failed at "Clone the code" with `couldn't find remote ref <64 hex characters>` (#14). `GIT_DEFAULT_HASH: sha256` on the four clone steps (T25) | (`.github/workflows/*.yml`; T25) |
| NHE-34 | LOW | `hack/e2e.sh` | FIXED (PR #11) the commit that added the Helm check to the script carried `mode change 100755 => 100644`, so `make e2e` failed on a fresh clone with `Permission denied` (#15). The bit is restored inside that commit; a CI check for it is proposed in #27 | (`hack/e2e.sh`; T26) |
| NHE-35 | LOW | `.github/workflows` | FIXED (PR #17, merged as `b6f6a89`) a push to a branch with an open pull request started every workflow twice, for `push` and for `pull_request` (#16); the push trigger is limited to `main` | (`.github/workflows/*.yml`; §11) |
| NHE-36 | HIGH | `hack/e2e.sh`, `Makefile` | FIXED (PR #17, merged as `b6f6a89`; T27) `make e2e` exports `SKIP_BUILD=true`, and the build block of the script was the only place that installed the CRDs and deployed the manager: on a fresh cluster, which is every run of GitHub Actions, the suite never started (`namespaces "node-health-engine-system" not found`). Hidden on the developer machine by the cluster that always had the engine. The deploy now stands after the block and runs on every invocation, busybox goes through `make kind-load`; proven on a fresh cluster (`ok ... 124.909s` and, with `SKIP_BUILD=true`, `ok ... 106.973s`) | (`hack/e2e.sh`; `Makefile`; #18) |
| NHE-37 | LOW | `docs/architecture.md`, `test/integration/handover_test.go`, manifests | FIXED (#52, PR #73): the window after the death of a holder without a release is derived in one sentence from the three timings ("about 13 s to 24 s") and `TestLeaseHandoverWindowMatchesTheArchitectureDocument` pins the two numbers; the comment on jitter says what client-go does (the holder renews flat, only the attempts of a candidate are stretched); `engine.DiagnoseBrokenConnection` decides the message of the scenario, so a connection that never breaks is reported and not accused; `terminationGracePeriodSeconds` is 15 s in the manifests and the chart, with `TestManagerPodOutlivesTheLease` expecting at least that. The arithmetic lives in `internal/engine/lease.go` | (`internal/engine/lease.go`, `lease_test.go`; `cmd/main_test.go`; `config/manager/manager.yaml`; `charts/node-health-engine/values.yaml`) |
| NHE-38 | MEDIUM | `dispatch` | FIXED (#31, PR #64): under `--manual-runs-targets-only` a run that claims `trigger: Schedule` or `Trigger` is refused as `Error`/`NotEngineMade` unless it has the shape the engine gives its own runs (`engine.NameOfEngineRun`: the name of the slot for a scheduled run, the name of the nonce for a trigger run). The NodeTest controller stamps the nonce on every trigger run it creates (`nodehealth.io/trigger` on the CheckRun), because the annotation on the NodeTest may change while the run waits. A consistency check, not a boundary (§3.2). Upgrade note: a trigger run still Pending from a manager without the stamp is refused after the upgrade, with the flag on | (`internal/controller/checkrun_controller.go` `refuseNotEngineMade`; `internal/engine/names.go`; `test/integration/manual_targets_test.go`) |
| NHE-39 | LOW | CI, `hack/`, `examples/` | FIXED (#48, PR #79, merged as `6c71873`) nothing ran `shellcheck` over the scripts under `hack/`, and nothing applied `examples/` or `config/samples/` against an API server, so a renamed field left them wrong. `lint.yml` has the job `Shellcheck` (`shellcheck hack/*.sh`, the binary pinned through `shellcheck-py==0.12.0.1`; an exclusion lives in the script as a `# shellcheck disable=` with its reason, T39), and `hack/e2e.sh` sends every manifest of `examples/` and `config/samples/` through a server-side dry run with strict field validation, in the namespace `node-health` that it creates when missing and deletes on exit only when it created it (T40). The first version of that block set a second `EXIT` trap; one `cleanup` function now | (`.github/workflows/lint.yml`; `hack/e2e.sh`) |
| NHE-40 | MEDIUM | CI, dependencies | FIXED (#49, PR #59, merged as `fa42760`): `.github/dependabot.yml` (`gomod` and `github-actions`, weekly on Monday, label `dependencies`, the action updates grouped into one pull request), the step "Vulnerable functions" of `test.yml` (`govulncheck ./...`, a called vulnerable function fails the pull request), and the daily report of `dependencies.yml` as one issue, `Dependency report: vulnerabilities or drift`, that closes itself when both checks are clean. The first run of the step was red on `main` itself (NHE-47) | (`.github/dependabot.yml`; `.github/workflows/test.yml`, `dependencies.yml`) |
| NHE-41 | LOW | `test/integration/helpers_test.go` | FIXED (#46, PR #76, merged as `bab2da5`) the comment of `workerWithoutManager` said the manager tolerates no taint, stale since NHE-29. It says now why the helper stays: the manager tolerates every `NoExecute` taint, so an engine taint on its node no longer evicts it, but the scenarios taint the node under test with `NoSchedule`, which the manager does not tolerate, so a manager Pod that restarts while the taint is on could not be replaced there and the leader lease would move in the middle of the test | (`test/integration/helpers_test.go` `workerWithoutManager`) |
| NHE-42 | MEDIUM | `CheckRunReconciler.record`, `engine.CountRun` | FIXED (#29, PR #60, merged as `ae7faa8`) runs refused at dispatch never started, carried no duration and were not counted in `node_health_engine_check_runs_total`. `record` counts every final run through `engine.CountRun`, and the counter carries a `reason` label (the vocabulary of `internal/engine/result.go`, empty for `Succeeded`); a stale pass over the refused run counts nothing because its write ends in a conflict | (`internal/engine/metrics.go`; `TestCheckRunCountsARunRefusedAtDispatch`, `TestCountRunCountsEveryFinalRun`; `docs/runbook.md` metrics table) |
| NHE-43 | MEDIUM | `CheckRunReconciler.dispatch` | FIXED (#30, PR #60): `PluginNotFound` and `InvalidParams` were refused after the owner patch, which handed the still Pending copy of the lagging cache the current `resourceVersion`; the refusal landed a second time, with a second event. Every refusal at dispatch goes through `refuse` now: the status write first, the owner patch after, and the two checks sit before the capacity check, so such a run never waits for a slot | (`internal/controller/checkrun_controller.go` `refuse`, `refuseUndispatchable`; `TestCheckRunDoesNotRefuseTwiceForAMissingPlugin`) |
| NHE-44 | HIGH | `go.mod`, CI | FIXED (#61, PR #59): `govulncheck` found nine called vulnerabilities in `golang.org/x/net`, `google.golang.org/grpc` and the OpenTelemetry modules of `main`, and `go.mod` was not tidy (`sigs.k8s.io/yaml` direct but listed `// indirect`). Bumped to the fixed versions (`x/net v0.64.0`, `grpc v1.83.1`, `otel v1.47.0`, `otlptrace v1.45.0`), tidied, and the standard library of go1.26.0 that CI built with replaced through `toolchain go1.27.5` (T32). From here the step "Vulnerable functions" keeps it so | (`go.mod`; `.github/workflows/test.yml`) |
| NHE-45 | MEDIUM | `cmd/main.go` | FIXED (#39, PR #55, merged as `1f09e28`): `zap.Options{Development: true}` made `--zap-devel` default to true, so every deployment logged at debug level with the console encoder; the option is false now, `TestProductionLoggingIsTheDefault` pins it, the Kustomize manifest passes `--zap-time-encoding=rfc3339`, and `hack/e2e.sh` turns development mode on for the suite only | (`cmd/main.go` `parseFlags`; `cmd/main_test.go`; `hack/e2e.sh`) |
| NHE-46 | MEDIUM | `charts/node-health-engine/` | FIXED (#37 and #45, PR #55): the chart rendered a subset of the flags and the rest went through `extraArgs`; every flag has a value now (`logging.*`, `metrics.enableHttp2`, `metrics.certPath` with its name and key, booleans as `--flag=true`), and `TestChartRendersEveryManagerFlag` fails when a flag of the binary has no value (`--zap-encoder` and `--zap-stacktrace-level` are the two that go through `extraArgs`). The notes after an install list the Pods of the release instead of selecting on a label the Pods do not carry. A test that pins the bare `--leader-elect` went red on the explicit form (T34) | (`charts/node-health-engine/values.yaml`, `templates/_helpers.tpl`, `templates/NOTES.txt`; `cmd/main_test.go`) |
| NHE-47 | LOW | `test/integration` | FIXED (#34, PR #72, merged as `0f1c141`): nothing measured the manager while runs waited. `TestDispatcherLoad` is the opt-in load scenario (`LOAD_TEST=1`, `LOAD_TESTS=<n>`): requests per second per method from `rest_client_requests_total`, CPU cores and dispatch passes over a minute. Baseline of 2026-12-20 at 300 NodeTests (292 waiting, 4 running): 1.7 requests/s. The scrape took three attempts (T33, T36) | (`test/integration/load_test.go`) |
| NHE-48 | MEDIUM | CI | FIXED (#42, PR #62): the suite ran on one Kubernetes version, whatever the installed kind defaulted to. `hack/k8s-versions.txt` lists the three most recent minors upstream supports with their kind node images (for 1.38 the staging image, until a kind release ships one); the e2e workflow runs one leg per minor; `k8s-matrix-drift.yml` compares the list with `stable.txt` every day and checks that every image resolves, and opens one issue otherwise. The first run of the 1.38 leg was red on the race NHE-31 had just fixed; green after the rebase | (`.github/workflows/test-e2e.yml`, `k8s-matrix-drift.yml`; `hack/k8s-versions.txt`, `hack/k8s-versions.sh`; `Makefile` `KIND_NODE_IMAGE`) |
| NHE-49 | MEDIUM | `.github/dependabot.yml`, `go.mod` | FIXED (#71, PR #75, merged as `1d0c31f`) Dependabot opened the minors of the Kubernetes libraries one by one (#66, #69, #70 against v0.38.0), and none could compile: the libraries move together and `sigs.k8s.io/controller-runtime` v0.25 is built against k8s.io v0.37. The minors and majors of `k8s.io/*` and of controller-runtime are ignored now; patch updates keep coming (controller-runtime v0.25.3 is one, PR #83). The upgrade to v0.38 is one pull request of its own, after the release of controller-runtime v0.26 (#77), proven by the matrix. `sigs.k8s.io/structured-merge-diff` and `sigs.k8s.io/json` carry their own versioning and cannot be filtered by pattern: a pull request that bumps one of them alone is closed by hand | (`.github/dependabot.yml` `ignore`; #77) |
| NHE-50 | LOW | `cmd/main.go` | FIXED (#43, PR #81, merged as `86264b4`) the manager started on any API server and said nothing about its version. `logServerVersion` reads it once before the manager is built (discovery client, bounded to 10 s, never exits, never retries) and logs `Kubernetes server version` with the supported minors, or the message `is outside the supported minors`. The line is at Info in both cases: logr has no warning level. `engine.SupportedKubernetesMinors` mirrors `hack/k8s-versions.txt` and `TestSupportedKubernetesMinorsMatchTheVersionsFile` fails when the two disagree; the scenario `TestManagerLoggedTheSupportedMinors` reads the line from the log of the manager Pod | (`internal/engine/supported.go`; `cmd/main.go` `logServerVersion`; `test/integration/supported_version_test.go`) |
| NHE-51 | MEDIUM | `NodeTest.status.nodes[]` | FIXED (#80, PR #88, merged as `4ff25c7`) the status held one entry per target and no cap: above about 2500 to 7000 targets, by the size of an entry, the write failed with `Request entity too large` (not a conflict, so no requeue) and the status of the test never moved again. `status.nodes[]` holds at most `engine.MaxStatusNodes` (1000) entries now: `engine.TrimNodeStates` keeps the failing nodes first and the rest by name, `status.nodesListed` and `status.nodesOmitted` say how the list is cut, and the summary, the transition events and the metrics registry are computed from the full derivation. What it left open is NHE-52 | (`internal/engine/nodestate.go` `TrimNodeStates`; `internal/controller/nodetest_controller.go`; `TestNodeTestKeepsStatusNodesUnderTheLimit`) |
| NHE-52 | MEDIUM | `nodehealth_controller.go` | FIXED (#90 and #102, PR #101, merged as `aadc63e`) `NodeHealthReconciler` copies the state of a node out of `NodeTest.status.nodes[]` (`stateOnNode`) and wakes the listed nodes only (`testToNodes`), so since NHE-51 a node the status leaves out loses the check of the test (its `NodeHealth` reads `Unknown`), and beyond 1000 failing nodes of one test its taint and label too. Fixed: the NodeHealth derives `checks[]` from the finished runs of the node (an index on `CheckRun.spec.node`), woken by the Node, the CheckRuns of the node whose phase changed, and the spec or targets of a NodeTest | (`internal/controller/nodehealth_controller.go`, `nodehealth_watches.go` `nodeTestEvents`, `checkrun_predicate.go`, `indexes.go` `CheckRunNodeIndex`, `runview.go` `runViewOf`; `TestNodeHealthOfANodeTheStatusLeavesOut`, `TestNodeHealthOfANodeTheTestStopsTargeting`; `test/integration/nodehealth_omitted_test.go`) |
| NHE-53 | LOW | `CheckRunReconciler.refuse`, `reconcile` | FIXED (#89, PR #92, merged as `178cff0`) `refuse` writes the refusal and then patches the NodeTest in as owner; that patch is best effort, and a final run was never looked at again, so a refused run whose owner patch failed stayed ownerless for good. And `TestManualRunTargetsOnly` asserted the owner from the snapshot of the poll that first saw the final phase, a window of a few milliseconds between the two writes: that turned the 1.37 leg of PR #81 red. Now `reconcile` adopts a final run without a controller owner while its NodeTest exists (`adoptFinal`) and returns a failed patch as the reconcile error, so the retry comes back with the backoff of the controller; a run whose NodeTest is gone is left alone, no write and no error. The suite reads ownership through `waitForRunOwner` (a fresh read with a deadline), and `TestAFinalRunWithoutOwnerIsAdoptedAgain` strips the owner references of a finished run and requires them back: 92 s at the deadline against the manager without the change, 3.6 s with it | (`internal/controller/checkrun_controller.go` `adoptFinal`; `adopt_final_test.go`; `test/integration/helpers_test.go` `waitForRunOwner`) |
| NHE-54 | LOW | `README.md`, `docs/` | FIXED (#74, PR #87): the reason `NotEngineMade` (NHE-38) was missing from the reason tables of the README and the runbook and from the description of the dispatcher; the invariant "the targets-only flag is not a security boundary" in `docs/architecture.md` still said a hand-made run that claims `Schedule` runs on any node | (`README.md` reasons; `docs/runbook.md` §2.1; `docs/architecture.md` section 4) |
| NHE-55 | LOW | `README.md` | FIXED (#56, PR #82, merged as `2d8562f`) the section "Development and testing" was behind the tree (`SKIP_BUILD`, `KIND_CLUSTER`, the third image, the variables of `TestMain`, the layout). Two tests keep it honest: `TestReadmeListsEveryTopLevelDirectory` and `TestReadmeNamesEveryMakeTarget` (every target `make help` prints has a row) | (`cmd/readme_test.go`) |
| NHE-56 | MEDIUM | `engine.BuildInput` | FIXED (#78, PR #94, merged as `1497ef9`) the params of a NodeTest had no size cap, and the whole Input goes into the environment variable `NHE_INPUT` of the plugin Pod: Linux limits one environment string to 128 KiB (`MAX_ARG_STRLEN`). Measured on a manager without the cap: 64 KiB and 100 KiB of params reach the plugin, 128 KiB and 200 KiB end `Error`/`PluginExited` ("the plugin exited with code 255 without printing a result"), a message that names neither params nor size. `engine.MaxParamsBytes` (64 KiB) bounds the Input as JSON, `BuildInput` returns an error above it, and `refuseUndispatchable` turns it into `Error`/`InvalidParams` at dispatch with the size in the message. `TestParamsOverTheLimitAreRefusedAtDispatch` runs 16 KiB, the boundary (computed in the scenario with `engine.BuildInput`) and 200 KiB. The first CI run of that scenario hit NHE-62: it now waits for the NodeTest to be Ready before it creates the run | (`internal/engine/pod.go` `MaxParamsBytes`, `BuildInput`; `internal/engine/pod_test.go` `TestBuildInputRefusesAnInputOverTheLimit`; `test/integration/params_size_test.go`) |
| NHE-57 | MEDIUM | `plugin_controller.go` | FIXED (#95, PR #113, merged as `5964fe8`) `PluginReconciler` watched `Plugin` only, so `status.tests` (the `Tests` column) was computed once and stayed stale from the first NodeTest on. Fixed: the controller watches `NodeTest`; create and delete pass, an update passes on a change of `metadata.generation` and enqueues the Plugin of the old and of the new `spec.plugin` | (`internal/controller/plugin_controller.go` `nodeTestToPlugins`, `pluginUsageOf`; `plugin_watch_test.go`; `test/integration/plugin_usage_test.go` `TestPluginUsageFollowsItsNodeTests`) |
| NHE-58 | MEDIUM | `engine.Targets` | FIXED (#96, PR #110, merged as `5f59d49`) a selector key that the node does not carry read as `""`, so `nodeSelector: {node-role.kubernetes.io/control-plane: ""}` matched every worker - runs, transition events and node actions on the wrong nodes. Fixed: the presence of the key is required; a key present with an empty value matches the empty value, as Kubernetes treats `key: ""` | (`internal/engine/targeting.go`; `targeting_test.go` `TestTargetsSelectorValues`, `TestSelectNodesEmptySelectorValue`) |
| NHE-59 | MEDIUM | `emitTransitions` | FIXED (#97, PR #119, merged as `7bbb8a4`) the baseline of the transition events was the capped status, so for failing nodes beyond `engine.MaxStatusNodes` `NodeCheckFailed` was recorded on every reconcile of the test and `NodeRecovered` never. Fixed: a node the previous status did not list gets `NodeCheckFailed` only when the previous status left nothing out; a test that leaves nodes out reports them through `summary.failing` and their `NodeHealth` | (`internal/controller/nodetest_controller.go` `emitTransitions`; `nodetest_transitions_test.go`) |
| NHE-60 | MEDIUM | `execute`, `collect`, `reconcile` | FIXED (#98, PR #112, merged as `02a0002`) a run finished on `TestNotFound`, `PluginNotFound` or `LogsUnavailable` kept its plugin Pod, and a failed delete after the final status was never retried; the Pod went only when the CheckRun was pruned. Fixed: the final path of `reconcile` deletes the Pod by `engine.PodName` unless `KeepFailedPods` keeps the Pod of a run that did not succeed, and returns a failed delete as the reconcile error | (`internal/controller/checkrun_controller.go` `cleanupFinalPod`; `checkrun_pod_cleanup_test.go`; `test/integration/pod_cleanup_test.go` `TestAFinishedRunLeavesNoPod`) |
| NHE-61 | MEDIUM | `engine.DeleteTest`, `engine.DeleteNodeHealth` | FIXED (#99, PR #111, merged as `0faecc8`) the run counter and the two histograms kept the series of every deleted test, and four families kept the series of a deleted node. Fixed: `DeletePartialMatch` on every per-test family by `namespace` and `test`, on every per-node family by `node`; the counter of a test created again starts at zero | (`internal/engine/metrics.go` `DeleteTest`, `DeleteNodeHealth`; `TestDeleteTestDropsEverySeriesOfTheTest`, `TestDeleteNodeHealthDropsEverySeriesOfTheNode`) |
| NHE-62 | MEDIUM | `lookupTest`, `lookupPlugin`, `refuseUntargeted` | FIXED (#100, PR #120, merged as `f6f95a8`) a miss of the informer cache was taken for a deletion: a run that reached the dispatcher before its NodeTest (or Plugin, or Node) was in the cache was refused for good as `TestNotFound`, `PluginNotFound` or `NodeNotTargeted`. Seen in the 1.36 and 1.37 legs of PR #94: the run of a 200 KiB NodeTest created a few hundred milliseconds after it ended `Error`/`TestNotFound`. Fixed: a miss is confirmed with a read from the API server (`APIReader`); the run is refused only when the API server says NotFound too | (`internal/controller/checkrun_controller.go` `getConfirmed`, `APIReader`; `checkrun_cache_miss_test.go`; `test/integration/cache_miss_test.go`) |
| NHE-63 | MEDIUM | `nodehealth_controller.go` | FIXED (#102, PR #101, merged as `aadc63e`) before PR #101 `testToNodes` read only the new object of an update and `stateOnNode` read `status.nodes[]`, so a node the test stopped targeting was woken by nothing: stale check, stale engine taint and label until something else touched the node. Closed by the fix of NHE-52: `nodeTestEvents.Update` wakes the nodes the old and the new object list whenever the generation moved or the shape of the status list changed, and the derivation reads `engine.Targets` on the spec | (`nodehealth_watches.go`; `TestNodeHealthOfANodeTheTestStopsTargeting`) |
| NHE-64 | MEDIUM | `execute` | FIXED (#103, PR #131, merged as `3e1f272`) `execute` returned before the deadline checks for a Pod that carried a deletion timestamp, and the reconcile came back every 2 s: a Pod stuck Terminating (a drain of a node whose kubelet is gone; the Pod tolerates every taint, nothing evicts it) kept its run `Running` and its slot for good, and ten such nodes held the whole global budget. Fixed: the deadline outranks the wait (`TimedOut`/`DeadlineExceeded` once `timeout + podGrace` passed); inside the deadline the Pod is waited for as before; `PodStuck` and the fatal waiting reasons do not apply to a Pod that is being deleted | (`internal/controller/checkrun_controller.go` `execute`; `checkrun_terminating_test.go` `TestCheckRunWhosePodIsStuckTerminating`) |
| NHE-65 | MEDIUM | `collect`, `reconcile` | FIXED (#104, PR #130, merged as `785e72f`) a failed read of the logs inside the grace returned the error, which sent the key through the exponential backoff of the work queue (5 ms, doubling, up to 1000 s) instead of the 2 s tick: with the defaults the run ended 16 s to 82 s after `timeoutSeconds + 30 s`, holding a slot all the time. Fixed: inside the grace the read is a poll (the sentinel `errLogsNotReady` becomes `RequeueAfter: watchInterval` and no error); the proof drives the reconciler through `workqueue.DefaultTypedControllerRateLimiter` over a simulated clock | (`internal/controller/checkrun_controller.go` `errLogsNotReady`, `collect`, the mapping in `reconcile`; `checkrun_logs_test.go` `TestCheckRunPollsTheLogsOfAFinishedPod`) |
| NHE-66 | LOW | .github/workflows/dependencies.yml | FIXED (#105, PR #132, merged as `9ca8b81`) the step capped the two logs separately at 60,000 bytes, so the issue body reached about 120 KB against the 65,536 characters GitHub allows: `gh issue create` failed, the step had `continue-on-error`, and the scheduled run stayed green with no report. Fixed: `hack/dependency-report.sh` builds the body under one budget of 65,000 bytes, a guard fails loudly, the issue step loses `continue-on-error`, and a unit test runs the script with a mock `gh` | (`hack/dependency-report.sh`; `cmd/dependency_report_test.go` with a mock `gh`; `.github/workflows/dependencies.yml`) |
| NHE-67 | LOW | `reconcile`, `createRuns` | FIXED (#106, PR #133, merged as `c6f6d48`) `reconcile` listed the runs once and handed the slice to both `createRuns` calls, so a trigger that met a due slot did not see the runs of the slot: two Pending runs per node under `Forbid` for a NodeTest created with the annotation. Fixed: `createRuns` returns what it created and `reconcile` appends it before the trigger is judged; the policy applies to the trigger against the run of the slot | (`internal/controller/nodetest_controller.go` `createRuns`; `nodetest_trigger_slot_test.go`) |
| NHE-68 | LOW | `refreshActive`, `finish`, `collect` | FIXED (#107, PR #129, merged as `56c5e14`) `check_runs_active` was published at the start of a pass and in `finish` right after its own status write, while the cache still listed the run as active (T8), and `collect` ignored the cooldown: after the last run of a cluster that went idle the gauge kept `Running 1` for good. Fixed: the final reconcile of a run refreshes the gauge and comes back every 2 s while the cache still lists the run; `finish` no longer refreshes; the proof is a client that lags | (`internal/controller/checkrun_controller.go` `refreshActive`, the final branch of `reconcile`; `checkrun_active_gauge_test.go`, with a client whose `List` lags behind the writes) |
| NHE-69 | MEDIUM | CI, generated files | FIXED (#108, PR #134, merged as `5c4d680`) nothing in CI compared the generated files with their markers: a CRD, `role.yaml`, deepcopy or a copy under `charts/` could drift through every required check. Fixed: `hack/verify-generated.sh` and `make verify-generated`, a job `Generated files` in `lint.yml`, and a unit test that the ClusterRole of the chart mirrors `role.yaml`; the check becomes required | (`hack/verify-generated.sh`; `make verify-generated`; the job `Generated files` of `.github/workflows/lint.yml`; `cmd/generated_test.go` `TestChartClusterRoleMirrorsRoleYaml`) |
| NHE-70 | LOW | `nodeStates`, `adoptFinal` | FIXED (#109, PR #143, merged as `de40aef`) a run refused at dispatch with `TestNotFound` stayed ownerless, and a NodeTest created later under the same name took it as history (`Error` on the node, `summary.error` 1); `adoptFinal` even made that test its owner on the next reconcile of the run. Fixed: a run that ended `TestNotFound` is the history of no NodeTest (`runViewOf` returns false for it) and `adoptFinal` leaves it alone | (`internal/controller/runview.go` `runViewOf`; `checkrun_controller.go` `adoptFinal`; `internal/controller/orphan_run_test.go`; `test/integration/orphan_run_test.go` `TestANodeTestCreatedLaterDoesNotInheritAnOrphanRun`) |
| NHE-71 | MEDIUM | `engine.TrimNodeStates` | FIXED (#114, PR #152, merged as `6fcd2ce`) `status.nodes[]` was capped by count only, and the comment put a worst-case entry at 3.5 KiB where it is about 19 KB (a 512-byte summary and 128 metric names of 128 bytes): about 80 metric-heavy targets passed 1.5 MiB and the status froze again, the failure NHE-51 closed. Fixed: `engine.MaxStatusNodesBytes` (1 MiB) inside `TrimNodeStates`, failing first, the first entry always kept, what it leaves out counted by `nodesOmitted` | (`internal/engine/nodestate.go` `MaxStatusNodesBytes`, `TrimNodeStates`; `status_bytes_test.go`; `internal/controller/nodetest_status_bytes_test.go`) |
| NHE-72 | MEDIUM | `nodehealth_controller.go` | FIXED (#115, PR #153, merged as `1d31897`) `NodeHealth.status.checks[]` had no cap: about a thousand checks, or a few dozen metric-heavy ones, passed 1.5 MiB, and the health, the counters, the events and `node_health` of the node froze while the taints kept moving, because the plan runs before the write. Fixed: `engine.MaxStatusChecks` (1000) and the byte budget through `engine.TrimCheckStates`, failing checks first; `checksListed` and `checksOmitted` say what was left out; the summary and the plan come from the full set | (`internal/engine/nodestate.go` `MaxStatusChecks`, `TrimCheckStates`; `check_states_test.go`; `internal/controller/nodehealth_controller.go`; `nodehealth_checks_cap_test.go`; the status fields `checksListed` and `checksOmitted`) |
| NHE-73 | LOW | `README.md`, `.custom-gcl.yml` | FIXED (#116, PR #146, merged as `ada0622`) the README counted eight metrics, asked for Kubernetes 1.25+, described the e2e flow before T27 and said that `SKIP_BUILD=true` turned off the deploy; a scenario comment said the manager tolerates no taint; `.custom-gcl.yml` pinned `logcheck` at `latest`; the audit of the architect found the `InvalidParams` row behind #78 and a stale comment in a test. Fixed: one pull request over the README, the comment and the pin (`v0.11.0`), plus `TestReadmeListsEveryEngineMetric`; `AGENTS.md` is edited by the architect in this pass | (`README.md`, `.custom-gcl.yml` (logcheck pinned at v0.11.0), two comments; `cmd/readme_metrics_test.go` `TestReadmeListsEveryEngineMetric`) |
| NHE-74 | LOW | `pkg/sdk.checkValue` | FIXED (#117, PR #141, merged as `9edd157`) `checkValue` had no case for a map, so a wrong-case key inside a struct value of a map (`{"groups":{"a":{"maxtaints":5}}}`) passed silently, exactly where `encoding/json` matches case-insensitively (T6). Fixed: the values of a map are checked when their type is a struct, a slice, an array or a map; the keys stay data | (`pkg/sdk/sdk.go` `checkValue`, the `reflect.Map` case; `pkg/sdk/regressions_test.go`; `docs/plugin-contract.md` §8) |
| NHE-75 | LOW | `nodetest_controller.go` events | FIXED (#118, PR #148, merged as `1289b16`) `Triggered` and the transition events were recorded before the status write that made them durable: a conflict on that write repeated them, and a write that kept failing repeated them on every attempt. Fixed: the events are computed as today and recorded after the write succeeded, or when no write was needed | (`internal/controller/nodetest_controller.go` `transitionsOf`, `record`, the call after the status write; `internal/controller/nodetest_events_test.go`) |
| NHE-76 | MEDIUM | `nodehealth_controller.go` plan | FIXED (#121, PR #149, merged as `3dba2b1`) the action plan was built in the order the informer cache returned the NodeTests, which changes between reconciles, and `NodePlan.AddAction` keeps the first action per key: two failing tests that shared a taint key (default values) or a label key (different values) flapped the value on the Node and, through the fingerprint, woke every NodeTest each time (T18). Fixed: the list is sorted by namespace and name before the loop; the lexically first `namespace/name` wins a shared key | (`internal/controller/nodehealth_controller.go` `reconcile`, the sort after the `List`; `nodehealth_plan_order_test.go` `TestNodeHealthPlanFollowsTheNamespaceAndNameOfTheTests`) |
| NHE-77 | LOW | `plugin_controller.go`, `nodehealth_controller.go` | FIXED (#122, PR #139, merged as `edfc34a`) `PluginUpdated` (two image names of up to 512 bytes) and `InvalidAction` were recorded without `truncateUTF8`, against the 1024-byte contract of §8.2. Fixed: both go through `truncateUTF8(msg, 1000)` | (`internal/controller/plugin_controller.go` `reconcile`; `internal/controller/nodehealth_controller.go`, the `InvalidAction` loop; `internal/controller/event_limits_test.go`) |
| NHE-78 | LOW | `setConditions` | FIXED (#123, PR #145, merged as `596a287`) `setConditions` built `declared` from every output of the Plugin whatever its `kind`, so an expectation on an output declared as `detail` was `Expectations=True`/`MetricsDeclared`, and every run then ended `MetricMissing`. Fixed: only an output whose kind is empty or `metric` counts; a detail is named in the message | (`internal/controller/nodetest_controller.go` `setConditions`; `nodetest_expectations_test.go`) |
| NHE-79 | MEDIUM | `SetControllerReference` (three sites) | FIXED (#124, PR #140, merged as `7e4a3ab`) `SetControllerReference` set `blockOwnerDeletion: true` and the role grants nothing on `finalizers`: under `OwnerReferencesPermissionEnforcement`, which OpenShift turns on by default, every owned CheckRun and every plugin Pod was `Forbidden`. Fixed: `WithBlockOwnerDeletion(false)` on the three sites through one helper; the engine has no finalizer and never deletes in the foreground | (`internal/controller/checkrun_controller.go` `setControllerOwner`, used at the three sites; `owner_references_test.go`) |
| NHE-80 | LOW | `engine.SettingsOf`, `spec.trigger` | FIXED (#125, PR #151, merged as `c94ca66`) the defaults of `concurrencyPolicy` (`Forbid`) and `trigger` (`Manual`) lived in the CRD markers only: without defaulting an empty policy ran as `Allow`, and an empty trigger was skipped by `refuseUntargeted`, refused by `refuseNotEngineMade` and labelled empty. Fixed: `Settings.Concurrency` and `engine.TriggerOf` carry the defaults in Go (invariant 10) | (`internal/engine/pod.go` `SettingsOf`; `internal/engine/trigger.go` `TriggerOf`; `internal/controller/enum_defaults_test.go`, `internal/engine/defaults_test.go`) |
| NHE-81 | LOW | `Makefile` `install`, `uninstall` | FIXED (#126, PR #147, merged as `5402345`) `make install` and `make uninstall` ran `kustomize build config/crd` with `2>/dev/null || true`: a build that failed printed "No CRDs to install; skipping." and exited 0. Fixed: the error goes through; `TestMakeInstallFailsWhenTheCRDBuildFails` runs the recipes with stubs | (`Makefile` `install`, `uninstall`; `cmd/makefile_test.go` `TestMakeInstallFailsWhenTheCRDBuildFails`) |
| NHE-82 | MEDIUM | `engine.ParseSchedule` | FIXED (#127, PR #138, merged as `8bc6ce2`) `engine.ParseSchedule` handed the spec to `cron.ParseStandard`, and robfig/cron v3.0.1 slices `spec[eq+1:-1]` for a `TZ=` or `CRON_TZ=` prefix without a space: `CRON_TZ=Europe/Moscow` panicked the reconcile of the NodeTest on every retry, with no condition and no status (T10: recovered, retried forever). Fixed: the prefix is checked before the library is called, and a deferred recover turns any panic of the parser into an error | (`internal/engine/schedule.go` `checkTimezonePrefix`, `parseWith`; `schedule_prefix_test.go`; `nodetest_schedule_panic_test.go`) |
| NHE-83 | LOW | the `nodehealth.io/trigger` nonce | FIXED (#128, PR #154, merged as `fc5369f`) the trigger nonce had no size cap: a 200 KiB value went into `status.lastTrigger` and into the annotation of every CheckRun the trigger made. Fixed: `engine.MaxTriggerNonceBytes` is 128; a longer nonce is refused with `Ready=False`/`InvalidTrigger` and a `TriggerRejected` event, and is never the shape of an engine-made run | (`internal/engine/names.go` `MaxTriggerNonceBytes`, `NameOfEngineRun`; `internal/controller/nodetest_controller.go` `triggerErr`, `ReasonInvalidTrigger`, the `TriggerRejected` event; `checkrun_controller.go` `refuseNotEngineMade`; `nodetest_trigger_nonce_test.go`) |
| NHE-84 | MEDIUM | `CheckRunReconciler.execute` | FIXED (#137, PR #150, merged as `ddaf468`) `execute` read the NodeTest and the Plugin of a `Running` run from the informer cache alone and finished the run as `TestNotFound` or `PluginNotFound` on a miss, widest on the path #100 made: the dispatch confirmed the object with the API server, made the run `Running`, and the same pass read it again before the cache had it. Fixed: both reads go through `getConfirmed`; only a NotFound of the cache and of the API server ends the run, an error of the confirming read is returned and the run stays `Running`; a nil `APIReader` keeps the old behavior | (`internal/controller/checkrun_controller.go` `execute`; `checkrun_cache_miss_test.go` `TestExecuteConfirmsAMissOfTheCacheWithTheAPIServer`; `docs/architecture.md` §3.4) |
| NHE-85 | LOW | `test/integration`, `TestMain` | FIXED (#144, PR #155, merged as `18fc78e`) a killed run of the suite (a timeout, a cancelled job) left the 999 fake Nodes of `TestNodeHealthOfANodeTheStatusLeavesOut` behind, and the next run against the same cluster failed on them (`TestManualRunTargetsOnly`, 2026-12-20); CI creates a fresh cluster per run and never sees it. Fixed: `removeStaleScenarioNodes` in `TestMain` deletes every Node that carries the label `nhe.io/scenario` before the first scenario, waits until they are gone and logs the count | (`test/integration/helpers_test.go` `scenarioLabel`, `removeStaleScenarioNodes`, the call in `TestMain`; `test/integration/stale_state_test.go` `TestSuiteRemovesStaleScenarioNodes`) |
| NHE-86 | LOW | `PluginReconciler.reconcile` | FIXED (#156, PR #158, merged as `36ada0d`) `PluginUpdated` was recorded before the status write that carries the new image, so a write that failed (a conflict, an error) repeated the event on every attempt: the last member of the class #118 closed in the NodeTest controller. Fixed: the message is still built at the comparison of the images, and the `Eventf` stands after the update succeeded or where no write was needed | (`internal/controller/plugin_controller.go` `reconcile`; `plugin_events_test.go` `TestPluginUpdatedWaitsForTheStatusWrite`; `docs/architecture.md`, the steps of the Plugin controller) |
| NHE-87 | LOW | comments and documents | FIXED (#157, PR #159, merged as `b6d67a1`) six places still described the code as it was before the fixes of that day (a comment that made `hack/verify-generated.sh` compare a file it never reads, the `APIReader` comment without the executor, a parenthetical about an exit code `run.go` no longer gives, the `status.active` comment of `TestNodeTestConcurrencyPolicy`, two names of `emitTransitions`), and the constants table of `docs/architecture.md` §8 lacked `MaxParamsBytes`, `MaxStatusNodes` and `MaxStatusNodesBytes`. Fixed: the six texts, the rows, and one test that keeps the table honest | (`cmd/architecture_test.go` `TestArchitectureConstantsTableNamesEveryEngineLimit`; `docs/architecture.md` §8) |

## 11. Environment facts (2026-12-20)

Re-read on 2026-12-20 by reading files only. What is marked "carried over" comes from
2026-12-19 and was not re-checked, because a read-only revision may not run the tools.

- WSL Ubuntu 24.04.5 LTS (carried over); Go 1.27.5 (`/usr/local/go/VERSION`); `go.mod`
  says `go 1.26.0` (the minimum for plugin authors) and `toolchain go1.27.5`, which
  `actions/setup-go` installs (T32); `CGO_ENABLED=1` by default and
  `GOPATH=/home/danil/go` (carried over).
- The WSL VM has 14 cores and 7 GB of memory: `nhe` plus **one** throwaway kind cluster of three nodes is the limit (T29; three clusters at once killed the ZCode runtime on 2026-12-20), a parallel build is fine. A second cluster also needs `fs.inotify.max_user_instances` raised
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
  `golangci-lint` v2.16.0 (custom build with `logcheck`, the module `sigs.k8s.io/logtools`
  pinned at v0.11.0 in `.custom-gcl.yml` and raised on purpose, #116; an older
  `golangci-lint-v2.13.1` binary is still there). `kubectl` and `kind` are on PATH.
- Images: `nodehealth-engine/manager:dev`, `nodehealth-engine/plugin-taints:dev`,
  `nodehealth-engine/plugin-params:dev`, `busybox:1.36` (the two plugins and busybox are run by
  the integration suite). All four must be in every kind node (T2); `make kind-load` pulls and
  loads all four (`PARAMS_PLUGIN_IMG` is the variable of the third).
- Integration suite: namespace `nhe-it`, manager in `node-health-engine-system`
  (`deploy/node-health-engine-controller-manager`), ServiceAccount `plugin-taints`
  with ClusterRole `nhe-it-plugin-taints` (`get` on nodes), created and removed by
  `TestMain`. Default wait timeout 90 s, poll interval 500 ms. `hack/e2e.sh` sets
  `HELM_CHART_DIR` when `helm` is on the host, which switches the Helm scenario on; a
  scenario of its own is run with `-run` under the lock (§7). The suite is the only
  proof of the cluster that counts (§8.1).
- Manager defaults (`cmd/main.go`; every flag is registered by `parseFlags`, which
  returns a `managerFlags`): `--max-concurrent-runs=20`,
  `--max-concurrent-per-node=2`, `--pod-start-timeout=30s`, `--keep-failed-pods=false`,
  `--nodetest-concurrency=4`, `--checkrun-concurrency=8`, `--nodehealth-concurrency=4`,
  `--metrics-bind-address=0` (off; the Kustomize manifests and the chart enable it),
  `--metrics-secure=true`, `--health-probe-bind-address=:8081`,
  `--pprof-bind-address=""` (off), `--leader-elect=false` (on in the Kustomize
  manifests and in the chart), `--manual-runs-targets-only=false`, `--zap-devel=false`
  (production logging: JSON at Info, stack traces from Error; until #55 every
  deployment logged at debug level, NHE-45). The Kustomize manifests pass
  `--leader-elect`, `--health-probe-bind-address=:8081`, the two limits and
  `--zap-time-encoding=rfc3339` (`config/manager/manager.yaml`). The chart renders
  every flag from `values.yaml` as `--flag=value` (booleans included: T34), and
  `TestChartRendersEveryManagerFlag` (`cmd/main_test.go`) fails when a flag has no
  value; the two without one, `--zap-encoder` and `--zap-stacktrace-level`, go
  through `extraArgs` (NHE-46). `hack/e2e.sh` patches `--zap-devel` onto the
  Deployment of the suite, so a failed run has debug logs.
- Repository: `github.com/0xmajor0x/0xPulse` (public), default branch `main`, project
  name 0xPulse (T16). It is a SHA-256 repository (T25): object ids have 64 hex
  characters. Worktrees of the workers live under `/home/danil/projects/nhe-wt/`
  (§9); the local directory keeps the old name until the owner renames it.
- Manager Pod: tolerations `node.kubernetes.io/not-ready` and `unreachable` with
  `tolerationSeconds: 300`, then a keyless `Exists`/`NoExecute` (NHE-29, T19), both in
  the Kustomize manifests and as the chart default; `LeaderElectionReleaseOnCancel` is
  on and `GracefulShutdownTimeout` is 0 (NHE-32, fixed); `terminationGracePeriodSeconds: 15`
  in both places, which the unit tests of `cmd` pin against the release budget (the
  renew deadline of 10 s plus 5 s, NHE-37).
- CI (`.github/workflows`): nine checks on a pull request — `golangci-lint`, `Helm chart`,
  `Shellcheck`, `Unit tests` and `Generated files` (`hack/verify-generated.sh`, NHE-69), one
  `Run on kind (<minor>)` per minor of `hack/k8s-versions.txt` (`1.36`, `1.37`, `1.38` on
  2026-12-20), and `Read the supported minors`, which only reports (NHE-50); eight are
  required on `main` (`strict: false`, so a pull request may be behind `main`). `Generated
  files` was added to the required list on 2026-12-20, after the pull requests opened before
  it were merged: a run that started before the job existed cannot report it, and the
  protection would have blocked them (T37). `lint.yml` builds the lint tool with `make
  golangci-lint`, runs `make lint-config` and `make lint`, fails when a `*.sh` known to git
  is not stored as `100755` (#44), runs `make verify-generated` in the job `Generated files`
  (NHE-69), runs `shellcheck hack/*.sh` in the job `Shellcheck` (NHE-39, T39) and lints the
  chart with `helm lint charts/node-health-engine`; `test.yml` runs `go test -race -count=1
  ./...` directly (no `go mod tidy`, no `make test`; the integration suite stays out through
  its build tag) and then the step "Vulnerable functions" (`govulncheck ./...`, installed
  with `GOBIN` outside the module, NHE-40); `test-e2e.yml` reads the minors in a first job,
  installs kind v0.33.0 and runs `make e2e KIND_NODE_IMAGE=<image of the minor>` once per
  minor (NHE-10, NHE-48), exporting `kind-logs-<minor>` on failure. Two workflows run on a
  schedule and by hand: `k8s-matrix-drift.yml` (daily; one issue when the list falls behind
  upstream or an image of it does not resolve) and `dependencies.yml` (daily; one issue,
  `Dependency report: vulnerabilities or drift`, that closes itself when both checks are
  clean). `dependabot.yml` opens dependency pull requests weekly on Monday (gomod and
  github-actions, label `dependencies`, prefix `chore(deps)`, the action updates grouped
  into one pull request); the first batch came within minutes of the merge, and the three
  that bumped one Kubernetes library each could not compile (#71). Since `1d0c31f` the
  minors and majors of `k8s.io/*` and of controller-runtime are ignored, and only patches
  arrive: merge them one at a time (`--squash --delete-branch`), and when the next one
  conflicts in `go.mod` or `go.sum` comment `@dependabot rebase` on it (NHE-49). The
  workflows run on `pull_request` and on `push` to `main` only (issue #16). A push to the
  base branch or a retarget does not re-run the checks of a pull request; a rebase and push
  of its head branch does; and a pull request that conflicts with its base gets no checks at
  all, because GitHub runs the workflow on the merge commit. Actions are pinned to commit
  hashes with the version in a comment; Dependabot bumps them (#65).
- Kubernetes support matrix: `hack/k8s-versions.txt` holds one line per supported
  minor (`<minor> <kind node image>`, oldest first); the rule is the three most
  recent minors upstream maintains (version skew policy; stable is resolved from
  `https://dl.k8s.io/release/stable.txt`). `hack/k8s-versions.sh image <minor>`
  prints the image and fails for a minor that is not listed;
  `hack/k8s-versions.sh minors` prints the minors. Locally
  `make e2e KIND_NODE_IMAGE=$(./hack/k8s-versions.sh image 1.36)` picks one
  (`kind create cluster --image`), and `hack/e2e.sh` logs
  `==> Kubernetes <gitVersion> on cluster <name>` before the suite (read with
  `awk`; nothing under `hack/` depends on `jq`). `kindest/node` has no image for
  1.38: the file lists `gcr.io/k8s-staging-kind/node:v1.38.0`, the staging image
  kind `main` declares as its default since commit
  `e0225587c286c597798d06d9603b54597f07cc84`; every CI leg runs the release kind
  v0.33.0, which created a Ready three-node cluster from it (server `v1.38.0`),
  so no kind built from `main` is needed until a kind release ships a
  `kindest/node` image for 1.38. `k8s-matrix-drift.yml` (daily, 03:17 UTC)
  compares the file with the minors derived from `stable.txt` and runs
  `docker manifest inspect` on every image; on drift it opens or updates the
  issue `Kubernetes support matrix is behind upstream`, naming every missing
  image with its minor, and never fails. The three legs are required checks of
  `main` (set on 2026-12-20).
