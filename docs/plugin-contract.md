# The node-health-engine plugin contract

A specification of how the engine launches a plugin and what it expects back. A plugin can be any container - a Go binary on `pkg/sdk`, a shell script in `busybox`, Python: the language does not matter, the protocol does. How to connect a plugin to the engine is described in the [README](../README.md), the engine internals in [architecture.md](architecture.md).

- [1. How the engine launches a plugin](#1-how-the-engine-launches-a-plugin)
- [2. Transport: environment variables](#2-transport-environment-variables)
- [3. The Input schema](#3-the-input-schema)
- [4. The Result schema](#4-the-result-schema)
- [5. stdout, stderr and the exit code](#5-stdout-stderr-and-the-exit-code)
- [6. Deadline and timeout](#6-deadline-and-timeout)
- [7. The plugin Pod: security, resources, RBAC](#7-the-plugin-pod-security-resources-rbac)
- [8. Parameters and DecodeParams](#8-parameters-and-decodeparams)
- [9. The Go SDK reference](#9-the-go-sdk-reference)
- [10. A shell plugin](#10-a-shell-plugin)
- [11. Local testing](#11-local-testing)
- [12. Plugin author's checklist](#12-plugin-authors-checklist)

## 1. How the engine launches a plugin

1. When a `CheckRun` is dispatched (phase `Running`), the engine creates a Pod named `nhe-<CheckRun uid>` in the namespace of the test, pinned to the node under test (`spec.nodeName`), with a single container `plugin` built from `Plugin.spec.pod`.
2. The Pod gets `restartPolicy: Never` and `activeDeadlineSeconds` equal to the `timeoutSeconds` of the test (at least 1 second).
3. Environment variables are passed into the container (section 2). The engine uses neither stdin nor command-line arguments: `command` and `args` are taken from the `Plugin` and are static.
4. The engine watches the Pod, and once the container has finished it reads the log (up to 1 MiB), finds the result in it (section 5) and evaluates the run.
5. The Pod is deleted (except for unsuccessful runs when `--keep-failed-pods` is set), and `phase`, `reason`, `message`, `result`, `expectations`, `exitCode` and the output tail `log` go into `CheckRun.status`.

```text
engine -- NHE_INPUT, NHE_NODE, NHE_RUN, NHE_TEST, NHE_PLUGIN, NHE_TRIGGER --> plugin container
                                                                               | check
engine <-- exit 0 + one JSON line of Result on stdout; logs -- to stderr ----|
   |
   +--> Succeeded | Failed   Result accepted, expect evaluated
   +--> Error                  exit != 0, no result, Pod did not start, ...
   +--> TimedOut               did not fit into timeoutSeconds
```

The plugin **only reports**. The decision whether a result is acceptable is made by the `NodeTest`: by the `expect` expectations on the metrics or - inside the plugin itself - through `status: Fail`.

## 2. Transport: environment variables

| Variable | Value | Example |
|---|---|---|
| `NHE_INPUT` | JSON object `Input` (section 3) - the entire input of the plugin | see section 3 |
| `NHE_NODE` | Name of the node under test | `nhe-worker` |
| `NHE_RUN` | Name of the `CheckRun` | `taints.nhe-worker.1797703200` |
| `NHE_TEST` | Name of the `NodeTest` | `taints` |
| `NHE_PLUGIN` | Name of the `Plugin` | `taints` |
| `NHE_TRIGGER` | How the run was created: `Schedule`, `Trigger` or `Manual` | `Schedule` |

Rules:

- `NHE_INPUT` is the main channel; the separate variables are a convenience for shell plugins.
- The engine adds the `NHE_*` variables **last**, and they cannot be overridden from `Plugin.spec.pod.env`: with variables of the same name kubelet applies the last one.
- Additional variables from `spec.pod.env` (up to 64) are available to the plugin as is; secrets come through `valueFrom`.
- The engine writes nothing to stdin. `sdk.ReadInput` does not read stdin either.

## 3. The Input schema

| Field | Type | Always | Description |
|---|---|---|---|
| `apiVersion` | string | yes | Contract version; currently `nodehealth.io/v1alpha1` (the constant `sdk.APIVersion`). |
| `run` | object | yes | Which run is being executed. |
| `run.name` | string | yes | Name of the `CheckRun`. |
| `run.namespace` | string | yes | Namespace of the `CheckRun` - the same as the namespace of the `NodeTest` and the Pod. |
| `run.uid` | string | yes in a Pod | UID of the `CheckRun`; absent only in a local run without `NHE_INPUT`. |
| `run.test` | string | yes | Name of the `NodeTest`. |
| `run.plugin` | string | yes | Name of the `Plugin`. |
| `run.trigger` | string | yes in a Pod | `Schedule`, `Trigger` or `Manual`. |
| `node` | string | yes | Name of the node under test. |
| `deadline` | string, RFC 3339 | yes in a Pod | The Pod deadline as a guideline (`activeDeadlineSeconds`): Pod creation time plus `timeoutSeconds` (section 6). Absent in a local run without `NHE_INPUT`. |
| `params` | object | no | `spec.params` of the `NodeTest` as the API server serves it, digits included; absent when there are no parameters. |

An example `NHE_INPUT` (expanded for readability; in the variable it is one line):

```json
{
  "apiVersion": "nodehealth.io/v1alpha1",
  "run": {
    "name": "taints.nhe-worker.1797703200",
    "namespace": "node-health",
    "uid": "6d0f4c1a-0000-4000-8000-000000000000",
    "test": "taints",
    "plugin": "taints",
    "trigger": "Schedule"
  },
  "node": "nhe-worker",
  "deadline": "2026-12-19T18:01:00Z",
  "params": {
    "ignoreKeys": ["node-role.kubernetes.io/control-plane"]
  }
}
```

The SDK ignores unknown `Input` fields but refuses an `apiVersion` other than `sdk.APIVersion`: a plugin built for this contract fails loudly (exit 2) on an input written for another one.

## 4. The Result schema

| Field | Type | Required | Constraints | Where it ends up |
|---|---|---|---|---|
| `status` | `"Pass"` or `"Fail"` | yes | Case matters; other values are not accepted | `CheckRun.status.result.status`; sets the verdict together with `expect` |
| `summary` | string | no | One line, for humans; cut to 512 bytes | `result.summary`: the `Summary` column of `kubectl get nhrun`, `NodeTest.status.nodes[].summary`, `NodeHealth.status.checks[].summary`, Events text |
| `metrics` | object: name -> number | no | No more than 128 keys; a name is at most 128 characters long; values are JSON numbers (not strings) | `result.metrics`: take part in `expect`, exported as `node_health_engine_plugin_metric` |
| `details` | array | no | One entry per finding; the first 32 are kept, every text field is cut at 256 bytes | `result.details` |
| `details[].name` | string | yes by the contract (the engine does not check that it is present) | Identifier of the finding: taint key, path, device name | `result.details[].name` |
| `details[].value` | string | no | Observed value | `result.details[].value` |
| `details[].severity` | string | no | SDK convention: `info` (or empty), `warning`, `error` | `result.details[].severity` |
| `details[].message` | string | no | Explanation | `result.details[].message` |

An example (as one line on stdout):

```json
{
  "status": "Pass",
  "summary": "node nhe-worker has 0 taint(s)",
  "metrics": {
    "taints": 0,
    "taints_no_execute": 0,
    "taints_no_schedule": 0,
    "taints_prefer_no_schedule": 0,
    "taints_total": 1
  },
  "details": []
}
```

A result with `status: Fail` is a **normal completion** (exit code 0): the plugin ran and reports a problem. `Error` is when the plugin could not run.

## 5. stdout, stderr and the exit code

**Output rules.**

1. The result is **one line** of JSON that starts with `{` and has a `status` field equal to `Pass` or `Fail`. Multi-line (pretty-printed) JSON is not recognized: the engine checks the lines one by one.
2. The engine takes the **last** such line in the output, so a banner or diagnostic lines before the result are allowed.
3. kubelet merges the stdout and stderr of the container into one log, and it is this log that the engine reads. Therefore write your logs to stderr and make sure that nothing similar to a result appears after the result line: a JSON object with `status: Pass`/`Fail` printed later will be accepted instead of the real result.
4. Up to 1 MiB of output is read; the last 4096 bytes are stored in `CheckRun.status.log` of an unsuccessful run - they are what you use to debug `InvalidOutput` and `PluginExited`.

**Exit codes.**

| What happened | Phase | Reason |
|---|---|---|
| Exit code 0, result found, `status: Pass`, all `expect` met | `Succeeded` | - |
| Exit code 0, result found, `status: Fail` | `Failed` | `CheckFailed` |
| Exit code 0, result found, `Pass`, at least one `expect` violated | `Failed` | `ExpectationViolated` |
| Exit code 0, result found, `Pass`, an `expect` names a metric missing from the result | `Error` | `MetricMissing` |
| Exit code 0, but there is no result line; more than 128 metrics; a metric name longer than 128 characters | `Error` | `InvalidOutput` |
| Exit code other than 0 (output containing a result is ignored) | `Error` | `PluginExited` |
| Container killed because of `activeDeadlineSeconds` | `TimedOut` | `DeadlineExceeded` |
| Container killed for exceeding the memory limit | `Error` | `OOMKilled` |
| Pod failed to start or was rejected | `Error` | `PodFailed`, `PodRejected`, `PodStuck`, `PodLost`, `ImagePullBackOff` and others |

In short: **`0` - the result on stdout is accepted (both `Pass` and `Fail`); any other code - `Error`**, whatever was printed.

**Go SDK exit codes.** `sdk.Main` ends the process with code `0` when the result has been printed and with code `2` when the input could not be read, the check returned an error, the result is invalid (`status` is not `Pass`/`Fail`) or the write to stdout failed. (The comment on `Main` in `pkg/sdk/run.go` gives code 1 for a check error, but in fact `Fatalf` exits with code 2; for the engine it makes no difference - only non-zero matters.)

## 6. Deadline and timeout

- The `timeoutSeconds` of the test (1-3600, default 60) sets both the `activeDeadlineSeconds` of the Pod and the `Input.deadline` field (Pod creation time plus the timeout; usually the Pod is created by the same reconcile pass that dispatches the run).
- The engine counts the timeout from the dispatch (`startedTime`), so the time to start the container, including the image pull, is part of the budget. Plan for noticeably less than the timeout.
- `sdk.Main` passes a `ctx` with this deadline to the check function. After the context is cancelled it gives the check 5 more seconds (`deadlineGrace`), then exits with code 2 - but by that time kubelet would already have killed the container, and the run becomes `TimedOut`.
- The engine has a safety net that does not rely on the plugin: if more than `timeoutSeconds + 15s` has passed since the dispatch, the run ends as `TimedOut` / `DeadlineExceeded`.
- Until the container reaches `Running`, a separate limit applies, the manager's `--pod-start-timeout` (default 30 seconds): any longer - `Error` / `PodStuck`.

## 7. The plugin Pod: security, resources, RBAC

The Pod is fully described by `Plugin.spec.pod`; whatever is not set there, the engine fills in itself.

| Aspect | Default (if not set in the `Plugin`) |
|---|---|
| Placement | `spec.nodeName` = the node under test; the scheduler is not involved |
| Restarts | `restartPolicy: Never` |
| Lifetime | `activeDeadlineSeconds` = `timeoutSeconds` |
| Tolerations | `operator: Exists` - the Pod tolerates all taints, so that checks reach even broken nodes |
| Resources | requests `cpu: 10m`, `memory: 16Mi`; limits `cpu: 1`, `memory: 256Mi` (each part only if it is not set in the `Plugin`) |
| Container `securityContext` | `allowPrivilegeEscalation: false`, `capabilities.drop: [ALL]`, `seccompProfile.type: RuntimeDefault` |
| Identity | the ServiceAccount token is **not** mounted unless `serviceAccountName` is set; if it is set, the token is mounted (unless `automountServiceAccountToken` is specified explicitly) |
| Environment variables | `NHE_*` (section 2) |

Important consequences:

- **`securityContext` replaces the default instead of adding to it.** When you set your own, include in it all the hardening you need. And keep the user in mind: the engine does not set `runAsNonRoot`, the image runs as the user that is baked into it (distroless `nonroot` - `65532`, `busybox` - root), while `runAsNonRoot: true` will refuse to start a container that runs as root when the user is not set explicitly. A complete example is `examples/shell-custom-plugin.yaml`.
- **Pod Security Admission applies.** The Pod is created in the namespace of the `NodeTest`, and the PSA of that namespace applies to it as to any other: `hostPath` volumes (for example, `/proc`) are forbidden at the `restricted` level - a namespace at the `baseline` or `privileged` level is needed. A rejected Pod gives `Error` / `PodRejected` with the message from the API server.
- **Node resources.** If the node does not have enough CPU or memory for the requests, the Pod stays `Pending`, and the run ends as `Error` / `PodStuck` when `--pod-start-timeout` expires.
- **RBAC - only what the plugin needs.** For API access, set `serviceAccountName` and create the role and the binding yourself, as minimal as possible. For the `taints` plugin, `get` on `nodes` is enough (`config/samples/rbac-plugin-taints.yaml`); with Helm - `--set taintsPlugin.enabled=true`.
- **The test's own taint.** If the plugin counts taints and the test sets its own taint on the node through `actions.taint`, the key of that action must be excluded in `params.ignoreKeys`, otherwise the node cannot recover (see [README](../README.md#thresholds-and-node-actions)).

Pod labels for debugging (`kubectl get pods -n <namespace> -l ...`):

| Label | Value |
|---|---|
| `nodehealth.io/managed` | `true` |
| `nodehealth.io/check-run` | Name of the `CheckRun` |
| `nodehealth.io/test` | Name of the `NodeTest` |
| `nodehealth.io/node` | Name of the node |
| `nodehealth.io/plugin` | Name of the `Plugin` |
| `nodehealth.io/trigger` | `Schedule` / `Trigger` / `Manual` |
| `app.kubernetes.io/managed-by` | `node-health-engine` |

The label value is set only when it is valid as a label value (at most 63 characters, valid characters). After the run the Pod is deleted; to keep the Pods of unsuccessful runs for investigation, start the manager with `--keep-failed-pods`.

## 8. Parameters and DecodeParams

`NodeTest.spec.params` is an arbitrary JSON object. The engine passes it to `Input.params` as the API server serves it and performs two checks: the parameters must be exactly one JSON object, and no number may lie beyond the range of a `float64` (otherwise the run ends as `Error` / `InvalidParams` right at dispatch). The whole `Input` must also stay within `engine.MaxParamsBytes` (64 KiB) as JSON: one environment string of a Linux process cannot carry more, so a larger params object ends every run of the test as `Error` / `InvalidParams` at dispatch. The schema of the parameters is defined by each plugin itself and declared in the description of the `Plugin`.

`(*sdk.Input).DecodeParams(out)` in Go:

- `out` is a pointer to a struct with json tags; missing parameters leave the default values, so initialize the struct with the defaults before the call.
- Keys are compared **exactly and case-sensitively**: an unknown key is an error wherever it occurs: at the top level, in a nested object, in an array of objects. A typo (`maxtaints` instead of `maxTaints`) leads to an `Error` run, not to a silent default.
- The keys of maps are data: inside a `map[string]T` any key is accepted, while the values of a map are checked when they are structs (slices, arrays, maps and pointers to structs included): since #117, a wrong-case or unknown key inside a map value is an error, reported with the path of the value (`groups[a].maxtaints`); a scalar or interface element type is not opened.
- If there are no parameters (`params` is absent or empty), `DecodeParams` does nothing.
- Numbers keep the digits the API server serves: an integer arrives in an `int`, `int64` or `uint64` field without passing through a `float64`; a fraction goes into a `float64` field. A number that does not fit the field is an error, never a rounded value.
- The API server keeps an integer exactly up to 2^63-1. Beyond that it stores the nearest `float64` and serves its shortest decimal: `18446744073709551615` comes back as `18446744073709552000`. The engine and the SDK pass that on as it is and cannot bring the digits back, so keep integer params within `int64`.
- A number read directly from `Input.Params` is a `json.Number`, no longer a `float64`, so a type assertion to `float64` no longer works. Three lines are enough:
  - `n, ok := in.Params["id"].(json.Number)`
  - `id, err := n.Int64()` - `n.Float64()` for a fraction
  - `if !ok || err != nil { return nil, fmt.Errorf("params.id must be an integer, got %v", in.Params["id"]) }` - a missing parameter, or one that does not fit

In other languages the same rule should be followed by hand: parse `params` from `NHE_INPUT` and fail with a non-zero code on unknown keys.

## 9. The Go SDK reference

Package `github.com/nodehealth-io/node-health-engine/pkg/sdk`. Import: `github.com/nodehealth-io/node-health-engine/pkg/sdk`.

| Element | Signature / value | Purpose |
|---|---|---|
| `Main` | `func Main(check CheckFunc)` | The whole plugin cycle: flags, input, check, printing the result, exit. It does not return. |
| `CheckFunc` | `func(ctx context.Context, in *Input) (*Result, error)` | The type of the check body: returned a `Result` - it will be printed; returned an error - the process exits with code 2. |
| `ReadInput` | `func ReadInput() (*Input, error)` | Parses the flags and `NHE_INPUT`; the flags `--node`, `--params`, `--params-file` override the contents of `NHE_INPUT`. |
| `(*Input).DecodeParams` | `func (in *Input) DecodeParams(out any) error` | Strict decoding of `params` (section 8). |
| `(*Input).JSON` | `func (in *Input) JSON() ([]byte, error)` | `Input` as JSON - the way it arrives in `NHE_INPUT`. |
| `Passf`, `Failf` | `func Passf(format string, args ...any) *Result` | A `Result` with the `status` `Pass` or `Fail` and a formatted `summary`. |
| `(*Result).WithMetrics` | `func (r *Result) WithMetrics(map[string]float64) *Result` | Attach metrics. |
| `(*Result).WithDetails` | `func (r *Result) WithDetails([]Detail) *Result` | Attach findings. |
| `Encode`, `Emit`, `EmitTo` | `func Encode(res *Result) ([]byte, error)`; `func Emit(res *Result) error`; `func EmitTo(w io.Writer, res *Result) error` | The result as one JSON line: as bytes, to stdout, to an arbitrary writer. Needed only without `Main`. |
| `KubernetesClient`, `RESTConfig` | `func KubernetesClient() (kubernetes.Interface, error)`; `func RESTConfig() (*rest.Config, error)` | Kubernetes client: `--kubeconfig`, then the in-cluster config, then the standard kubeconfig locations. |
| `Logf`, `ErrorOutput` | `func Logf(format string, args ...any)`; `func ErrorOutput() io.Writer` | Diagnostics to stderr. |
| `Fatalf` | `func Fatalf(format string, args ...any)` | A message to stderr and exit with code 2. |
| `SetLogger` | `func SetLogger(w io.Writer)` | Replace the logger (for tests); thread-safe. |
| `Status`, `Pass`, `Fail` | `type Status string`; `Pass = "Pass"`; `Fail = "Fail"`; method `Valid()` | Verdicts. |
| `APIVersion` | `"nodehealth.io/v1alpha1"` | Contract version. |
| `EnvInput`, `EnvNode`, `EnvRun`, `EnvTest`, `EnvPlugin`, `EnvTrigger` | `"NHE_INPUT"`, `"NHE_NODE"`, `"NHE_RUN"`, `"NHE_TEST"`, `"NHE_PLUGIN"`, `"NHE_TRIGGER"` | Environment variable names. |
| `TriggerSchedule`, `TriggerByEvent`, `TriggerManual` | `Trigger` (`"Schedule"`, `"Trigger"`, `"Manual"`) | Run types. |
| Types `Input`, `Run`, `Result`, `Detail` | - | The structs from sections 3 and 4. |

The SDK registers four flags in `flag.CommandLine` - they exist for local runs and debugging: `--node`, `--params`, `--params-file`, `--kubeconfig`.

A minimal plugin:

```go
package main

import (
	"context"
	"os"
	"strconv"
	"strings"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

func main() {
	sdk.Main(check)
}

func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	p := struct {
		MinUptimeSeconds float64 `json:"minUptimeSeconds"`
	}{MinUptimeSeconds: 3600} // default values
	if err := in.DecodeParams(&p); err != nil {
		return nil, err // unknown key -> Error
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

`ctx` is already bounded by the deadline from `Input.deadline`; long operations (API requests, network) must respect it. The reference implementation is `plugins/taints`.

## 10. A shell plugin

An ordinary shell script in `busybox` satisfies the contract (`config/samples/plugin-uptime.yaml`, `examples/shell-custom-plugin.yaml`):

```yaml
apiVersion: nodehealth.io/v1alpha1
kind: Plugin
metadata:
  name: uptime
spec:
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

Rules for the shell:

- `set -eu`: a failed command ends the script with a non-zero exit code -> `Error` / `PluginExited`, not silence.
- The result line is a single-line `echo`; escape the quotes in JSON; numbers (for example, `${UPTIME}`) must be valid JSON numbers.
- Diagnostics go to stderr: `echo "..." >&2`; when the check is impossible - `echo "reason" >&2; exit 1`.
- The node name is in `$NHE_NODE`; the other `Input` fields come from parsing `$NHE_INPUT` (for example, with `sed`/`jq`, if the image has it).
- A number in `NHE_INPUT` is text. A tool that parses it as a double loses the digits of an integer above 2^53: with `jq` 1.7, `.params.id` keeps `9007199254740993`, and `.params.id + 0` turns it into `9007199254740992`.
- `hostPath` volumes require a namespace at the `baseline` or `privileged` level (section 7).

## 11. Local testing

### A Go plugin

The SDK registers flags for running outside the cluster:

| Flag | Purpose |
|---|---|
| `--node <name>` | Name of the node under test. Required if `NHE_INPUT` is not set: otherwise `ReadInput` returns the error `no input: NHE_INPUT is not set, pass --node (and optionally --params) for a local run`. |
| `--params '<json>'` | Plugin parameters as a JSON object; they replace `params` from `NHE_INPUT`. |
| `--params-file <file>` | The same from a file (up to 4 MiB); takes priority over `--params`. |
| `--kubeconfig <path>` | Path to the kubeconfig. Without the flag: the in-cluster config when running in a Pod, otherwise the standard kubeconfig locations. |

```sh
# built-in taints plugin against the current kubeconfig context
go run ./plugins/taints --node <node-name> --kubeconfig ~/.kube/config --params '{"maxTaints":1}'

# your own plugin
go run . --node <node-name> --params '{"minUptimeSeconds":60}'
go run . --node <node-name> --params-file params.json

# stdout is one JSON line with the result; exit code 0 when the result is printed
go run . --node <node-name>; echo "exit=$?"
go run . --node <node-name> | jq .      # just format the output
```

Plugins that read the node through hostPath (for example `/host/proc`) exit locally with code `2` - that path does not exist outside a Pod; for debugging, make the path a parameter or read the data through the API, as `plugins/taints` does.

The priority of sources in `ReadInput`: first `NHE_INPUT` (if set), then `--node` replaces `node`, then `--params-file`/`--params` replace `params`. A local run has no `deadline`, so the check is not limited in time by anything.

`NHE_INPUT` can also be set by hand, to run the plugin on a real input copied from a Pod:

```sh
NHE_INPUT='{"apiVersion":"nodehealth.io/v1alpha1","run":{"name":"manual","namespace":"node-health","test":"uptime","plugin":"uptime","trigger":"Manual"},"node":"nhe-worker","params":{"minUptimeSeconds":60}}' \
  go run .
```

### A shell plugin

The script runs in a container, so the simplest way is to run it in the same image (the example from `examples/shell-custom-plugin.yaml`):

```sh
kubectl get plugin node-capacity -n node-health -o jsonpath='{.spec.pod.args[0]}' \
  | docker run --rm -i -e NHE_NODE=worker-1 -v /proc:/host/proc:ro busybox:1.36 sh
```

### In the cluster

A manual `CheckRun` launches the plugin on any node at once, without waiting for the schedule:

```sh
kubectl apply -n node-health -f config/samples/checkrun-manual.yaml
kubectl get nhrun -n node-health taints-once -o yaml      # result, expectations, reason, log
```

When the manager runs with `--keep-failed-pods`, the Pod of an unsuccessful run stays in place: `kubectl logs -n node-health <pod> -c plugin`.

### Self-check table

| Check | Expected |
|---|---|
| The result is one JSON line with `status: Pass` or `Fail` | `Succeeded` or `Failed`, not `InvalidOutput` |
| Exit code 0 with `Fail` | `Failed` / `CheckFailed`, not `Error` |
| An unknown key in `params` | `Error`, with an explanation in `status.log` |
| The check fits into `timeoutSeconds` with a margin for the image pull | no `TimedOut` |
| No more than 128 metrics, names at most 128 characters long | no `InvalidOutput` |
| `Plugin.spec.outputs` lists the metrics that have an `expect` | condition `Expectations` = `True` |
| The Pod passes the Pod Security Admission of the namespace of the test | no `PodRejected` |

## 12. Plugin author's checklist

- [ ] The check reads `NHE_INPUT` (or `NHE_NODE`) and the parameters only from `params`.
- [ ] The result is **one** JSON line in stdout, the **last** one; `status` is exactly `Pass` or `Fail`.
- [ ] All diagnostics go to stderr and do not look like the result line.
- [ ] Exit code `0` for both `Pass` and `Fail`; non-zero only when the check could not run.
- [ ] `metrics` are numbers, at most 128 of them; declared in `Plugin.spec.outputs`.
- [ ] `params` are parsed strictly: an unknown key is an error.
- [ ] The check respects the deadline and fits into `timeoutSeconds`.
- [ ] The container has minimal resources and permissions; `securityContext`, when overridden, is complete.
- [ ] If the plugin needs the API - `serviceAccountName` with a minimal role and `automountServiceAccountToken: true`.
- [ ] If the plugin counts taints and the test sets its own - the key of the action goes into `params.ignoreKeys`.
