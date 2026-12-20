# A Go plugin from zero to its first CheckRun

A walkthrough that takes a health-check plugin written in Go from an empty directory to its first `CheckRun` on a cluster. The plugin it builds is not invented for this document: it is `test/plugins/params`, the reference Go plugin in this repository that `make build-plugins` builds and the integration suite runs. Every snippet below is copied from that plugin or from `plugins/taints`, the built-in taints plugin, and each one says which file it comes from; a snippet shortened so that it stands alone says so in the sentence that introduces it. The Apache-2.0 license header that every Go file of the repository carries (template in `hack/boilerplate.go.txt`) is left out of the snippets here; keep it in your own files.

The protocol behind every step is specified in [plugin-contract.md](plugin-contract.md). This walkthrough links to it instead of repeating it.

- [1. What a plugin is](#1-what-a-plugin-is)
- [2. The check function](#2-the-check-function)
- [3. `main` with `sdk.Main`, `ReadInput` and `DecodeParams`](#3-main-with-sdkmain-readinput-and-decodeparams)
- [4. The params struct](#4-the-params-struct)
- [5. The result: `Passf`, `Failf`, `WithMetrics` and `WithDetails`](#5-the-result-passf-failf-withmetrics-and-withdetails)
- [6. The unit test](#6-the-unit-test)
- [7. The Dockerfile: a static binary on distroless](#7-the-dockerfile-a-static-binary-on-distroless)
- [8. The `Plugin` and `NodeTest` manifests](#8-the-plugin-and-nodetest-manifests)
- [9. Run it by hand](#9-run-it-by-hand)
- [10. Run it through the engine](#10-run-it-through-the-engine)
- [11. The final checklist](#11-the-final-checklist)

The module the walkthrough builds:

```text
nhe-plugin-params/
  go.mod          module of your own; imports the engine from a checkout, see below
  main.go         package main: the params struct, decode, check, main
  main_test.go    the unit tests
  Dockerfile      a static binary on distroless
```

The SDK lives in this repository (`pkg/sdk`), and the module path `github.com/nodehealth-io/node-health-engine` is not published yet, so the plugin's `go.mod` points at a checkout of the repository through a `replace` directive: put the path of your own checkout there. The `go` directive matches the repository's `go.mod`:

```go
module example.com/nhe-plugin-params

go 1.26.0

require github.com/nodehealth-io/node-health-engine v0.0.0

replace github.com/nodehealth-io/node-health-engine => ../node-health-engine
```

## 1. What a plugin is

A plugin is any container whose main process reads a check Input and prints exactly one JSON Result line on stdout. The engine launches the plugin as a Pod on the node under test, hands it the Input through the `NHE_INPUT` environment variable (plus `NHE_NODE`, `NHE_RUN`, `NHE_TEST`, `NHE_PLUGIN`, `NHE_TRIGGER`), and reads the verdict back from the Pod logs: the last stdout line that is a JSON object with `status` `Pass` or `Fail`. Exit code `0` means the line on stdout is the verdict - a `Fail` verdict is a normal answer, not a malfunction; any other exit code means the plugin could not finish, and the run ends as `Error`. Everything that is not the result goes to stderr.

That is the whole contract: the Input is [§3 of plugin-contract.md](plugin-contract.md#3-the-input-schema), the Result is §4, stdout, stderr and the exit code are §5. The Go SDK in `pkg/sdk` implements the protocol, so a Go plugin is a `check` function plus a one-line `main`. The function-by-function reference is [§9 of plugin-contract.md](plugin-contract.md#9-the-go-sdk-reference).

## 2. The check function

The plugin is one file of `package main`. Its header, copied from `test/plugins/params/main.go` without the license block:

```go
// Command params is a plugin for tests, not for users: it reports the numbers
// it received in its params, each with the Go type it was read as, and decides
// nothing. The integration suite reads the report back from the CheckRun and
// so sees whether an integer reaches a plugin Pod with every digit.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)
```

The unit of work is a function that takes the Input and returns a Result or an error. Copied from `test/plugins/params/main.go`:

```go
// check reports every value and nothing else. A value that does not fit its
// field is an error, as in any plugin.
func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	values, err := decode(in)
	if err != nil {
		// A failed run keeps the end of its log: say what came in, so that a
		// rounded number can be told from a missing one.
		sdk.Logf("Params as received: %v", in.Params)
		return nil, err
	}
	parts := make([]string, 0, len(values))
	details := make([]sdk.Detail, 0, len(values))
	for _, v := range values {
		parts = append(parts, v.Name+"="+v.Type+":"+v.Text)
		details = append(details, sdk.Detail{Name: v.Name, Value: v.Text, Message: v.Type})
	}
	return sdk.Passf("%s", strings.Join(parts, " ")).WithDetails(details), nil
}
```

The function takes values and returns values: no I/O of its own, nothing global, easy to call from a test. `ctx` is bounded by the deadline from the Input; the SDK builds it in `sdk.Main`, and [§6 of plugin-contract.md](plugin-contract.md#6-deadline-and-timeout) covers the deadline. A returned `Result` is printed and the run gets the verdict it carries; a returned error is printed to stderr, the process exits `2`, and the engine records the run as `Error` while keeping the last 4096 bytes of the Pod output in `status.log` - which is why the error path above logs the params it received.

This particular check decides nothing: it always reports `Pass` and lets the numbers speak. A check that decides - like the shipped taints plugin - uses the same shape; its Pass/Fail decision is in section 5. A plugin that talks to the API keeps that I/O behind an interface: `plugins/taints/main.go` splits `check` from `checkNode(ctx, clientset, in)` exactly so a fake clientset can be injected in the unit test.

## 3. `main` with `sdk.Main`, `ReadInput` and `DecodeParams`

`main` is one line. Copied from `test/plugins/params/main.go`:

```go
func main() {
	sdk.Main(check)
}
```

`sdk.Main` never returns. It calls `sdk.ReadInput` for the Input - which parses the command line, reads the `NHE_INPUT` environment variable, and lets the flags of section 9 override it - bounds a context by the Input deadline, runs the check, prints the returned Result as one JSON line on stdout and exits `0`. A check error, an invalid result or an Input that could not be read is logged to stderr and the process exits `2`. It also registers the flags `--node`, `--params`, `--params-file` and `--kubeconfig`, which exist for runs outside a cluster.

The Input the check works on comes from `decode`. Copied from `test/plugins/params/main.go` (the `params` struct and the `value` type it uses are in section 4):

```go
// decode reads the params of in the two ways a plugin can: id straight from
// Input.Params, where a number is a json.Number with the digits as they
// arrived, and every field through DecodeParams.
func decode(in *sdk.Input) ([]value, error) {
	literal, ok := in.Params["id"].(json.Number)
	if !ok {
		return nil, fmt.Errorf("params.id: want a number, got %v", in.Params["id"])
	}
	var p params
	if err := in.DecodeParams(&p); err != nil {
		return nil, err
	}
	return []value{
		{Name: "id", Type: typeLiteral, Text: string(literal)},
		{Name: "id", Type: typeInt64, Text: strconv.FormatInt(p.ID, 10)},
		{Name: "max", Type: typeInt64, Text: strconv.FormatInt(p.Max, 10)},
		{Name: "huge", Type: typeUint64, Text: strconv.FormatUint(p.Huge, 10)},
		{Name: "ratio", Type: typeFloat64, Text: strconv.FormatFloat(p.Ratio, 'g', -1, 64)},
		{Name: "nested.id", Type: typeInt64, Text: strconv.FormatInt(p.Nested.ID, 10)},
		{Name: "nested.ratio", Type: typeFloat64, Text: strconv.FormatFloat(p.Nested.Ratio, 'g', -1, 64)},
	}, nil
}
```

`DecodeParams` decodes the params of the NodeTest into a struct the plugin declares. Missing parameters leave the struct at whatever it was initialized with, so initialize defaults before the call. An unknown key is an error wherever it occurs - at the top level, in a nested object, in an array of objects - and keys are matched exactly and case-sensitively: `"maxtaints"` never satisfies a `maxTaints` field. Everything about parameters and numbers is specified in [§8 of plugin-contract.md](plugin-contract.md#8-parameters-and-decodeparams).

## 4. The params struct

Copied from `test/plugins/params/main.go`:

```go
// params are the NodeTest params of the plugin: integers a float64 does not
// hold exactly, a fraction, and both again in a nested object.
type params struct {
	ID     int64   `json:"id"`
	Max    int64   `json:"max"`
	Huge   uint64  `json:"huge"`
	Ratio  float64 `json:"ratio"`
	Nested struct {
		ID    int64   `json:"id"`
		Ratio float64 `json:"ratio"`
	} `json:"nested"`
}
```

`decode` reports each number with the Go type it was read as, through this small type and its constants. Copied from `test/plugins/params/main.go`:

```go
// value is one number the plugin received.
type value struct {
	// Name is the param; "nested.id" for one inside the nested object.
	Name string
	// Type is the Go type the number was read as.
	Type string
	// Text is the number as that type prints it.
	Text string
}

// The Go types the plugin reports a number as.
const (
	typeLiteral = "json.Number"
	typeInt64   = "int64"
	typeUint64  = "uint64"
	typeFloat64 = "float64"
)
```

Two things to know about numbers in `params`:

- In `Input.Params` a number is a `json.Number`: the SDK parses `NHE_INPUT` with `json.Decoder.UseNumber`, so the digits are kept exactly as they arrive, and a type assertion to `float64` no longer works - that is why `decode` asserts `json.Number` for `id`.
- `DecodeParams` moves a number into the field without a detour through `float64`: an integer into an `int64` or `uint64` field with every digit, a fraction into a `float64`. A value that does not fit its field is an error, never a rounded one.

The exactness ends where the params come from: the API server keeps integers exact up to 2^63-1 and stores anything bigger as the nearest `float64`, so `18446744073709551615` written into a NodeTest comes back as `18446744073709552000`. Keep integer params within `int64`. See [§8 of plugin-contract.md](plugin-contract.md#8-parameters-and-decodeparams), from which `test/plugins/params` and its test take their numbers.

## 5. The result: `Passf`, `Failf`, `WithMetrics` and `WithDetails`

`sdk.Passf` and `sdk.Failf` build a `*sdk.Result` with the verdict and a formatted summary; `WithMetrics` and `WithDetails` attach data and return the same result, so the calls chain. The params plugin ends its `check` (section 2) with a passing result and details:

```go
	return sdk.Passf("%s", strings.Join(parts, " ")).WithDetails(details), nil
```

The taints plugin shows both verdicts, metrics, and the decision between them. Copied from `plugins/taints/main.go` (the excerpt leaves out how `metrics` and `details` are built earlier in the file; `p.MaxTaints` is an optional param):

```go
	count := int(metrics["taints"])
	result := sdk.Passf("node %s has %d taint(s)", in.Node, count)
	if p.MaxTaints != nil && count > *p.MaxTaints {
		result = sdk.Failf("node %s has %d taint(s), more than the allowed %d", in.Node, count, *p.MaxTaints)
	}
	return result.WithMetrics(metrics).WithDetails(details), nil
```

- A `Fail` result is still printed with exit code `0`: the run ends `Failed` with reason `CheckFailed`, which feeds the failure threshold of the NodeTest. Only an error means the plugin could not finish.
- `WithMetrics` takes a `map[string]float64`. NodeTest expectations compare these numbers (`expect: - metric: taints, op: Le, value: 0`) and the engine exports them to Prometheus. A result carries at most 128 metrics with names of at most 128 characters; a plugin that declares its metrics in `Plugin.spec.outputs` (section 8) gets the expectation checks validated against that list.
- `WithDetails` takes a `[]sdk.Detail` with `Name`, `Value`, `Severity` (info, warning or error) and `Message` - one finding per entry. The engine keeps the first 32 details, cuts every text field at 256 bytes and the summary at 512 bytes, so a chatty plugin cannot blow up the status.

## 6. The unit test

`check` takes an Input and returns a Result - no cluster and no Pod are needed to test it. The pieces below are copied from `test/plugins/params/main_test.go`, without the license header, and with one shortening: the import block of the original also has `slices`, which only `TestDecode` uses - the table test of `decode` in the same file, not shown here; read it in `test/plugins/params/main_test.go`.

```go
package main

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)
```

The Input the test feeds in is the same JSON the engine would put into `NHE_INPUT`, with integers a `float64` does not hold exactly. Copied from `test/plugins/params/main_test.go`:

```go
// exactInput is an NHE_INPUT whose params carry integers a float64 does not
// hold exactly.
const exactInput = `{"node":"w1","params":{"id":9007199254740993,"max":9223372036854775807,"huge":18446744073709551615,
	"ratio":1.5,"nested":{"id":9007199254740993,"ratio":0.5}}}`

// everyDigit is what the plugin must report for exactInput.
var everyDigit = []value{
	{Name: "id", Type: "json.Number", Text: "9007199254740993"},
	{Name: "id", Type: "int64", Text: "9007199254740993"},
	{Name: "max", Type: "int64", Text: "9223372036854775807"},
	{Name: "huge", Type: "uint64", Text: "18446744073709551615"},
	{Name: "ratio", Type: "float64", Text: "1.5"},
	{Name: "nested.id", Type: "int64", Text: "9007199254740993"},
	{Name: "nested.ratio", Type: "float64", Text: "0.5"},
}

// paramsOf is the params of exactInput as Input.Params carries them, with id
// set to the given literal.
func paramsOf(id string) map[string]any {
	number := func(literal string) any { return json.Number(literal) }
	return map[string]any{
		"id":     number(id),
		"max":    number("9223372036854775807"),
		"huge":   number("18446744073709551615"),
		"ratio":  number("1.5"),
		"nested": map[string]any{"id": number("9007199254740993"), "ratio": number("0.5")},
	}
}
```

The test of the check function sets `NHE_INPUT` and calls the same `sdk.ReadInput` that `sdk.Main` calls, then `check` - the whole way of a plugin minus the printing. Copied from `test/plugins/params/main_test.go`:

```go
// The whole way of a plugin: NHE_INPUT read by the SDK, then decoded.
func TestCheckReportsEveryValueWithItsType(t *testing.T) {
	t.Setenv(sdk.EnvInput, exactInput)
	in, err := sdk.ReadInput()
	if err != nil {
		t.Fatalf("ReadInput() error = %v", err)
	}

	result, err := check(context.Background(), in)
	if err != nil {
		t.Fatalf("check() error = %v", err)
	}
	wantSummary := "id=json.Number:9007199254740993 id=int64:9007199254740993 max=int64:9223372036854775807 " +
		"huge=uint64:18446744073709551615 ratio=float64:1.5 nested.id=int64:9007199254740993 nested.ratio=float64:0.5"
	if result.Status != sdk.Pass || result.Summary != wantSummary {
		t.Errorf("check() = %s %q, want Pass %q", result.Status, result.Summary, wantSummary)
	}
	wantDetails := make([]sdk.Detail, 0, len(everyDigit))
	for _, v := range everyDigit {
		wantDetails = append(wantDetails, sdk.Detail{Name: v.Name, Value: v.Text, Message: v.Type})
	}
	if !reflect.DeepEqual(result.Details, wantDetails) {
		t.Errorf("Details = %+v, want %+v", result.Details, wantDetails)
	}
}

func TestCheckFailsWhenAValueDoesNotFit(t *testing.T) {
	sdk.SetLogger(&strings.Builder{})
	params := paramsOf("9007199254740993")
	params["huge"] = json.Number("18446744073709552000")

	if _, err := check(context.Background(), &sdk.Input{Params: params}); err == nil ||
		!strings.Contains(err.Error(), "of type uint64") {
		t.Errorf("check() error = %v, want the uint64 that does not fit", err)
	}
}
```

The cases worth stealing from `TestDecode`, the table test in the same file: every digit kept, a rounded literal reported as received, a value that no longer fits its field, `id` not a number, no params at all, an unknown key. For a plugin that calls the API, `plugins/taints/main_test.go` shows the other half of the pattern: `checkNode` takes a `kubernetes.Interface`, and the test injects the fake clientset from `k8s.io/client-go/kubernetes/fake` - still no cluster.

Run the tests with:

```sh
go test ./...
```

## 7. The Dockerfile: a static binary on distroless

The binary must be static: the distroless base image has no C library, and a dynamically linked binary fails before its first log line, which the engine reports as `CreateContainerError`. Copied from `test/plugins/params/Dockerfile`:

```dockerfile
# The plugin binary is built on the host by `make build-plugins` and copied
# from bin/. Build from the repository root:
#
#   docker build -f test/plugins/params/Dockerfile -t nodehealth-engine/plugin-params:dev .
FROM gcr.io/distroless/static-debian12:nonroot
LABEL org.opencontainers.image.title="node-health-engine plugin params" \
      org.opencontainers.image.description="node-health-engine test plugin that reports the numbers of its params"
COPY --chmod=0555 bin/plugin-params /params
USER 65532:65532
ENTRYPOINT ["/params"]
```

The binary it copies is built on the host by `make build-plugins`, which runs (`Makefile`):

```sh
CGO_ENABLED=0 go build -trimpath -o bin/plugin-params ./test/plugins/params
```

- `CGO_ENABLED=0` is what makes `go build` produce a statically linked binary; check it with `file bin/plugin-params`, which must say `statically linked`.
- `USER 65532:65532` is the nonroot user of the distroless image, written numerically so nothing depends on a name lookup.
- `COPY --chmod=0555` makes the binary executable and unwritable for everyone.

In your own repository, without this repository's Makefile, the same two steps are `CGO_ENABLED=0 go build -trimpath -o params .` and a Dockerfile that copies that one binary; the minimal variant is in [README.md, "Writing your own plugin"](../README.md#writing-your-own-plugin).

## 8. The `Plugin` and `NodeTest` manifests

The `Plugin` resource holds the Pod template of the check and documents its outputs; the `NodeTest` binds the plugin to nodes, a schedule, params, expectations and node actions. Both manifests below are copied from `plugins/taints` - `plugin.yaml` and `nodetest.yaml`:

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
    image: nodehealth-engine/plugin-taints:dev
    serviceAccountName: plugin-taints
    automountServiceAccountToken: true
  outputs:
    - name: taints
      unit: taints
      description: Number of taints after applying the ignore filters.
    - name: taints_total
      unit: taints
      description: Number of taints on the node before filtering.
    - name: taints_no_schedule
      description: Counted taints with effect NoSchedule.
    - name: taints_no_execute
      description: Counted taints with effect NoExecute.
    - name: taints_prefer_no_schedule
      description: Counted taints with effect PreferNoSchedule.
```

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

The taints plugin needs the API, so its `Plugin` names a ServiceAccount and turns the token on; the token is mounted only when the Plugin names one. The manifests use the namespace `node-health` - create it or change `metadata.namespace`.

For the plugin of this walkthrough the manifests are the same with three differences, none of them new YAML: the image is `nodehealth-engine/plugin-params:dev`; there is no `serviceAccountName` and no `automountServiceAccountToken` (the params plugin calls no API); and there is no `outputs` list and no `expect` (the params plugin reports details, not metrics - `outputs` is optional and documents the metrics that `expect` entries compare).

`spec.params` is an arbitrary JSON object; the engine passes it to the plugin through `Input.Params` unchanged, and it must decode into the params struct of section 4. A new NodeTest runs immediately unless `spec.deferFirstRun` is set. The schedule is a 5-field cron expression, an `@descriptor` or `@every 1m`, optionally prefixed with `CRON_TZ=`; the [README, "Scheduler"](../README.md#scheduler) has the details.

## 9. Run it by hand

`sdk.Main` registers four flags for runs outside a cluster (the table in [§11 of plugin-contract.md](plugin-contract.md#11-local-testing) lists them):

| Flag | Purpose |
|---|---|
| `--node <name>` | The node under test. Required when `NHE_INPUT` is not set. |
| `--params '<json>'` | The params as a JSON object; they replace `params` from `NHE_INPUT`. |
| `--params-file <file>` | The same from a file (up to 4 MiB); wins over `--params`. |
| `--kubeconfig <path>` | Path to a kubeconfig; without it the in-cluster config, then the standard kubeconfig locations. |

The params plugin touches neither the API nor the node's filesystem, so a local run needs no cluster and no kubeconfig:

```sh
cd test/plugins/params
go run . --node nhe-worker --params '{"id":9007199254740993,"max":9223372036854775807,"huge":18446744073709551615,"ratio":1.5,"nested":{"id":9007199254740993,"ratio":0.5}}'
```

stdout is one JSON line with the result, and the process exits `0`; the summary lists every number with the Go type it was read as (`id=json.Number:9007199254740993 id=int64:9007199254740993 ...`). From a file instead, with the exit code shown:

```sh
go run . --node nhe-worker --params-file params.json; echo "exit=$?"
```

A typo in a param key is an error, not a silent default - the message goes to stderr and the exit code is `2`:

```sh
go run . --node nhe-worker --params '{"id":1,"typo":1}'; echo "exit=$?"
# stderr: Params as received: map[id:1 typo:1]
# stderr: check failed: decoding params: unknown field "typo"
# exit=2
```

A plugin that reads the node through the API - as the taints plugin does - adds `--kubeconfig`:

```sh
go run ./plugins/taints --node nhe-worker --kubeconfig ~/.kube/config --params '{"maxTaints":1}'
```

## 10. Run it through the engine

1. Make the image reachable. Push it to a registry the cluster pulls from, or stream it into the nodes of a kind cluster:

   ```sh
   hack/kind-load.sh --cluster nhe nodehealth-engine/plugin-params:dev
   ```

   (`make kind-load` does this for all the images of the repository, including `plugin-params`; the script streams `docker save` into every node because `kind load docker-image` fails on Docker installations with the containerd image store.)

2. Apply the manifests of section 8:

   ```sh
   kubectl apply -f plugin.yaml -f nodetest.yaml
   ```

3. The NodeTest runs at once: one `CheckRun` per target node per slot, named `<test>.<node>.<slot unix>` (deterministic, so a retry of the same slot creates nothing new). Watch the queue and read a run:

   ```sh
   kubectl get nhrun -n node-health -o custom-columns='NAME:.metadata.name,PHASE:.status.phase,REASON:.status.reason'
   kubectl get nhrun <run-name> -n node-health -o jsonpath='{.status.result.summary}{"\n"}'
   ```

The fields of a CheckRun status worth reading (`api/v1alpha1/checkrun_types.go`): `status.phase` is `Pending`, `Running`, `Succeeded`, `Failed`, `Error` or `TimedOut`; `status.reason` qualifies a non-successful phase (`CheckFailed` for a normal `Fail` verdict, `InvalidOutput`, `TimedOut`, ...); `status.result` carries the `summary`, `metrics` and `details` the plugin printed; `status.expectations` shows how the NodeTest expectations judged them; `status.log` keeps the tail of the plugin output for every run that did not succeed - read failures there, because the plugin Pod is deleted once the run is final (unless the manager runs with `--keep-failed-pods`, which keeps the Pods of unsuccessful runs).

What happens next is the NodeTest's business: a `Fail` verdict grows the failure streak, the node turns `Failing` once `failureThreshold` is reached, and the actions fire (`nodehealth.io/unhealthy=taints` above); `successThreshold` consecutive passes stop it again. The [README, "Thresholds and node actions"](../README.md#thresholds-and-node-actions) and [docs/runbook.md](runbook.md) take it from here.

## 11. The final checklist

Before the first scheduled `CheckRun` on a real cluster:

- [ ] `go test ./...` is green: the check is tested without a cluster (section 6).
- [ ] `file` on the built binary says `statically linked` (section 7).
- [ ] Run by hand: one JSON line on stdout, exit `0`, diagnostics on stderr (section 9).
- [ ] Run by hand with a typo in a param key: message on stderr, exit `2` (section 9).
- [ ] `docker run --rm <image> --node <name>` with a params flag prints the same line; without any input the container exits `2` with `no input: NHE_INPUT is not set ...` - a dynamically linked binary would fail before printing anything.
- [ ] Metrics that an `expect` compares are declared in `Plugin.spec.outputs`.
- [ ] If the plugin counts taints and the NodeTest sets its own taint through `actions.taint`, the key of that action is in `params.ignoreKeys` - otherwise the engine's own taint keeps the check failing forever.

The last word is the author's checklist of the contract: [§12 of plugin-contract.md](plugin-contract.md#12-plugin-authors-checklist).
