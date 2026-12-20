/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
)

// The debug server is a runnable that every replica starts, not only the
// leader.
var (
	_ manager.Runnable               = (*debugServer)(nil)
	_ manager.LeaderElectionRunnable = (*debugServer)(nil)
)

// freeLoopbackAddr returns a loopback address that was free a moment ago.
func freeLoopbackAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserving a port: %v", err)
	}
	addr := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatalf("releasing the reserved port: %v", err)
	}
	return addr
}

// awaitRoute polls url until it answers and returns the index page. The test
// fails when the server gives up instead, which stopped reports.
func awaitRoute(t *testing.T, client *http.Client, url string, stopped <-chan error) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-stopped:
			t.Fatalf("Start() returned before the first request: %v", err)
		default:
		}
		response, err := client.Get(url)
		if err == nil {
			body, err := io.ReadAll(response.Body)
			_ = response.Body.Close()
			if err != nil {
				t.Fatalf("reading GET %s: %v", url, err)
			}
			if response.StatusCode != http.StatusOK {
				t.Fatalf("GET %s = %d, want 200; body:\n%s", url, response.StatusCode, body)
			}
			return string(body)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("GET %s did not answer within 10s", url)
	return ""
}

// getRoute returns the status, content type and body of GET url.
func getRoute(t *testing.T, client *http.Client, url string) (int, string, string) {
	t.Helper()
	response, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("reading GET %s: %v", url, err)
	}
	return response.StatusCode, response.Header.Get("Content-Type"), string(body)
}

// The flag that keeps runs created by hand on the nodes their NodeTest
// targets is off unless it is named: an upgrade changes nothing until the
// installation opts in.
func TestManualRunsTargetsOnlyFlagIsOffByDefault(t *testing.T) {
	var manualRunsTargetsOnly bool
	flags := flag.NewFlagSet("manager", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	registerManualRunsTargetsOnly(flags, &manualRunsTargetsOnly)

	def := flags.Lookup(flagManualRunsTargetsOnly)
	if def == nil || def.DefValue != "false" {
		t.Fatalf("--%s = %+v, want a flag that defaults to false", flagManualRunsTargetsOnly, def)
	}
	if err := flags.Parse(nil); err != nil {
		t.Fatalf("Parse() without arguments: %v", err)
	}
	if manualRunsTargetsOnly {
		t.Errorf("manual runs are kept to the targets without --%s", flagManualRunsTargetsOnly)
	}
	if err := flags.Parse([]string{"--" + flagManualRunsTargetsOnly}); err != nil {
		t.Fatalf("Parse(--%s): %v", flagManualRunsTargetsOnly, err)
	}
	if !manualRunsTargetsOnly {
		t.Errorf("--%s did not keep manual runs to the targets", flagManualRunsTargetsOnly)
	}
}

func TestDebugServerRunsOnEveryReplica(t *testing.T) {
	if got := newDebugServer("127.0.0.1:0").NeedLeaderElection(); got {
		t.Errorf("NeedLeaderElection() = %t, want false: the followers are profiled too", got)
	}
}

func TestDebugServerServesPprofAndStopsCleanly(t *testing.T) {
	srv := newDebugServer(freeLoopbackAddr(t))
	base := "http://" + srv.addr
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopped := make(chan error, 1)
	go func() { stopped <- srv.Start(ctx) }()

	client := &http.Client{Timeout: 30 * time.Second}
	index := awaitRoute(t, client, base+"/debug/pprof/", stopped)
	if !strings.Contains(index, "/debug/pprof/") || !strings.Contains(index, "goroutine") {
		t.Errorf("the index page does not list the profiles:\n%s", index)
	}

	for _, route := range []struct{ path, want string }{
		{"/debug/pprof/cmdline", ""},
		{"/debug/pprof/symbol?addr=0x1", ""},
		{"/debug/pprof/heap?debug=1", "heap profile"},
		{"/debug/pprof/goroutine?debug=1", "goroutine profile"},
	} {
		status, _, body := getRoute(t, client, base+route.path)
		if status != http.StatusOK {
			t.Errorf("GET %s = %d, want 200; body:\n%s", route.path, status, body)
		}
		if route.want != "" && !strings.Contains(body, route.want) {
			t.Errorf("GET %s does not contain %q:\n%.200s", route.path, route.want, body)
		}
	}

	// The endpoints that record for a while answer too: a one second CPU
	// profile is gzip compressed and a trace starts with the Go version.
	for _, route := range []struct {
		path  string
		valid func([]byte) bool
	}{
		{"/debug/pprof/profile?seconds=1", func(body []byte) bool {
			return len(body) > 2 && body[0] == 0x1f && body[1] == 0x8b
		}},
		{"/debug/pprof/trace?seconds=1", func(body []byte) bool { return strings.HasPrefix(string(body), "go 1.") }},
	} {
		status, contentType, body := getRoute(t, client, base+route.path)
		if status != http.StatusOK {
			// Another profiler of the test binary, e.g. -cpuprofile, holds the resource.
			if status == http.StatusInternalServerError && strings.Contains(body, "already in use") {
				t.Skipf("GET %s: %s", route.path, strings.TrimSpace(body))
			}
			t.Errorf("GET %s = %d, want 200; body:\n%s", route.path, status, body)
			continue
		}
		if contentType != "application/octet-stream" || !route.valid([]byte(body)) {
			t.Errorf("GET %s = %s with a %d byte body that is not a profile", route.path, contentType, len(body))
		}
	}

	// Nothing but pprof is exposed.
	for _, path := range []string{"/", "/healthz", "/debug/", "/debug/other"} {
		if status, _, _ := getRoute(t, client, base+path); status != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, status)
		}
	}

	// Cancelling the context stops the server and Start returns nil.
	cancel()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatalf("Start() = %v after the context was cancelled, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start() did not return within 10s of cancelling the context")
	}
	short := &http.Client{Timeout: 2 * time.Second}
	if _, err := short.Get(base + "/debug/pprof/"); err == nil {
		t.Error("the pprof server still answers after Start returned")
	}
}

func TestDebugServerStopsWhenTheContextIsAlreadyCancelled(t *testing.T) {
	srv := newDebugServer(freeLoopbackAddr(t))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	done := make(chan error, 1)
	go func() { done <- srv.Start(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Start() = %v on a cancelled context, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Start() did not return on a cancelled context")
	}
}

func TestDebugServerFailsWhenItCannotListen(t *testing.T) {
	held, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("holding a port: %v", err)
	}
	defer func() { _ = held.Close() }()

	for _, tc := range []struct {
		name string
		addr string
	}{
		{"the address is taken", held.Addr().String()},
		{"the address is not parseable", "not an address"},
		{"the port is out of range", "127.0.0.1:70000"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			err := newDebugServer(tc.addr).Start(ctx)
			if err == nil {
				t.Fatalf("Start(%s) = nil, want an error", tc.addr)
			}
			if errors.Is(err, http.ErrServerClosed) {
				t.Errorf("Start(%s) reports a clean shutdown: %v", tc.addr, err)
			}
		})
	}
}

// A manager that is asked to stop releases its lease only once its runnables
// stopped or the graceful shutdown timeout expired, whichever comes first:
// controller-runtime v0.25.0 cancels the leader election in a deferred call
// of engageStopProcedure (pkg/manager/internal.go), after the wait. The
// kubelet kills the Pod terminationGracePeriodSeconds after SIGTERM. A manager
// that is still waiting for a runnable by then dies holding its lease, and its
// successor waits for the lease to expire instead of taking it over at once.
func TestManagerOptionsReleaseTheLeaseWithoutWaitingForRunnables(t *testing.T) {
	opts := managerOptions(metricsserver.Options{}, ":8081", true)

	if !opts.LeaderElectionReleaseOnCancel {
		t.Error("LeaderElectionReleaseOnCancel = false, want true: without it the lease is released only by expiry")
	}
	if opts.GracefulShutdownTimeout == nil {
		t.Fatal("GracefulShutdownTimeout = nil, want set: nil leaves the default of 30 s, too long for the Pod")
	}
	if got := *opts.GracefulShutdownTimeout; got != gracefulShutdownTimeout {
		t.Errorf("GracefulShutdownTimeout = %s, want %s", got, gracefulShutdownTimeout)
	}
	// The lease timings are left at the defaults of controller-runtime: a
	// lease of 15 s, a renew deadline of 10 s, a poll every 2 s. The handover
	// described in docs/architecture.md is computed from them.
	if opts.LeaseDuration != nil || opts.RenewDeadline != nil || opts.RetryPeriod != nil {
		t.Errorf("lease timings set in the options (LeaseDuration %v, RenewDeadline %v, RetryPeriod %v), "+
			"want all nil: the defaults of controller-runtime are 15 s, 10 s and 2 s",
			opts.LeaseDuration, opts.RenewDeadline, opts.RetryPeriod)
	}
}

// The grace period of the manager Pod must cover the release of the lease
// with room to spare. The release is bounded by the renew deadline (10 s,
// the default); 15 s leave 5 s between the last permitted millisecond of
// the release and the SIGKILL of the Pod, so the kubelet never races the
// release, and a manager killed before it released — which leaves the
// cluster without a manager until the lease expires — stays an accident
// that only a hung API server can cause.
func TestManagerPodOutlivesTheLease(t *testing.T) {
	const (
		releaseOfTheLease = 10 * time.Second
		headroom          = 5 * time.Second
	)
	needed := gracefulShutdownTimeout + releaseOfTheLease + headroom

	kustomize := managerDeployment(t, filepath.Join("..", "config", "manager", "manager.yaml"))
	chart := chartPodGracePeriod(t, filepath.Join("..", "charts", "node-health-engine"))
	for _, tc := range []struct {
		name  string
		where string
		grace *int64
	}{
		{"Kustomize manifests", "config/manager/manager.yaml", kustomize.Spec.Template.Spec.TerminationGracePeriodSeconds},
		{"Helm chart", "charts/node-health-engine/values.yaml", chart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.grace == nil {
				t.Fatalf("%s sets no terminationGracePeriodSeconds, want at least %s", tc.where, needed)
			}
			if got := time.Duration(*tc.grace) * time.Second; got < needed {
				t.Errorf("terminationGracePeriodSeconds gives the manager Pod %s in %s, want at least %s: "+
					"%s of graceful shutdown, %s for the release of the lease and %s of headroom before SIGKILL",
					got, tc.where, needed, gracefulShutdownTimeout, releaseOfTheLease, headroom)
			}
		})
	}
}

// parseFlags builds a fresh FlagSet for args and returns the parsed values.
func parseManagerArgs(t *testing.T, args []string) (*managerFlags, *flag.FlagSet) {
	t.Helper()
	fs := flag.NewFlagSet("manager", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	f, err := parseFlags(fs, args)
	if err != nil {
		t.Fatalf("Parse(%q): %v", args, err)
	}
	return f, fs
}

// The manager logs in production mode unless --zap-devel says otherwise:
// the default of the flag is the value of zap.Options.Development, so the
// option decides what a plain command line resolves to. Development was
// true once, which turned every deployment into the console encoder at
// Debug with stack traces from Warn (#39).
func TestProductionLoggingIsTheDefault(t *testing.T) {
	def := flag.NewFlagSet("manager", flag.ContinueOnError)
	def.SetOutput(io.Discard)
	registered, err := parseFlags(def, nil)
	if err != nil {
		t.Fatalf("Parse() without arguments: %v", err)
	}
	if registered.zapOpts.Development {
		t.Error("a plain command line resolves to development logging, " +
			"want production (JSON, Info, stack traces from Error)")
	}
	if flagDef := def.Lookup("zap-devel"); flagDef == nil || flagDef.DefValue != "false" {
		t.Errorf("--zap-devel = %+v, want a flag whose default is false: "+
			"the default of the flag is the value of zap.Options.Development", flagDef)
	}

	for _, tc := range []struct {
		name     string
		args     []string
		wantDevl bool
	}{
		{"no flag keeps production mode", nil, false},
		{"--zap-devel switches development mode on", []string{"--zap-devel"}, true},
		{"--zap-devel=false keeps production mode", []string{"--zap-devel=false"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := parseManagerArgs(t, tc.args)
			if f.zapOpts.Development != tc.wantDevl {
				t.Errorf("after %q Development = %t, want %t", tc.name, f.zapOpts.Development, tc.wantDevl)
			}
		})
	}
}

// managerDeployment returns the Deployment of a manifest that holds one or
// more documents.
func managerDeployment(t *testing.T, path string) appsv1.Deployment {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}
	return firstDeployment(t, path, data)
}

// firstDeployment returns the first Deployment document of a manifest and
// fails when the manifest holds none.
func firstDeployment(t *testing.T, source string, data []byte) appsv1.Deployment {
	t.Helper()
	decoder := yaml.NewYAMLToJSONDecoder(bytes.NewReader(data))
	for {
		var deploy appsv1.Deployment
		err := decoder.Decode(&deploy)
		if errors.Is(err, io.EOF) {
			t.Fatalf("%s holds no Deployment", source)
		}
		if err != nil {
			t.Fatalf("decoding %s: %v", source, err)
		}
		if deploy.Kind == "Deployment" {
			return deploy
		}
	}
}

// managerContainer returns the container named manager of a Deployment and
// fails when it is missing.
func managerContainer(t *testing.T, deploy appsv1.Deployment) *corev1.Container {
	t.Helper()
	for i := range deploy.Spec.Template.Spec.Containers {
		if deploy.Spec.Template.Spec.Containers[i].Name == "manager" {
			return &deploy.Spec.Template.Spec.Containers[i]
		}
	}
	t.Fatal("the Deployment has no container named manager")
	return nil
}

// parseManagerContainerArgs turns the args of the manager container into
// flag/value pairs. It rejects what the helper
// node-health-engine.managerArgs promises never to produce: an argument that
// is not a flag, a flag passed twice, and a boolean flag without an explicit
// value. flagDefaults carries the default of every registered flag, so a
// boolean is recognised by its default of true or false.
func parseManagerContainerArgs(t *testing.T, source string,
	flagDefaults map[string]string, args []string,
) map[string]string {
	t.Helper()
	parsed := make(map[string]string, len(args))
	for _, arg := range args {
		if !strings.HasPrefix(arg, "--") {
			t.Errorf("%s passes %q to the manager, want a flag that starts with --", source, arg)
			continue
		}
		name, value, hasValue := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		if _, dup := parsed[name]; dup {
			t.Errorf("%s passes --%s twice", source, name)
			continue
		}
		if !hasValue {
			if def, known := flagDefaults[name]; known && (def == "true" || def == "false") {
				t.Errorf("%s passes --%s without a value, want --%s=true or --%s=false: "+
					"the helper passes booleans with an explicit value", source, name, name, name)
				continue
			}
		}
		parsed[name] = value
	}
	return parsed
}

// TestChartRendersEveryManagerFlag keeps the chart and the command line in
// agreement (#37): every flag the manager registers is passed by the chart in
// at least one render, every flag a render passes is registered by the
// manager, and every flag the chart passes by default carries the value that
// values.yaml documents. The names come from the registration function
// (parseFlags), never from a list that can rot: a flag the binary registers
// without a value in the chart fails here by name, and so does a flag the
// chart passes that the binary does not know.
func TestChartRendersEveryManagerFlag(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not on PATH: the chart and the command line are not compared here")
	}

	// The flags of the binary and the default of each, straight from the
	// registration function.
	fs := flag.NewFlagSet("manager", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if _, err := parseFlags(fs, nil); err != nil {
		t.Fatalf("Parse() without arguments: %v", err)
	}
	flagDefaults := map[string]string{}
	fs.VisitAll(func(f *flag.Flag) { flagDefaults[f.Name] = f.DefValue })

	// Flags the chart never renders on purpose; the reason says why each is
	// left to extraArgs (values.yaml documents the same). Every other flag
	// must appear in some render.
	leftToExtraArgs := map[string]string{
		"zap-encoder":          "the chart picks no encoder: --zap-devel chooses json or console",
		"zap-stacktrace-level": "the chart moves no stack traces: --zap-devel chooses Error or Warn",
	}

	chart := filepath.Join("..", "charts", "node-health-engine")
	renders := []struct {
		name string
		sets []string
	}{
		{"the defaults", nil},
		{"metrics.certPath set", []string{"--set", "metrics.certPath=/tmp/k8s-metrics-server/metrics-certs"}},
		{"logging.development=true", []string{"--set", "logging.development=true"}},
		{"pprof.enabled=true", []string{"--set", "pprof.enabled=true"}},
		{"leaderElection.enabled=false", []string{"--set", "leaderElection.enabled=false"}},
	}

	rendered := make(map[string]map[string]string, len(renders))
	for _, render := range renders {
		out, err := exec.Command("helm", append([]string{"template", "node-health-engine", chart}, render.sets...)...).
			CombinedOutput()
		if err != nil {
			t.Fatalf("helm template, %s: %v\n%s", render.name, err, out)
		}
		source := "helm template, " + render.name
		deploy := firstDeployment(t, source, out)
		args := parseManagerContainerArgs(t, source, flagDefaults, managerContainer(t, deploy).Args)
		for name := range args {
			if _, ok := flagDefaults[name]; !ok {
				t.Errorf("%s passes --%s, a flag the binary does not register", source, name)
				delete(args, name)
			}
		}
		rendered[render.name] = args
	}

	// Every flag of the binary must appear in some render, unless the test
	// exempts it: the exemptions are the flags that stay reachable through
	// extraArgs, each with its reason.
	for _, name := range slices.Sorted(maps.Keys(flagDefaults)) {
		seen := false
		for _, args := range rendered {
			if _, ok := args[name]; ok {
				seen = true
				break
			}
		}
		if seen {
			continue
		}
		if _, exempt := leftToExtraArgs[name]; exempt {
			continue
		}
		t.Errorf("the flag --%s is registered by the manager but appears in none of the renders "+
			"(the defaults, metrics.certPath, logging.development, pprof.enabled, leaderElection.enabled): "+
			"give it a value in values.yaml and the helper, or exempt it in leftToExtraArgs with a reason", name)
	}

	// What the default render must pass, flag by flag. A value whose default
	// is the default of the flag (wantDefault) is compared against the
	// default the registration reports, so a default that drifts on either
	// side fails here by name. The rest differ on purpose and carry their
	// value; the comment of the value in values.yaml says the same.
	for _, tc := range []struct {
		flag        string
		wantDefault bool
		want        string
	}{
		{flag: "health-probe-bind-address", wantDefault: true},
		{flag: "leader-elect", want: "true"}, // differs on purpose: the chart elects a leader across replicas
		{flag: "max-concurrent-runs", wantDefault: true},
		{flag: "max-concurrent-per-node", wantDefault: true},
		{flag: "pod-start-timeout", wantDefault: true},
		{flag: "keep-failed-pods", wantDefault: true},
		{flag: "manual-runs-targets-only", wantDefault: true},
		{flag: "nodetest-concurrency", wantDefault: true},
		{flag: "checkrun-concurrency", wantDefault: true},
		{flag: "nodehealth-concurrency", wantDefault: true},
		{flag: "metrics-bind-address", want: ":8443"}, // differs on purpose: the chart serves the metrics
		{flag: "metrics-secure", wantDefault: true},
		{flag: "enable-http2", wantDefault: true},
		{flag: "zap-devel", wantDefault: true},
		{flag: "zap-log-level", want: "info"},        // differs on purpose: the flag is unset, Info is production
		{flag: "zap-time-encoding", want: "rfc3339"}, // differs on purpose: the epoch default is unreadable
	} {
		got, ok := rendered["the defaults"][tc.flag]
		want := tc.want
		if tc.wantDefault {
			want = flagDefaults[tc.flag]
		}
		if !ok {
			t.Errorf("the default render does not pass --%s, want --%s=%s", tc.flag, tc.flag, want)
			continue
		}
		if got != want {
			t.Errorf("the default render passes --%s=%s, want --%s=%s", tc.flag, got, tc.flag, want)
		}
	}
}

// chartPodGracePeriod returns the grace period the chart gives the manager
// Pod with its default values, after checking that the Deployment template
// takes it from there.
func chartPodGracePeriod(t *testing.T, dir string) *int64 {
	t.Helper()
	values, err := os.ReadFile(filepath.Join(dir, "values.yaml"))
	if err != nil {
		t.Fatalf("reading the values of the chart: %v", err)
	}
	var chart struct {
		TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds"`
	}
	if err := yaml.Unmarshal(values, &chart); err != nil {
		t.Fatalf("decoding values.yaml: %v", err)
	}
	template, err := os.ReadFile(filepath.Join(dir, "templates", "deployment.yaml"))
	if err != nil {
		t.Fatalf("reading the Deployment template of the chart: %v", err)
	}
	const want = "terminationGracePeriodSeconds: {{ .Values.terminationGracePeriodSeconds }}"
	if !bytes.Contains(template, []byte(want)) {
		t.Errorf("templates/deployment.yaml does not render the grace period of the Pod, want the line %q", want)
	}
	return chart.TerminationGracePeriodSeconds
}

// TestLogServerVersionLogsTheSupportedMinors runs logServerVersion against
// fake API servers and pins the three lines it can log: the version with the
// supported minors, the message that says the server runs outside them, and
// the line that says the version could not be read. That the manager keeps
// running in every case the test proves by logServerVersion returning at all.
func TestLogServerVersionLogsTheSupportedMinors(t *testing.T) {
	// serve points a rest.Config at a fake API server that answers /version
	// with status, carrying gitVersion.
	serve := func(gitVersion string, status int) func(*testing.T) *rest.Config {
		return func(t *testing.T) *rest.Config {
			t.Helper()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if status != http.StatusOK {
					// A 4xx: client-go retries 5xx, which would turn this
					// case into the timeout of the 10 s bound.
					w.WriteHeader(status)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprintf(w, `{"major":"1","minor":"37","gitVersion":%q}`, gitVersion)
			}))
			t.Cleanup(server.Close)
			return &rest.Config{Host: server.URL}
		}
	}
	// refused points at a loopback port that was free a moment ago and
	// nothing listens on.
	refused := func(t *testing.T) *rest.Config {
		t.Helper()
		return &rest.Config{Host: freeLoopbackAddr(t)}
	}

	// ctrl.SetLogger fulfills the root logger once: the sink of the first
	// call is the one every later call ignores. One logger is therefore set
	// for the whole test, and its writer is swapped per subtest.
	var current struct {
		mu sync.Mutex
		w  io.Writer
	}
	current.w = io.Discard
	dest := writerFunc(func(p []byte) (int, error) {
		current.mu.Lock()
		defer current.mu.Unlock()
		return current.w.Write(p)
	})
	ctrl.SetLogger(zap.New(func(o *zap.Options) { o.DestWriter = dest }))

	for _, tc := range []struct {
		name    string
		config  func(*testing.T) *rest.Config
		want    []string
		notWant []string
	}{
		{
			name:    "a supported server logs the version and the minors",
			config:  serve("v1.37.0", http.StatusOK),
			want:    []string{"Kubernetes server version", "v1.37.0", `"1.36"`, `"1.37"`, `"1.38"`},
			notWant: []string{"is outside the supported minors", couldNotReadServerVersion},
		},
		{
			name:    "a server outside the minors logs the message that says so",
			config:  serve("v1.39.1", http.StatusOK),
			want:    []string{"is outside the supported minors", "v1.39.1", `"1.36"`, `"1.37"`, `"1.38"`},
			notWant: []string{couldNotReadServerVersion},
		},
		{
			name:    "an API server that refuses the connection logs the error",
			config:  refused,
			want:    []string{couldNotReadServerVersion},
			notWant: []string{"is outside the supported minors", `"gitVersion":`},
		},
		{
			name:    "an API server that refuses the request logs the error",
			config:  serve("v1.37.0", http.StatusBadRequest),
			want:    []string{couldNotReadServerVersion},
			notWant: []string{"is outside the supported minors", `"gitVersion":`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			current.mu.Lock()
			current.w = &buf
			current.mu.Unlock()
			t.Cleanup(func() {
				current.mu.Lock()
				defer current.mu.Unlock()
				current.w = io.Discard
			})

			logServerVersion(context.Background(), tc.config(t))

			out := buf.String()
			for _, want := range tc.want {
				if !strings.Contains(out, want) {
					t.Errorf("the log does not contain %q:\n%s", want, out)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(out, notWant) {
					t.Errorf("the log contains %q:\n%s", notWant, out)
				}
			}
		})
	}
}

// writerFunc adapts a function to io.Writer.
type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
