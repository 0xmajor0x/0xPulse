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
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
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

// The grace period of the manager Pod must cover the whole stop of the
// manager: the graceful shutdown timeout, then the release of the lease,
// which client-go bounds by the renew deadline (10 s, the default).
func TestManagerPodOutlivesTheLease(t *testing.T) {
	const releaseOfTheLease = 10 * time.Second
	needed := gracefulShutdownTimeout + releaseOfTheLease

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
					"%s of graceful shutdown plus %s for the release of the lease",
					got, tc.where, needed, gracefulShutdownTimeout, releaseOfTheLease)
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
	decoder := yaml.NewYAMLToJSONDecoder(bytes.NewReader(data))
	for {
		var deploy appsv1.Deployment
		err := decoder.Decode(&deploy)
		if errors.Is(err, io.EOF) {
			t.Fatalf("%s holds no Deployment", path)
		}
		if err != nil {
			t.Fatalf("decoding %s: %v", path, err)
		}
		if deploy.Kind == "Deployment" {
			return deploy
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
