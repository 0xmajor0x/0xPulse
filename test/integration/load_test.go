//go:build integration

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

package integration

import (
	"cmp"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os/exec"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

const (
	// loadTestPrefix names the NodeTests of the load scenario ("load-<n>")
	// and recognizes their CheckRuns through the nodehealth.io/test label.
	loadTestPrefix = "load-"
	// loadPluginName is the shared Plugin of the load scenario: a busybox
	// shell that sleeps long enough to keep the running slots busy for the
	// whole window, so that the remaining runs wait in Pending.
	loadPluginName = "load-sleep"
	// loadScenarioLabel marks the NodeTests the scenario created, so the
	// cleanup can delete them all with one call.
	loadScenarioLabel = "nhe.io/load-test"
	// loadWindow is the one deliberate wait of the scenario: the request
	// counters of the manager are sampled at its start and at its end.
	loadWindow = 60 * time.Second
	// loadRunsTimeout bounds the wait for all CheckRuns of the load NodeTests
	// to exist, loadCleanupTimeout the wait for them to be gone afterwards.
	loadRunsTimeout    = 3 * time.Minute
	loadCleanupTimeout = 3 * time.Minute
	// metricsReadTimeout bounds one kubectl call and one metrics read.
	metricsReadTimeout = 30 * time.Second
	// metricsForwardTimeout bounds the wait for the port-forward tunnel to
	// serve its first metrics.
	metricsForwardTimeout = 30 * time.Second
	// maxMetricsBytes bounds one metrics read. The manager exports the
	// registry of controller-runtime and the Go runtime; a few MiB are
	// generous, a hole of gigabytes is a bug.
	maxMetricsBytes = 16 << 20
	// metricsServiceName is the Service that exposes the metrics endpoint of
	// the manager: config/default/metrics_service.yaml under the namePrefix
	// of config/default/kustomization.yaml.
	metricsServiceName = "node-health-engine-controller-manager-metrics-service"
	// metricsPath is the path of the metrics endpoint within its Service.
	metricsPath = "/metrics"
	// metricsTokenTTL bounds the life of the scraper token: both samples of
	// one run are taken minutes apart, the token lives far longer than that.
	metricsTokenTTL = 15 * time.Minute
	// metricsScraperName is the ServiceAccount the scenario scrapes as, and
	// the name of the ClusterRole and ClusterRoleBinding that carry its one
	// right: get on the /metrics non-resource URL, which is what the
	// SubjectAccessReview of the manager demands from the caller. It is the
	// rule of the deployed metrics-reader role
	// (config/rbac/metrics_reader_role.yaml).
	metricsScraperName = "load-metrics-scraper"
	// The exposition lines the scenarios measure beyond the request counters:
	// the CPU of the manager process, and the two collectors of the dispatch
	// passes (the latter only on a manager that has the cooldown of #8).
	processCPULine = "process_cpu_seconds_total"
	passesLine     = "node_health_engine_dispatch_passes_total"
	tookSumLine    = "node_health_engine_dispatch_duration_seconds_sum"
	tookCountLine  = "node_health_engine_dispatch_duration_seconds_count"
	// restClientLine is the counter of the requests the manager's own clients
	// made, one line per host, method and response code.
	restClientLine = "rest_client_requests_total"
)

// metricLineRe matches one exposition line of the Prometheus text format that
// carries labels.
var metricLineRe = regexp.MustCompile(`^(\w+)\{(.*)\}\s+(\S+)\s*$`)

// bareMetricLineRe matches one exposition line of the Prometheus text format
// without labels.
var bareMetricLineRe = regexp.MustCompile(`^(\w+)\s+(\S+)\s*$`)

// labelRe matches one label of an exposition line, with Prometheus escaping.
var labelRe = regexp.MustCompile(`(\w+)="((?:[^"\\]|\\.)*)"`)

// TestDispatcherLoad measures how many API requests the manager makes and how
// much CPU it burns while runs wait in the queue: it creates a few hundred
// NodeTests whose runs all want to execute at once, keeps most of them
// Pending for a minute and reports the request rate of the manager in total
// and per method, the CPU cores it used, and the dispatch passes of the
// window with their mean duration.
//
// The scenario is opt-in by design (LOAD_TEST=1, LOAD_TESTS=<n>): it loads
// the cluster on purpose, so it never runs as part of the regular suite and
// `make e2e` never sets the variable. It asserts nothing about the numbers:
// the table it prints is the before and after of the dispatcher cooldown
// (#8). A manager without the cooldown exports no pass counters; the table
// then says so instead of failing.
func TestDispatcherLoad(t *testing.T) {
	if !loadTestEnabled {
		t.Logf("dispatcher load test skipped: opt-in through LOAD_TEST=1 (LOAD_TESTS=<n>, default %d), "+
			"because it loads the cluster", defaultLoadTestCount)
		return
	}

	ctx := context.Background()
	workers := readyWorkerNodes(t)
	t.Logf("dispatcher load: %d NodeTests over workers %v, every plugin sleeps 30s, window %s",
		loadTestCount, workers, loadWindow)

	// The cleanup runs on every path out of the test, also a failed one:
	// without it the leftover NodeTests keep hundreds of waiting runs and
	// their plugin Pods alive and disturb every scenario after this one.
	t.Cleanup(func() { deleteLoadTestObjects(t) })

	// The scrape needs an identity of its own and a tunnel to the metrics
	// endpoint (see setupMetricsScraper and startMetricsForward). Set both
	// up before the NodeTests, so that a broken setup fails before hundreds
	// of objects are created.
	scrapeToken := setupMetricsScraper(t)
	fetcher := startMetricsForward(t, scrapeToken)

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: loadPluginName},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				Args:    []string{"sleep 30"},
			},
		},
	})

	for i := range loadTestCount {
		createNodeTest(t, &nodehealthv1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{
				Name:   fmt.Sprintf("%s%d", loadTestPrefix, i),
				Labels: map[string]string{loadScenarioLabel: "true"},
			},
			Spec: nodehealthv1alpha1.NodeTestSpec{
				Plugin:              loadPluginName,
				Schedule:            "@every 1h",
				IncludeControlPlane: boolPtr(false),
				NodeSelector:        map[string]string{"kubernetes.io/hostname": workers[i%len(workers)]},
			},
		})
	}

	// The window starts when every NodeTest has made its CheckRun: the queue
	// is then at its fullest, and the counters count only the waiting.
	wantRuns := fmt.Sprintf("%d CheckRuns of the load NodeTests to exist", loadTestCount)
	waitUntil(t, loadRunsTimeout, wantRuns, func() (bool, error) {
		counts, err := loadRunPhases(ctx)
		if err != nil {
			return false, err
		}
		return counts.total() >= loadTestCount, nil
	})

	before, err := loadRunPhases(ctx)
	if err != nil {
		t.Fatalf("counting load CheckRuns: %v", err)
	}
	scrapeLines := []string{processCPULine, passesLine, tookSumLine, tookCountLine}
	start, startAt := sampleManager(t, fetcher, scrapeLines...)

	t.Logf("queue is full: measuring the manager API requests over %s; this wait is deliberate", loadWindow)
	time.Sleep(loadWindow)

	end, endAt := sampleManager(t, fetcher, scrapeLines...)
	after, err := loadRunPhases(ctx)
	if err != nil {
		t.Fatalf("counting load CheckRuns: %v", err)
	}

	printLoadTable(t, start, end, endAt.Sub(startAt), before, after)
}

// loadRunCounts counts the CheckRuns of the load NodeTests by phase.
type loadRunCounts struct {
	pending  int
	running  int
	finished int
}

func (c loadRunCounts) total() int { return c.pending + c.running + c.finished }

// loadRunPhases counts the CheckRuns of the load NodeTests by phase.
func loadRunPhases(ctx context.Context) (loadRunCounts, error) {
	return runPhasesByTestPrefix(ctx, loadTestPrefix)
}

// runPhasesByTestPrefix counts the CheckRuns whose nodehealth.io/test label
// carries prefix, by phase. A run without a phase counts as Pending: that is
// how a run waits until it is dispatched for the first time.
func runPhasesByTestPrefix(ctx context.Context, prefix string) (loadRunCounts, error) {
	var counts loadRunCounts
	var runs nodehealthv1alpha1.CheckRunList
	if err := k8sClient.List(ctx, &runs, client.InNamespace(testNamespace)); err != nil {
		return counts, err
	}
	for i := range runs.Items {
		if !strings.HasPrefix(runs.Items[i].Labels[nodehealthv1alpha1.LabelTest], prefix) {
			continue
		}
		switch runs.Items[i].Status.Phase {
		case nodehealthv1alpha1.CheckRunRunning:
			counts.running++
		case nodehealthv1alpha1.CheckRunPending, "":
			counts.pending++
		default:
			counts.finished++
		}
	}
	return counts, nil
}

// managerRequests holds the rest_client_requests_total counters of one
// instant: the request counter of the manager's own clients, summed over
// host and response code, kept per request method and in total.
type managerRequests struct {
	perMethod map[string]float64
	total     float64
}

// metricsSample holds the values of the exposition lines a scenario named,
// each summed over the series of its name. A name the manager does not
// export is simply absent; the callers decide whether that is a failure.
type metricsSample map[string]float64

// managerSample is one reading of the metrics endpoint of the manager: the
// request counters of its clients and the extra lines the scenario named.
type managerSample struct {
	requests managerRequests
	lines    metricsSample
}

// sampleManager reads the metrics endpoint of the manager once and returns
// the rest_client_requests_total counters and the values of the named lines,
// with the time of the reading.
//
// The request measure is the counter of the manager itself, not the counter
// of the API server: apiserver_request_total carries no userAgent label on
// Kubernetes 1.37 (its labels are code, component, dry_run, group, resource,
// scope, subresource, verb, version), so its rows cannot isolate the traffic
// of the manager from the traffic of every other client.
// rest_client_requests_total is exported by client-go on the metrics endpoint
// of the manager, one row per (host, method, code) of every request the
// manager made.
func sampleManager(t *testing.T, fetcher *metricsFetcher, names ...string) (managerSample, time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), metricsReadTimeout)
	defer cancel()
	out, err := fetcher.fetch(ctx)
	if err != nil {
		t.Fatalf("reading the metrics of the manager: %v", err)
	}
	now := time.Now()
	sample := managerSample{
		requests: managerRequests{perMethod: map[string]float64{}},
		lines:    metricsSample{},
	}
	wanted := make(map[string]bool, len(names))
	for _, name := range names {
		wanted[name] = true
	}
	for _, line := range strings.Split(out, "\n") {
		name, labels, value, ok := parseMetricLine(line)
		if !ok {
			continue
		}
		if name == restClientLine {
			sample.requests.perMethod[labels["method"]] += value
			sample.requests.total += value
		}
		if wanted[name] {
			sample.lines[name] += value
		}
	}
	if sample.requests.total == 0 {
		t.Fatal("no rest_client_requests_total lines in the metrics of the manager")
	}
	return sample, now
}

// setupMetricsScraper gives the scenario an identity to scrape as and
// returns its bearer token. The metrics endpoint of the manager is protected
// by the authn/authz filter of controller-runtime (cmd/main.go,
// --metrics-secure): every caller needs a token, and the SubjectAccessReview
// the manager runs on the caller demands get on the /metrics non-resource
// URL. The ServiceAccount, its ClusterRole and its binding are deleted again
// when the test ends.
func setupMetricsScraper(t *testing.T) string {
	t.Helper()
	ctx := context.Background()
	sa := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: metricsScraperName, Namespace: testNamespace}}
	if err := k8sClient.Create(ctx, sa); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating ServiceAccount %s/%s: %v", testNamespace, metricsScraperName, err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8sClient.Delete(ctx, sa)); err != nil {
			t.Errorf("deleting ServiceAccount %s/%s: %v", testNamespace, metricsScraperName, err)
		}
	})

	role := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: metricsScraperName},
		Rules: []rbacv1.PolicyRule{
			{
				NonResourceURLs: []string{metricsPath},
				Verbs:           []string{"get"},
			},
		},
	}
	if err := k8sClient.Create(ctx, role); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating ClusterRole %s: %v", metricsScraperName, err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8sClient.Delete(ctx, role)); err != nil {
			t.Errorf("deleting ClusterRole %s: %v", metricsScraperName, err)
		}
	})

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: metricsScraperName},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: metricsScraperName},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      metricsScraperName,
			Namespace: testNamespace,
		}},
	}
	if err := k8sClient.Create(ctx, binding); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatalf("creating ClusterRoleBinding %s: %v", metricsScraperName, err)
	}
	t.Cleanup(func() {
		if err := client.IgnoreNotFound(k8sClient.Delete(ctx, binding)); err != nil {
			t.Errorf("deleting ClusterRoleBinding %s: %v", metricsScraperName, err)
		}
	})

	return strings.TrimSpace(kubectlRun(t, "-n", testNamespace, "create", "token",
		metricsScraperName, "--duration="+metricsTokenTTL.String()))
}

// metricsFetcher is everything one scrape needs: the client (TLS from the
// self-signed serving certificate of the endpoint is not verified, the
// content is), the local end of the tunnel and the bearer token.
type metricsFetcher struct {
	client *http.Client
	url    string
	token  string
}

// fetch reads the body of the metrics endpoint. It fails instead of calling
// t.Fatal, so the readiness loop can poll with it before it becomes fatal.
func (f *metricsFetcher) fetch(ctx context.Context) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, f.url, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+f.token)
	resp, err := f.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxMetricsBytes))
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("metrics endpoint returned %s: %.200s", resp.Status, body)
	}
	return string(body), nil
}

// startMetricsForward runs kubectl port-forward for the metrics Service of
// the manager and returns a fetcher for the local end of the tunnel; the
// kubectl process is killed when the test ends.
//
// The tunnel exists because the service proxy of the API server cannot serve
// this endpoint: it does not forward the Authorization header, and the
// authn/authz filter of the metrics endpoint rejects every call without
// credentials with 401, whatever the caller of the proxy may be.
func startMetricsForward(t *testing.T, token string) *metricsFetcher {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	portName := metricsPortNameOf(t)
	port := freeLocalPort(t)
	cmd := exec.CommandContext(ctx, "kubectl", "-n", systemNamespace, "port-forward",
		"service/"+metricsServiceName, fmt.Sprintf("%d:%s", port, portName))
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting kubectl port-forward: %v", err)
	}
	fetcher := &metricsFetcher{
		client: &http.Client{
			Timeout: metricsReadTimeout,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
		url:   fmt.Sprintf("https://127.0.0.1:%d%s", port, metricsPath),
		token: token,
	}
	// The tunnel is up when the endpoint answers: poll until it does or the
	// deadline passes.
	deadline := time.Now().Add(metricsForwardTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		_, err := fetcher.fetch(ctx)
		if err == nil {
			return fetcher
		}
		lastErr = err
		time.Sleep(pollInterval)
	}
	t.Fatalf("the port-forward of %s/%s never served metrics: %v",
		systemNamespace, metricsServiceName, lastErr)
	return nil
}

// metricsPortNameOf reads the name of the metrics port from the Service in
// the cluster, so the tunnel follows what is deployed instead of pinning it.
func metricsPortNameOf(t *testing.T) string {
	t.Helper()
	port := strings.TrimSpace(kubectlRun(t, "-n", systemNamespace, "get", "service",
		metricsServiceName, "-o", "jsonpath={.spec.ports[0].name}"))
	if port == "" {
		t.Fatalf("Service %s/%s exposes no named port", systemNamespace, metricsServiceName)
	}
	return port
}

// freeLocalPort returns a port on 127.0.0.1 that is free at this moment; the
// tunnel binds it right after. The close-then-use race of this pattern is
// accepted: a collision shows itself as a tunnel that never serves.
func freeLocalPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("finding a free port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("closing the probe listener: %v", err)
	}
	return port
}

// kubectlRun runs one kubectl command and returns its standard output. A
// failure is fatal, with the standard error of kubectl in the message.
func kubectlRun(t *testing.T, args ...string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), metricsReadTimeout)
	defer cancel()
	out, err := exec.CommandContext(ctx, "kubectl", args...).Output()
	if err != nil {
		msg := err.Error()
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			msg = fmt.Sprintf("%s: %s", err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		t.Fatalf("running kubectl %s: %s", strings.Join(args, " "), msg)
	}
	return string(out)
}

// parseMetricLine parses one line of the metrics of the manager and returns
// the name of the line, its labels and its value. ok is false for comments,
// HELP and TYPE lines and anything else that is not one exposition sample.
func parseMetricLine(line string) (name string, labels map[string]string, value float64, ok bool) {
	var labelPart, valuePart string
	if m := metricLineRe.FindStringSubmatch(line); m != nil {
		name, labelPart, valuePart = m[1], m[2], m[3]
		labels = map[string]string{}
		for _, lm := range labelRe.FindAllStringSubmatch(labelPart, -1) {
			decoded, err := strconv.Unquote(`"` + lm[2] + `"`)
			if err != nil {
				decoded = lm[2]
			}
			labels[lm[1]] = decoded
		}
	} else if m := bareMetricLineRe.FindStringSubmatch(line); m != nil {
		name, valuePart = m[1], m[2]
	}
	if name == "" {
		return "", nil, 0, false
	}
	value, err := strconv.ParseFloat(valuePart, 64)
	if err != nil {
		return "", nil, 0, false
	}
	return name, labels, value, true
}

// printLoadTable reports the runs, the request rate, the CPU and the dispatch
// passes of the manager over the window. It asserts nothing: the table is the
// baseline for issue #8.
func printLoadTable(t *testing.T, start, end managerSample, elapsed time.Duration, before, after loadRunCounts) {
	t.Helper()
	t.Logf("--- dispatcher load baseline ---")
	t.Logf("runs at window start: %d pending, %d running, %d finished; at window end: %d pending, %d running, %d finished",
		before.pending, before.running, before.finished, after.pending, after.running, after.finished)
	if elapsed <= 0 {
		t.Fatalf("measurement window is %s", elapsed)
	}
	t.Logf("window %s: %.0f manager requests in total, %.1f requests/s",
		elapsed.Round(time.Millisecond), end.requests.total-start.requests.total,
		counterRate(end.requests.total, start.requests.total, elapsed))

	type methodRate struct {
		method string
		rate   float64
	}
	rates := make([]methodRate, 0, len(end.requests.perMethod))
	for method, endValue := range end.requests.perMethod {
		rates = append(rates, methodRate{method, counterRate(endValue, start.requests.perMethod[method], elapsed)})
	}
	slices.SortFunc(rates, func(a, b methodRate) int { return cmp.Compare(b.rate, a.rate) })
	t.Logf("requests per second per method (host and code summed), highest first:")
	for _, mr := range rates {
		t.Logf("  %-8s %9.2f/s", mr.method, mr.rate)
	}

	// The CPU the manager used over the window, in cores.
	t.Logf("manager CPU over the window: %.3f cores (%s)",
		counterRate(end.lines[processCPULine], start.lines[processCPULine], elapsed), processCPULine)

	// The dispatch passes over the window and their mean duration. A manager
	// without the cooldown of #8 exports neither: the missing line is
	// reported, never failed on.
	if _, ok := end.lines[passesLine]; !ok {
		t.Logf("dispatch passes over the window: not exported by this manager")
		return
	}
	passes := end.lines[passesLine] - start.lines[passesLine]
	line := fmt.Sprintf("dispatch passes over the window: %d", int64(passes))
	count := end.lines[tookCountLine] - start.lines[tookCountLine]
	if count > 0 {
		mean := time.Duration((end.lines[tookSumLine] - start.lines[tookSumLine]) / count * float64(time.Second))
		line += fmt.Sprintf(", mean duration %s", mean.Round(time.Microsecond))
	}
	t.Logf("%s", line)
}

// counterRate turns the delta of two counter readings into a rate per
// second. A negative delta (the manager restarted between the samples)
// counts as no traffic.
func counterRate(end, start float64, elapsed time.Duration) float64 {
	if end < start {
		return 0
	}
	return (end - start) / elapsed.Seconds()
}

// deleteLoadTestObjects removes the NodeTests and the Plugin of the load
// scenario and waits until their CheckRuns are gone.
func deleteLoadTestObjects(t *testing.T) {
	t.Helper()
	deleteScenarioObjects(t, loadScenarioLabel, loadPluginName, loadTestPrefix)
}

// deleteScenarioObjects removes the NodeTests that carry label, the Plugin of
// the scenario and every CheckRun of the tests named by prefix, and waits
// until those runs are gone. Deleting the NodeTests deletes their runs
// through the owner reference, so nothing of the scenario survives to
// disturb the scenarios after it.
func deleteScenarioObjects(t *testing.T, label, pluginName, prefix string) {
	t.Helper()
	ctx := context.Background()
	if err := k8sClient.DeleteAllOf(ctx, &nodehealthv1alpha1.NodeTest{},
		client.InNamespace(testNamespace), client.MatchingLabels{label: "true"}); err != nil {
		t.Errorf("deleting the NodeTests of %s: %v", label, err)
	}
	plugin := &nodehealthv1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: pluginName, Namespace: testNamespace}}
	if err := client.IgnoreNotFound(k8sClient.Delete(ctx, plugin)); err != nil {
		t.Errorf("deleting Plugin %s: %v", pluginName, err)
	}
	desc := fmt.Sprintf("the CheckRuns of the %s NodeTests to be gone", prefix)
	waitUntil(t, loadCleanupTimeout, desc, func() (bool, error) {
		counts, err := runPhasesByTestPrefix(ctx, prefix)
		if err != nil {
			return false, err
		}
		return counts.total() == 0, nil
	})
}
