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

// Command manager runs node-health-engine: it schedules NodeTests, queues
// their CheckRuns and launches the plugin Pods on the nodes under test.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	// Import all Kubernetes client auth plugins (e.g. Azure, GCP, OIDC, etc.)
	// to ensure that exec-entrypoint and run can make use of them.
	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/discovery"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/controller"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
	// +kubebuilder:scaffold:imports
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(nodehealthv1alpha1.AddToScheme(scheme))
	// +kubebuilder:scaffold:scheme
}

func main() {
	var tlsOpts []func(*tls.Config)
	flags, err := parseFlags(flag.CommandLine, os.Args[1:])
	if err != nil {
		// flag.CommandLine parses with ExitOnError: it has printed the
		// problem and the usage and exited before Parse returns. Only a
		// FlagSet of its own lands here.
		os.Exit(2)
	}

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&flags.zapOpts)))

	// if the enable-http2 flag is false (the default), http/2 should be disabled
	// due to its vulnerabilities. More specifically, disabling http/2 will
	// prevent from being vulnerable to the HTTP/2 Stream Cancellation and
	// Rapid Reset CVEs. For more information see:
	// - https://github.com/advisories/GHSA-qppj-fm5r-hxr3
	// - https://github.com/advisories/GHSA-4374-p667-pc8b
	disableHTTP2 := func(c *tls.Config) {
		setupLog.Info("Disabling HTTP/2")
		c.NextProtos = []string{"http/1.1"}
	}

	if !flags.enableHTTP2 {
		tlsOpts = append(tlsOpts, disableHTTP2)
	}

	// Metrics endpoint is enabled in 'config/default/kustomization.yaml'. The Metrics options configure the server.
	// More info:
	// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/server
	// - https://book.kubebuilder.io/reference/metrics.html
	metricsServerOptions := metricsserver.Options{
		BindAddress:   flags.metricsAddr,
		SecureServing: flags.secureMetrics,
		TLSOpts:       tlsOpts,
	}

	if flags.secureMetrics {
		// FilterProvider is used to protect the metrics endpoint with authn/authz.
		// These configurations ensure that only authorized users and service accounts
		// can access the metrics endpoint. The RBAC are configured in 'config/rbac/kustomization.yaml'. More info:
		// https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.0/pkg/metrics/filters#WithAuthenticationAndAuthorization
		metricsServerOptions.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	if len(flags.metricsCertPath) > 0 {
		setupLog.Info("Initializing metrics certificate watcher using provided certificates",
			"metrics-cert-path", flags.metricsCertPath, "metrics-cert-name", flags.metricsCertName,
			"metrics-cert-key", flags.metricsCertKey)

		metricsServerOptions.CertDir = flags.metricsCertPath
		metricsServerOptions.CertName = flags.metricsCertName
		metricsServerOptions.KeyName = flags.metricsCertKey
	}

	managerOpts := managerOptions(metricsServerOptions, flags.probeAddr, flags.enableLeaderElection)
	cfg := ctrl.GetConfigOrDie()
	logServerVersion(context.Background(), cfg)

	mgr, err := ctrl.NewManager(cfg, managerOpts)
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	// Field indexes have to exist before the controllers list by them.
	indexCtx, cancelIndex := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelIndex()
	indexes := []struct {
		object  client.Object
		field   string
		extract client.IndexerFunc
	}{
		{&nodehealthv1alpha1.CheckRun{}, controller.CheckRunTestIndex, controller.IndexCheckRunTest},
		{&nodehealthv1alpha1.CheckRun{}, controller.CheckRunPhaseIndex, controller.IndexCheckRunPhase},
		{&nodehealthv1alpha1.CheckRun{}, controller.CheckRunNodeIndex, controller.IndexCheckRunNode},
		{&nodehealthv1alpha1.NodeTest{}, controller.NodeTestPluginIndex, controller.IndexNodeTestPlugin},
	}
	for _, index := range indexes {
		if err := mgr.GetFieldIndexer().IndexField(indexCtx, index.object, index.field, index.extract); err != nil {
			setupLog.Error(err, "Failed to register field index", "field", index.field)
			os.Exit(1)
		}
	}

	if flags.pprofAddr != "" {
		if err := mgr.Add(newDebugServer(flags.pprofAddr)); err != nil {
			setupLog.Error(err, "Failed to set up pprof server")
			os.Exit(1)
		}
	}

	//nolint:staticcheck // client-go EventRecorder matches record.NewFakeRecorder in unit tests
	recorder := mgr.GetEventRecorderFor("node-health-engine")

	if err := (&controller.PluginReconciler{
		Client:   mgr.GetClient(),
		Recorder: recorder,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "Plugin")
		os.Exit(1)
	}
	if err := (&controller.NodeTestReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: recorder,
	}).SetupWithManager(mgr, flags.testConcurrency); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "NodeTest")
		os.Exit(1)
	}
	if err := (&controller.CheckRunReconciler{
		Client:               mgr.GetClient(),
		Scheme:               mgr.GetScheme(),
		Recorder:             recorder,
		APIReader:            mgr.GetAPIReader(),
		MaxConcurrentRuns:    flags.maxConcurrentRuns,
		MaxConcurrentPerNode: flags.maxConcurrentPerNode,
		PodStartTimeout:      flags.podStartTimeout,
		KeepFailedPods:       flags.keepFailedPods,
		ManualTargetsOnly:    flags.manualRunsTargetsOnly,
	}).SetupWithManager(mgr, flags.runConcurrency); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "CheckRun")
		os.Exit(1)
	}
	if err := (&controller.NodeHealthReconciler{
		Client:   mgr.GetClient(),
		Scheme:   mgr.GetScheme(),
		Recorder: recorder,
	}).SetupWithManager(mgr, flags.healthConcurrency); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "NodeHealth")
		os.Exit(1)
	}
	// +kubebuilder:scaffold:builder

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager",
		"maxConcurrentRuns", flags.maxConcurrentRuns,
		"maxConcurrentPerNode", flags.maxConcurrentPerNode,
		"podStartTimeout", flags.podStartTimeout.String(),
	)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

// managerFlags carries every value the command line sets. It is not usable
// in its zero form: build it with parseFlags.
type managerFlags struct {
	metricsAddr           string
	metricsCertPath       string
	metricsCertName       string
	metricsCertKey        string
	enableLeaderElection  bool
	probeAddr             string
	secureMetrics         bool
	enableHTTP2           bool
	pprofAddr             string
	maxConcurrentRuns     int
	maxConcurrentPerNode  int
	podStartTimeout       time.Duration
	keepFailedPods        bool
	manualRunsTargetsOnly bool
	testConcurrency       int
	runConcurrency        int
	healthConcurrency     int
	zapOpts               zap.Options
}

// parseFlags registers every flag of the manager on fs, zap's five included
// (zap.Options.BindFlags), parses args and returns the values. main passes
// flag.CommandLine, which parses with ExitOnError: on a bad flag it prints
// the problem and the usage and exits, exactly as flag.Parse did before the
// registration moved here. A caller with a FlagSet of its own gets the parse
// error back.
func parseFlags(fs *flag.FlagSet, args []string) (*managerFlags, error) {
	f := &managerFlags{}
	fs.StringVar(&f.metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to. "+
		"Use :8443 for HTTPS or :8080 for HTTP, or leave as 0 to disable the metrics service.")
	fs.StringVar(&f.probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	fs.BoolVar(&f.enableLeaderElection, "leader-elect", false,
		"Enable leader election for controller manager. "+
			"Enabling this will ensure there is only one active controller manager.")
	fs.BoolVar(&f.secureMetrics, "metrics-secure", true,
		"If set, the metrics endpoint is served securely via HTTPS. Use --metrics-secure=false to use HTTP instead.")
	fs.BoolVar(&f.enableHTTP2, "enable-http2", false,
		"If set, HTTP/2 will be enabled for the metrics server")
	fs.StringVar(&f.pprofAddr, "pprof-bind-address", "",
		"The address the pprof endpoint binds to. Leave empty to disable pprof.")
	fs.StringVar(&f.metricsCertPath, "metrics-cert-path", "",
		"The directory that contains the metrics server certificate.")
	fs.StringVar(&f.metricsCertName, "metrics-cert-name", "tls.crt", "The name of the metrics server certificate file.")
	fs.StringVar(&f.metricsCertKey, "metrics-cert-key", "tls.key", "The name of the metrics server key file.")

	// Queue and executor settings. The limits are the queue: CheckRuns wait
	// in Pending until a slot is free.
	fs.IntVar(&f.maxConcurrentRuns, "max-concurrent-runs", 20,
		"Maximum number of CheckRuns running at the same time across all NodeTests. 0 means unlimited.")
	fs.IntVar(&f.maxConcurrentPerNode, "max-concurrent-per-node", 2,
		"Maximum number of CheckRuns running at the same time on one node. 0 means unlimited.")
	fs.DurationVar(&f.podStartTimeout, "pod-start-timeout", 30*time.Second,
		"How long a plugin Pod may take to start its container before the CheckRun fails as stuck.")
	fs.BoolVar(&f.keepFailedPods, "keep-failed-pods", false,
		"Keep the plugin Pods of CheckRuns that did not succeed, for debugging. They are removed with the CheckRun.")
	registerManualRunsTargetsOnly(fs, &f.manualRunsTargetsOnly)
	fs.IntVar(&f.testConcurrency, "nodetest-concurrency", 4, "Number of NodeTests reconciled in parallel.")
	fs.IntVar(&f.runConcurrency, "checkrun-concurrency", 8, "Number of CheckRuns reconciled in parallel.")
	fs.IntVar(&f.healthConcurrency, "nodehealth-concurrency", 4, "Number of NodeHealths reconciled in parallel.")

	// Development is false on purpose: controller-runtime registers
	// --zap-devel with the value of this option as the default of the flag,
	// so the option is what a plain command line resolves to. The manager
	// therefore logs in production mode (JSON at Info, stack traces from
	// Error), and only --zap-devel turns development mode on.
	f.zapOpts = zap.Options{
		Development: false,
	}
	f.zapOpts.BindFlags(fs)
	err := fs.Parse(args)
	return f, err
}

// flagManualRunsTargetsOnly is the flag that keeps runs created by hand on
// the nodes their NodeTest targets.
const flagManualRunsTargetsOnly = "manual-runs-targets-only"

// registerManualRunsTargetsOnly registers the flag on fs. It is off by
// default: an installation keeps the right to probe any node with a manual
// CheckRun until it opts in.
func registerManualRunsTargetsOnly(fs *flag.FlagSet, target *bool) {
	fs.BoolVar(target, flagManualRunsTargetsOnly, false,
		"End a manually created CheckRun as Error/NodeNotTargeted when its node is not a target of its NodeTest "+
			"(excludeNodes, a control-plane node with includeControlPlane false, or a nodeSelector miss), "+
			"instead of running the plugin there.")
}

// gracefulShutdownTimeout is how long the manager waits for its runnables to
// stop before it releases its lease and exits. A manager that is asked to stop
// stops its runnables first and releases its lease last: controller-runtime
// v0.25.0 cancels the leader election in a deferred call of
// engageStopProcedure (pkg/manager/internal.go), once the runnables stopped or
// this timeout expired. Its default of 30 s is longer than the 10 s the kubelet
// gives the Pod, so a manager whose runnables were slow to stop was killed
// before it released, and its successor had to wait for the lease to expire
// (15 s, plus up to two polls of 2 to 4.4 s). The manager therefore does not
// wait at all: it releases at once and leaves the whole grace period of its
// Pod to the release, which client-go bounds by the renew deadline (10 s by
// default). Nothing is lost by not waiting: the same stop procedure cancels
// the contexts of the runnables, and a reconcile that is cut short ends no
// differently from one cut short by a crash, which the controllers survive.
const gracefulShutdownTimeout = time.Duration(0)

// managerOptions returns the options of the manager.
func managerOptions(metrics metricsserver.Options, probeAddr string, enableLeaderElection bool) ctrl.Options {
	return ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metrics,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       "b0f3540e.nodehealth.io",
		// A manager that shuts down hands its lease over at once, instead
		// of letting its successor wait for the lease to expire.
		LeaderElectionReleaseOnCancel: true,
		GracefulShutdownTimeout:       new(gracefulShutdownTimeout),
	}
}

// serverVersionTimeout bounds the single read of the API server version at
// startup: a discovery call that does not answer within 10 s must not delay
// the start of the manager any longer.
const serverVersionTimeout = 10 * time.Second

// couldNotReadServerVersion is the line the manager logs when the version of
// the API server cannot be read.
const couldNotReadServerVersion = "Could not read the Kubernetes server version"

// logServerVersion reads the version of the API server cfg points at once
// and logs it against the minors the engine supports
// (engine.SupportedKubernetesMinors), bounded to serverVersionTimeout. A
// server outside the minors is logged with the message that says so, and
// nothing else happens: the list is a statement of support, not a gate, and
// the manager keeps running. When the version cannot be read, one line
// carries the error and the manager starts anyway. The function never exits
// and never retries.
func logServerVersion(ctx context.Context, cfg *rest.Config) {
	ctx, cancel := context.WithTimeout(ctx, serverVersionTimeout)
	defer cancel()
	discoveryClient, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		setupLog.Info(couldNotReadServerVersion, "error", err)
		return
	}
	version, err := discoveryClient.ServerVersionWithContext(ctx)
	if err != nil {
		setupLog.Info(couldNotReadServerVersion, "error", err)
		return
	}
	// version.Info.GitVersion is a string: a server that leaves it out reads
	// as the empty string here, which CheckKubernetesVersion reports as a
	// version it cannot read.
	gitVersion := version.GitVersion
	ok, message := engine.CheckKubernetesVersion(gitVersion, engine.SupportedKubernetesMinors)
	if !ok {
		setupLog.Info(message, "gitVersion", gitVersion, "supported", engine.SupportedKubernetesMinors)
		return
	}
	setupLog.Info("Kubernetes server version", "gitVersion", gitVersion, "supported", engine.SupportedKubernetesMinors)
}

// newDebugServer serves pprof on addr. It runs on every replica, not only
// on the leader, because profiling the followers is useful too.
func newDebugServer(addr string) *debugServer {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return &debugServer{addr: addr, handler: mux}
}

type debugServer struct {
	addr    string
	handler http.Handler
}

// Start implements manager.Runnable.
func (s *debugServer) Start(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.addr)
	if err != nil {
		return err
	}
	server := &http.Server{Handler: s.handler, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// NeedLeaderElection implements manager.LeaderElectionRunnable.
func (s *debugServer) NeedLeaderElection() bool {
	return false
}
