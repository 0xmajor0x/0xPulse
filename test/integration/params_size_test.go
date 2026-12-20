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
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	nodehealthv1alpha1 "github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// The objects of TestParamsOverTheLimitAreRefusedAtDispatch.
const (
	paramsSizePlugin   = "slow-pass"
	paramsSmallTest    = "params-small"
	paramsBoundaryTest = "params-boundary"
	paramsHugeTest     = "params-huge"
)

// paramsSizeOf returns params whose JSON is total bytes long: one key whose
// value is a string of the length that fills the object up to total (the
// frame {"pad":""} around the value is 10 bytes).
func paramsSizeOf(total int) *runtime.RawExtension {
	return &runtime.RawExtension{Raw: []byte(`{"pad":"` + strings.Repeat("a", total-10) + `"}`)}
}

// waitForTestReady waits until the NodeTest controller has reconciled the test
// and reports it Ready. The dispatcher reads NodeTests and Plugins from the
// same manager cache as the controller (T8), so a CheckRun created in the
// window before the objects reach that cache is refused as TestNotFound or
// PluginNotFound - a refusal that never adopts the run, which then outlives
// its NodeTest. The wait keeps every run of the scenario out of that window.
func waitForTestReady(t *testing.T, name string) {
	t.Helper()
	key := types.NamespacedName{Namespace: testNamespace, Name: name}
	waitUntil(t, defaultWaitTimeout, fmt.Sprintf("NodeTest %s to be reconciled and Ready", name), func() (bool, error) {
		var nt nodehealthv1alpha1.NodeTest
		if err := k8sClient.Get(context.Background(), key, &nt); err != nil {
			return false, err
		}
		for i := range nt.Status.Conditions {
			// The type of the Ready condition of the NodeTest controller.
			if nt.Status.Conditions[i].Type == "Ready" && nt.Status.Conditions[i].Status == metav1.ConditionTrue {
				return true, nil
			}
		}
		return false, nil
	})
}

// TestParamsOverTheLimitAreRefusedAtDispatch pins the size cap of the Input
// (#78). The whole params object travels in NHE_INPUT, one environment string
// of the plugin container, and Linux starts no process with an environment
// string beyond MAX_ARG_STRLEN (128 KiB). The engine refuses an Input over
// engine.MaxParamsBytes (64 KiB) at dispatch, so the run with oversized params
// ends Error/InvalidParams with the size in the message, without ever being
// dispatched and without a Pod, while a params just under the limit still
// reaches the plugin and passes. Against a manager without the cap the
// refused run is dispatched instead (startedTime is set) and ends with the
// waiting reason of the kubelet, which names neither params nor size.
func TestParamsOverTheLimitAreRefusedAtDispatch(t *testing.T) {
	ctx := context.Background()
	w1 := readyWorkerNodes(t)[0]

	createPlugin(t, &nodehealthv1alpha1.Plugin{
		ObjectMeta: metav1.ObjectMeta{Name: paramsSizePlugin},
		Spec: nodehealthv1alpha1.PluginSpec{
			Pod: nodehealthv1alpha1.PluginPod{
				Image:   busyboxImage,
				Command: []string{"sh", "-c"},
				// The sleep keeps the Pod of a run that was dispatched
				// wrongly (a manager without the cap) alive long enough for
				// the scenario to see it; the Pass line comes after it.
				Args: []string{`sleep 30; echo '{"status":"Pass","summary":"ok","metrics":{"answers":1}}'`},
			},
		},
	})

	// The boundary size: the largest params whose Input still reaches the
	// plugin, computed here with engine.BuildInput on a run shaped like the
	// real one. The deadline, the name and the UID of the run the engine
	// builds differ from the fake one by a few bytes, so the estimate keeps
	// 256 bytes of room, and the assert checks the result is under the limit.
	probe := &nodehealthv1alpha1.CheckRun{
		ObjectMeta: metav1.ObjectMeta{Name: paramsBoundaryTest, Namespace: testNamespace},
		Spec: nodehealthv1alpha1.CheckRunSpec{
			Test: paramsBoundaryTest, Node: w1, Trigger: nodehealthv1alpha1.TriggerManual,
		},
	}
	fakePlugin := &nodehealthv1alpha1.Plugin{ObjectMeta: metav1.ObjectMeta{Name: paramsSizePlugin}}
	inputSize := func(params *runtime.RawExtension) int {
		fake := &nodehealthv1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Name: paramsBoundaryTest, Namespace: testNamespace},
			Spec:       nodehealthv1alpha1.NodeTestSpec{Plugin: paramsSizePlugin, Params: params},
		}
		in, err := engine.BuildInput(probe, fake, fakePlugin, time.Now())
		if err != nil {
			t.Fatalf("building the Input of params of %d bytes: %v", len(params.Raw), err)
		}
		raw, err := in.JSON()
		if err != nil {
			t.Fatalf("marshaling the Input of params of %d bytes: %v", len(params.Raw), err)
		}
		return len(raw)
	}
	boundary := engine.MaxParamsBytes - 256 - inputSize(paramsSizeOf(10))
	if got := inputSize(paramsSizeOf(boundary)); got >= engine.MaxParamsBytes {
		t.Fatalf("the boundary params of %d bytes build an Input of %d bytes, want it under the limit of %d",
			boundary, got, engine.MaxParamsBytes)
	}
	t.Logf("the boundary params are %d bytes as JSON; the Input they build stays under the limit of %d",
		boundary, engine.MaxParamsBytes)

	for _, size := range []struct {
		name   string
		params *runtime.RawExtension
	}{
		{name: paramsSmallTest, params: paramsSizeOf(16 << 10)},
		{name: paramsBoundaryTest, params: paramsSizeOf(boundary)},
		{name: paramsHugeTest, params: paramsSizeOf(200 << 10)},
	} {
		createNodeTest(t, &nodehealthv1alpha1.NodeTest{
			ObjectMeta: metav1.ObjectMeta{Name: size.name},
			Spec: nodehealthv1alpha1.NodeTestSpec{
				Plugin:        paramsSizePlugin,
				Schedule:      "@every 1h",
				DeferFirstRun: true,
				NodeSelector:  map[string]string{"kubernetes.io/hostname": w1},
				Params:        size.params,
			},
		})
		waitForTestReady(t, size.name)
	}
	t.Cleanup(func() {
		for _, name := range []string{paramsSmallTest, paramsBoundaryTest, paramsHugeTest} {
			orphan := &nodehealthv1alpha1.NodeTest{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: name}}
			_ = client.IgnoreNotFound(k8sClient.Delete(context.Background(), orphan))
		}
		// The runs are owned by their NodeTests, so the garbage collector
		// removes them; nothing of the scenario may outlive it.
		waitUntil(t, defaultWaitTimeout, "the CheckRuns of the params-size NodeTests to be gone", func() (bool, error) {
			var runs nodehealthv1alpha1.CheckRunList
			if err := k8sClient.List(ctx, &runs, client.InNamespace(testNamespace)); err != nil {
				return false, err
			}
			for i := range runs.Items {
				switch runs.Items[i].Spec.Test {
				case paramsSmallTest, paramsBoundaryTest, paramsHugeTest:
					return false, nil
				}
			}
			return true, nil
		})
	})

	// overTheLimit creates the manual run of a NodeTest and returns it final.
	overTheLimit := func(runName, testName string) *nodehealthv1alpha1.CheckRun {
		t.Helper()
		createCheckRun(t, &nodehealthv1alpha1.CheckRun{
			ObjectMeta: metav1.ObjectMeta{Name: runName},
			Spec: nodehealthv1alpha1.CheckRunSpec{
				Test: testName, Node: w1, Trigger: nodehealthv1alpha1.TriggerManual,
			},
		})
		return waitForRunFinal(t, runName, defaultWaitTimeout)
	}

	t.Run("200 KiB is refused at dispatch", func(t *testing.T) {
		run := overTheLimit("params-huge-run", paramsHugeTest)
		if run.Status.Phase != nodehealthv1alpha1.CheckRunError || run.Status.Reason != engine.ReasonInvalidParams {
			t.Fatalf("got %s/%s, want Error/%s", run.Status.Phase, run.Status.Reason, engine.ReasonInvalidParams)
		}
		if run.Status.StartedTime != nil {
			t.Errorf("startedTime = %v, want nil: the run was refused before it was dispatched", run.Status.StartedTime)
		}
		if !strings.Contains(run.Status.Message, "bytes as JSON") ||
			!strings.Contains(run.Status.Message, fmt.Sprintf("%d", engine.MaxParamsBytes)) {
			t.Errorf("message = %q, want it to name the size of the Input and the limit %d",
				run.Status.Message, engine.MaxParamsBytes)
		}
		var pod corev1.Pod
		key := types.NamespacedName{Namespace: testNamespace, Name: engine.PodName(run.UID, run.Namespace, run.Name)}
		switch err := k8sClient.Get(ctx, key, &pod); {
		case err == nil:
			t.Errorf("the plugin Pod %s of the refused run exists, want none", pod.Name)
		case !apierrors.IsNotFound(err):
			t.Errorf("getting the plugin Pod of the refused run: %v", err)
		}
	})

	t.Run("16 KiB reaches the plugin", func(t *testing.T) {
		run := overTheLimit("params-small-run", paramsSmallTest)
		if run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
			t.Fatalf("got %s/%s (message %q), want Succeeded", run.Status.Phase, run.Status.Reason, run.Status.Message)
		}
	})

	t.Run("just under the limit reaches the plugin", func(t *testing.T) {
		run := overTheLimit("params-boundary-run", paramsBoundaryTest)
		if run.Status.Phase != nodehealthv1alpha1.CheckRunSucceeded {
			t.Fatalf("got %s/%s (message %q), want Succeeded", run.Status.Phase, run.Status.Reason, run.Status.Message)
		}
	})
}
