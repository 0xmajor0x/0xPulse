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

package controller

import (
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// Field indexes the controllers list by. They are registered on the manager
// cache in cmd/main.go and on the fake client in unit tests.
const (
	// CheckRunTestIndex lists CheckRuns by spec.test within a namespace.
	CheckRunTestIndex = "spec.test"
	// CheckRunPhaseIndex lists CheckRuns by status.phase across namespaces.
	CheckRunPhaseIndex = "status.phase"
	// CheckRunNodeIndex lists CheckRuns by spec.node across namespaces.
	CheckRunNodeIndex = "spec.node"
	// NodeTestPluginIndex lists NodeTests by spec.plugin within a namespace.
	NodeTestPluginIndex = "spec.plugin"
)

// IndexCheckRunTest extracts spec.test of a CheckRun.
func IndexCheckRunTest(obj client.Object) []string {
	run, ok := obj.(*v1alpha1.CheckRun)
	if !ok || run.Spec.Test == "" {
		return nil
	}
	return []string{run.Spec.Test}
}

// IndexCheckRunPhase extracts status.phase of a CheckRun. A run whose status
// was never written counts as Pending.
func IndexCheckRunPhase(obj client.Object) []string {
	run, ok := obj.(*v1alpha1.CheckRun)
	if !ok {
		return nil
	}
	phase := run.Status.Phase
	if phase == "" {
		phase = v1alpha1.CheckRunPending
	}
	return []string{string(phase)}
}

// IndexCheckRunNode extracts spec.node of a CheckRun.
func IndexCheckRunNode(obj client.Object) []string {
	run, ok := obj.(*v1alpha1.CheckRun)
	if !ok || run.Spec.Node == "" {
		return nil
	}
	return []string{run.Spec.Node}
}

// IndexNodeTestPlugin extracts spec.plugin of a NodeTest.
func IndexNodeTestPlugin(obj client.Object) []string {
	test, ok := obj.(*v1alpha1.NodeTest)
	if !ok || test.Spec.Plugin == "" {
		return nil
	}
	return []string{test.Spec.Plugin}
}

// requeueOnConflict turns an optimistic concurrency conflict into an
// immediate requeue. Conflicts are routine: a reconcile that follows right
// after a status update may still read the previous version from the informer
// cache, and the retry then sees the fresh object.
func requeueOnConflict(result ctrl.Result, err error) (ctrl.Result, error) {
	if apierrors.IsConflict(err) {
		return ctrl.Result{RequeueAfter: time.Millisecond}, nil
	}
	return result, err
}
