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
	"context"
	"errors"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

// The PluginUpdated event of an image change is recorded after the status
// write that carries the new image (issue #156): a write that fails changes
// nothing, so the retry reads the same status.image, sees the same change and
// would record the same event again - one image change produced one
// PluginUpdated per failed attempt.

// pluginStatusWritesFailWith wraps c so that the first failures status updates
// of a Plugin fail with a fresh copy of newError. It is the Plugin counterpart
// of statusWritesFailWith, which counts the failed writes of a NodeTest.
func pluginStatusWritesFailWith(c client.Client, failures int, newError func() error) client.Client {
	seen := 0
	return intercepting(c, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, cl client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			if _, isPlugin := obj.(*v1alpha1.Plugin); isPlugin && subResource == "status" && seen < failures {
				seen++
				return newError()
			}
			return cl.SubResource(subResource).Update(ctx, obj, opts...)
		},
	})
}

// pluginConflictOnStatus is the error of a Plugin status write that lost an
// optimistic concurrency race.
func pluginConflictOnStatus() error {
	return apierrors.NewConflict(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "plugins"}, "echo", errors.New("another writer moved on"))
}

// An image change whose status write is lost to a conflict is retried: the
// retry writes the status and records PluginUpdated exactly once, with the
// message of today. The controller of main recorded the event before the
// write, so the failed attempt already announced it.
func TestPluginUpdatedWaitsForTheStatusWrite(t *testing.T) {
	ctx := context.Background()
	plugin := echoPlugin("ns")
	plugin.Status.Image = "busybox:1.35"
	c := pluginStatusWritesFailWith(newClient(t, plugin), 1, pluginConflictOnStatus)
	r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(16)}
	key := req("ns", "echo")

	// The first attempt owes the event and loses the write to a conflict: no
	// event was recorded and the status still carries the old image.
	expectReconcile(t, ctx, r, key, ctrl.Result{RequeueAfter: time.Millisecond}, nil)
	requireEvents(t, r.Recorder)
	if got := fetch(t, ctx, c, client.ObjectKeyFromObject(plugin), &v1alpha1.Plugin{}); got.Status.Image != "busybox:1.35" {
		t.Errorf("status.image = %q after the failed write, want busybox:1.35", got.Status.Image)
	}

	// The retry writes the status and records the event once.
	expectReconcile(t, ctx, r, key, ctrl.Result{}, nil)
	requireEvents(t, r.Recorder, `Normal PluginUpdated Image changed from "busybox:1.35" to "busybox:1.36"; the next CheckRun uses the new one`)
	if got := fetch(t, ctx, c, client.ObjectKeyFromObject(plugin), &v1alpha1.Plugin{}); got.Status.Image != "busybox:1.36" {
		t.Errorf("status.image = %q after the retry, want busybox:1.36", got.Status.Image)
	}
}

// A status write that fails with anything but a conflict comes back as an
// error of the reconcile, and no event was recorded: the attempt made no
// change durable, so it says nothing.
func TestPluginUpdatedRecordsNothingWhenTheStatusWriteFails(t *testing.T) {
	ctx := context.Background()
	plugin := echoPlugin("ns")
	plugin.Status.Image = "busybox:1.35"
	c := pluginStatusWritesFailWith(newClient(t, plugin), 100, func() error {
		return apierrors.NewInternalError(errors.New("etcd is having a bad day"))
	})
	r := &PluginReconciler{Client: c, Recorder: record.NewFakeRecorder(16)}

	if _, err := r.Reconcile(ctx, req("ns", "echo")); err == nil {
		t.Fatal("Reconcile() error = nil, want the error of the status write")
	} else if apierrors.IsConflict(err) {
		t.Errorf("Reconcile() error = %v, want one that is not a conflict", err)
	}
	requireEvents(t, r.Recorder)
}
