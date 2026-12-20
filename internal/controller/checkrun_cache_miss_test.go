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
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/internal/engine"
)

// A run that reaches the dispatcher before its NodeTest or Plugin is in the
// informer cache - one apply with both objects, more easily when the object
// is large - used to be refused for good, because the miss of the cache was
// taken for a deletion (#100). The dispatcher now confirms a miss with one
// read straight from the API server before it refuses: these tests give the
// cached client an interceptor that answers NotFound and the reconciler a
// plain fake client as APIReader. newRunReconciler sets the reader to the
// wrapped client, so every scenario that needs another reader or none sets
// it through mutate.

// missingOnce wraps c so that the first Get of the type of proto at key
// answers NotFound, the way the informer cache does while the object is
// still on its way from the API server, and reads from the store from then
// on: the cache has caught up. The type is compared through reflect, since a
// %T of an object names the package it was declared in (v1), not the alias
// of the import (corev1). The executor reads the same objects through the
// same client on every pass, so the miss has to end somewhere; only the
// lookups of the dispatcher are under test here.
func missingOnce(c client.Client, key client.ObjectKey, proto client.Object, resource schema.GroupResource) client.WithWatch {
	var missed bool
	want := reflect.TypeOf(proto)
	return intercepting(c, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, got client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if got == key && reflect.TypeOf(obj) == want && !missed {
				missed = true
				return apierrors.NewNotFound(resource, key.Name)
			}
			return cl.Get(ctx, got, obj, opts...)
		},
	})
}

func TestCheckRunConfirmsAMissOfTheCacheWithTheAPIServer(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	nodeTestGR := v1alpha1.GroupVersion.WithResource("nodetests").GroupResource()
	pluginGR := v1alpha1.GroupVersion.WithResource("plugins").GroupResource()
	nodeGR := corev1.SchemeGroupVersion.WithResource("nodes").GroupResource()

	t.Run("a NodeTest that only the API server has is dispatched", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
		run := probeOf("t", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), test, run)
		c := missingOnce(underlying, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{}, nodeTestGR)
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.APIReader = underlying })

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, underlying, "ns", 1)
		// Not refused, so no Warning went out.
		requireEvents(t, r.Recorder)
	})

	t.Run("a Plugin that only the API server has is dispatched", func(t *testing.T) {
		run := probeOf("t", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		c := missingOnce(underlying, client.ObjectKey{Namespace: "ns", Name: "echo"}, &v1alpha1.Plugin{}, pluginGR)
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.APIReader = underlying })

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, underlying, "ns", 1)
		requireEvents(t, r.Recorder)
	})

	t.Run("a Node that only the API server has does not refuse the manual run", func(t *testing.T) {
		run := manualRun("probe", "w1", v1alpha1.TriggerManual)
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
		c := missingOnce(underlying, client.ObjectKey{Name: "w1"}, &corev1.Node{}, nodeGR)
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			withTargetsOnly(r)
			r.APIReader = underlying
		})

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, underlying, "ns", 1)
		requireEvents(t, r.Recorder)
	})

	t.Run("a NodeTest the API server does not have either is refused once", func(t *testing.T) {
		run := probeOf("gone", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), run)
		c, counted := countWritesOf(underlying, "probe")
		// The cache does not have the NodeTest, and neither does the API
		// server the reader stands for: a deletion, and the refusal of today.
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			r.APIReader = newClient(t, node("w1", nil), echoPlugin("ns"))
		})

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		refused := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonTestNotFound)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonTestNotFound)
		if refused.Status.StartedTime != nil {
			t.Errorf("the refused run was dispatched: startedTime %s", refused.Status.StartedTime)
		}
		requirePods(t, ctx, underlying, "ns", 0)
		// One status write. No owner patch follows this refusal: the NodeTest
		// is gone, so there is nothing to adopt the run into.
		if want := (writes{patch: 0, status: 1}); *counted != want {
			t.Fatalf("writes = %+v, want %+v: the refusal is one status write", *counted, want)
		}

		// The reconcile the status write woke finds the run final, and writes
		// nothing: the refusal happened once.
		expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{}, nil)
		if want := (writes{patch: 0, status: 1}); *counted != want {
			t.Errorf("writes = %+v after the second reconcile, want %+v", *counted, want)
		}
	})

	t.Run("a Plugin the API server does not have either is refused once", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.Plugin = "gone" })
		run := probeOf("t", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), test, run)
		c, counted := countWritesOf(underlying, "probe")
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			r.APIReader = newClient(t, node("w1", nil))
		})

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		refused := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonPluginNotFound)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonPluginNotFound)
		if refused.Status.StartedTime != nil {
			t.Errorf("the refused run was dispatched: startedTime %s", refused.Status.StartedTime)
		}
		requirePods(t, ctx, underlying, "ns", 0)
		if want := (writes{patch: 1, status: 1}); *counted != want {
			t.Errorf("writes = %+v, want %+v", *counted, want)
		}
	})

	t.Run("a Node the API server does not have either is refused with the note", func(t *testing.T) {
		run := manualRun("probe", "ghost", v1alpha1.TriggerManual)
		underlying := newClient(t, echoPlugin("ns"), newTest("ns", "t", nil), run)
		c, counted := countWritesOf(underlying, "probe")
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			withTargetsOnly(r)
			r.APIReader = newClient(t)
		})

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		refused := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonNodeNotTargeted)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonNodeNotTargeted)
		if !strings.Contains(refused.Status.Message, "(the engine does not know the node)") {
			t.Errorf("message = %q, want the note that only a NotFound of the API server writes", refused.Status.Message)
		}
		if want := (writes{patch: 1, status: 1}); *counted != want {
			t.Errorf("writes = %+v, want %+v", *counted, want)
		}
	})

	t.Run("an error of the API reader comes back and keeps the run Pending", func(t *testing.T) {
		run := probeOf("t", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), run)
		// The cache does not have the NodeTest yet, and the confirming read
		// through the API server fails: nothing is decided, the run waits for
		// its next tick.
		c := missingOnce(underlying, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{}, nodeTestGR)
		c, counted := countWritesOf(c, "probe")
		reader := intercepting(newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil)), interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.NodeTest); ok && key.Name == "t" {
					return errAPIDown
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.APIReader = reader })

		expectReconcile(t, ctx, r, req("ns", "probe"), ctrl.Result{}, errAPIDown)

		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunPending, "")
		requireEvents(t, r.Recorder)
		if *counted != (writes{}) {
			t.Errorf("writes = %+v, want none: a failed read decides nothing", *counted)
		}
		requirePods(t, ctx, underlying, "ns", 0)
	})

	t.Run("without an APIReader the miss of the cache refuses as today", func(t *testing.T) {
		run := probeOf("gone", "w1")
		underlying := newClient(t, node("w1", nil), echoPlugin("ns"), run)
		c, counted := countWritesOf(underlying, "probe")
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			r.APIReader = nil // the nil of a reconciler built by hand
		})

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonTestNotFound)
		requireEvents(t, r.Recorder, "Warning "+engine.ReasonTestNotFound)
		// No owner patch: the NodeTest is gone, so there is nothing to adopt
		// the run into.
		if want := (writes{patch: 0, status: 1}); *counted != want {
			t.Errorf("writes = %+v, want %+v", *counted, want)
		}
	})

	// The object only the API server has is put into the cache of the pass:
	// a second run of the same NodeTest in the same pass is served from that
	// entry instead of being read, and confirmed, again.
	t.Run("the confirmed NodeTest is shared by the runs of one pass", func(t *testing.T) {
		test := newTest("ns", "t", func(test *v1alpha1.NodeTest) { test.Spec.DeferFirstRun = true })
		first := probeOf("t", "w1")
		second := queued("ns", "second", "t", "w2", first.CreationTimestamp.Add(time.Second))
		underlying := newClient(t, node("w1", nil), node("w2", nil), echoPlugin("ns"), test, first, second)
		c := missingOnce(underlying, client.ObjectKey{Namespace: "ns", Name: "t"}, &v1alpha1.NodeTest{}, nodeTestGR)
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.APIReader = underlying })

		expectReconcile(t, ctx, r, req("ns", "probe"), ticked, nil)

		// One pass admitted both runs; the second one gets its Pod on the
		// reconcile of its own.
		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(first), v1alpha1.CheckRunRunning, "")
		requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(second), v1alpha1.CheckRunRunning, "")
		requirePods(t, ctx, underlying, "ns", 1)
		requireEvents(t, r.Recorder)
	})
}

// A final run without a controller owner is adopted once more by the
// reconcile that the status write woke (adoptFinal). The NodeTest is read
// through the same confirming read as at dispatch: a test that only the API
// server has adopts the run all the same, and only a test that is gone on
// both ends leaves the run ownerless, without a write.
func TestAdoptFinalConfirmsAMissOfTheCacheWithTheAPIServer(t *testing.T) {
	ctx := context.Background()

	t.Run("the NodeTest that only the API reader has adopts the run", func(t *testing.T) {
		run := finishedRun("ns", "final", "w1", time.Now(), v1alpha1.CheckRunSucceeded)
		// The cache does not have the NodeTest; the API server the reader
		// stands for does.
		underlying := newClient(t, echoPlugin("ns"), run)
		c, counted := countWritesOf(underlying, "final")
		test := newTest("ns", "t", nil)
		test.UID = "uid-test"
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			r.APIReader = newClient(t, node("w1", nil), test)
		})

		expectReconcile(t, ctx, r, req("ns", "final"), ctrl.Result{}, nil)

		got := fetch(t, ctx, underlying, client.ObjectKeyFromObject(run), &v1alpha1.CheckRun{})
		if !metav1.IsControlledBy(got, test) {
			t.Errorf("ownerReferences of the final run = %+v, want the NodeTest as controller", got.OwnerReferences)
		}
		if want := (writes{patch: 1, status: 0}); *counted != want {
			t.Errorf("writes = %+v, want %+v: the adoption is one owner patch, the status is never touched", *counted, want)
		}
	})

	t.Run("a NodeTest that is gone on both ends leaves the run ownerless", func(t *testing.T) {
		run := finishedRun("ns", "final", "w1", time.Now(), v1alpha1.CheckRunSucceeded)
		underlying := newClient(t, echoPlugin("ns"), run)
		c, counted := countWritesOf(underlying, "final")
		r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) {
			r.APIReader = newClient(t, node("w1", nil))
		})

		expectReconcile(t, ctx, r, req("ns", "final"), ctrl.Result{}, nil)

		got := fetch(t, ctx, underlying, client.ObjectKeyFromObject(run), &v1alpha1.CheckRun{})
		if len(got.OwnerReferences) != 0 {
			t.Errorf("ownerReferences = %+v, want none: nothing can adopt the run", got.OwnerReferences)
		}
		if *counted != (writes{}) {
			t.Errorf("writes = %+v, want none", *counted)
		}
	})
}

// The executor confirms a miss of the cache with the API server too (#137).
// A Running run whose NodeTest or Plugin is still on its way into the cache -
// widest on the path #100 made, where the dispatch confirmed the object with
// the API server, started the run, and the same pass reads the object again -
// used to be finished as TestNotFound or PluginNotFound with a Pod that was
// never created. These tests make the cache answer NotFound for the first
// read of the object and give the reconciler a reader of its own: the run
// goes on, and only a NotFound of both ends finishes it, with the phase, the
// reason and the message of today. The first two cases fail on main without
// the fix.
func TestExecuteConfirmsAMissOfTheCacheWithTheAPIServer(t *testing.T) {
	ctx := context.Background()
	ticked := ctrl.Result{RequeueAfter: watchInterval}
	nodeTestGR := v1alpha1.GroupVersion.WithResource("nodetests").GroupResource()
	pluginGR := v1alpha1.GroupVersion.WithResource("plugins").GroupResource()

	for _, tc := range []struct {
		name      string
		missKey   client.ObjectKey
		missProto client.Object
		missGR    schema.GroupResource
		// reader is the API server the confirming read asks once the cache
		// has answered NotFound.
		reader  func(t *testing.T) client.Reader
		want    ctrl.Result
		wantErr error
		verify  func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes)
	}{
		{
			name:      "a NodeTest that only the API server has does not finish the run",
			missKey:   client.ObjectKey{Namespace: "ns", Name: "t"},
			missProto: &v1alpha1.NodeTest{},
			missGR:    nodeTestGR,
			reader: func(t *testing.T) client.Reader {
				return newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil))
			},
			want: ticked,
			verify: func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes) {
				got := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
				if got.Status.Attempts != 1 {
					t.Errorf("attempts = %d, want 1: the reconcile went on to the Pod", got.Status.Attempts)
				}
				requirePods(t, ctx, underlying, "ns", 1)
				requireEvents(t, r.Recorder)
				if want := (writes{patch: 1, status: 1}); *counted != want {
					t.Errorf("writes = %+v, want %+v: the adoption and the Pod bookkeeping", *counted, want)
				}
			},
		},
		{
			name:      "a Plugin that only the API server has does not finish the run",
			missKey:   client.ObjectKey{Namespace: "ns", Name: "echo"},
			missProto: &v1alpha1.Plugin{},
			missGR:    pluginGR,
			reader: func(t *testing.T) client.Reader {
				return newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil))
			},
			want: ticked,
			verify: func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes) {
				got := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
				if got.Status.Attempts != 1 {
					t.Errorf("attempts = %d, want 1: the reconcile went on to the Pod", got.Status.Attempts)
				}
				requirePods(t, ctx, underlying, "ns", 1)
				requireEvents(t, r.Recorder)
				if want := (writes{patch: 1, status: 1}); *counted != want {
					t.Errorf("writes = %+v, want %+v: the adoption and the Pod bookkeeping", *counted, want)
				}
			},
		},
		{
			name:      "a NodeTest the API server does not have either ends the run as today",
			missKey:   client.ObjectKey{Namespace: "ns", Name: "t"},
			missProto: &v1alpha1.NodeTest{},
			missGR:    nodeTestGR,
			reader: func(t *testing.T) client.Reader {
				return newClient(t, node("w1", nil), echoPlugin("ns"))
			},
			want: ticked,
			verify: func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes) {
				got := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonTestNotFound)
				if !strings.Contains(got.Status.Message, `NodeTest "t" was deleted while the run was active`) {
					t.Errorf("message = %q, want the message of today", got.Status.Message)
				}
				requireEvents(t, r.Recorder, "Warning "+engine.ReasonTestNotFound)
				requirePods(t, ctx, underlying, "ns", 0)
				if want := (writes{patch: 0, status: 1}); *counted != want {
					t.Errorf("writes = %+v, want %+v: the run ends on one status write", *counted, want)
				}
			},
		},
		{
			name:      "a Plugin the API server does not have either ends the run as today",
			missKey:   client.ObjectKey{Namespace: "ns", Name: "echo"},
			missProto: &v1alpha1.Plugin{},
			missGR:    pluginGR,
			reader: func(t *testing.T) client.Reader {
				return newClient(t, node("w1", nil), newTest("ns", "t", nil))
			},
			want: ticked,
			verify: func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes) {
				got := requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunError, engine.ReasonPluginNotFound)
				if !strings.Contains(got.Status.Message, `Plugin "echo" was deleted while the run was active`) {
					t.Errorf("message = %q, want the message of today", got.Status.Message)
				}
				requireEvents(t, r.Recorder, "Warning "+engine.ReasonPluginNotFound)
				requirePods(t, ctx, underlying, "ns", 0)
				if want := (writes{patch: 1, status: 1}); *counted != want {
					t.Errorf("writes = %+v, want %+v: the adoption and the end of the run", *counted, want)
				}
			},
		},
		{
			name:      "an error of the API reader comes back and leaves the run Running",
			missKey:   client.ObjectKey{Namespace: "ns", Name: "t"},
			missProto: &v1alpha1.NodeTest{},
			missGR:    nodeTestGR,
			reader: func(t *testing.T) client.Reader {
				return intercepting(newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil)), interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						if _, ok := obj.(*v1alpha1.NodeTest); ok && key.Name == "t" {
							return errAPIDown
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				})
			},
			want:    ctrl.Result{},
			wantErr: errAPIDown,
			verify: func(t *testing.T, r *CheckRunReconciler, underlying client.Client, run *v1alpha1.CheckRun, counted *writes) {
				requirePhase(t, ctx, underlying, client.ObjectKeyFromObject(run), v1alpha1.CheckRunRunning, "")
				requireEvents(t, r.Recorder)
				requirePods(t, ctx, underlying, "ns", 0)
				if *counted != (writes{}) {
					t.Errorf("writes = %+v, want none: a failed read decides nothing", *counted)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := started("ns", "a", "t", "w1", time.Minute, 0)
			underlying := newClient(t, node("w1", nil), echoPlugin("ns"), newTest("ns", "t", nil), run)
			c := missingOnce(underlying, tc.missKey, tc.missProto, tc.missGR)
			c, counted := countWritesOf(c, "a")
			r := newRunReconciler(c, passLine, func(r *CheckRunReconciler) { r.APIReader = tc.reader(t) })

			expectReconcile(t, ctx, r, req("ns", "a"), tc.want, tc.wantErr)
			tc.verify(t, r, underlying, run, counted)
		})
	}
}
