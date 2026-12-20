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

package engine

import (
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/robfig/cron/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

var dnsLabel = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

func TestRunNameIsDeterministicAndValid(t *testing.T) {
	slot := time.Unix(1797695207, 0)

	if a, b := RunName("taints", "nhe-worker", slot), RunName("taints", "nhe-worker", slot); a != b {
		t.Fatalf("RunName is not deterministic: %q and %q", a, b)
	}
	if got, want := RunName("taints", "nhe-worker", slot), "taints.nhe-worker.1797695207"; got != want {
		t.Errorf("RunName() = %q, want %q", got, want)
	}
	if RunName("taints", "nhe-worker", slot) == RunName("taints", "nhe-worker2", slot) {
		t.Error("two nodes got the same run name")
	}
	// Hyphens inside test or node names must not cause collisions across parts.
	if RunName("a-b", "c", slot) == RunName("a", "b-c", slot) {
		t.Errorf("collision between (a-b, c) and (a, b-c): %q", RunName("a-b", "c", slot))
	}
}

func TestRunNameStaysValidForAwkwardInput(t *testing.T) {
	long := strings.Repeat("n", 200)
	cases := []struct{ test, node string }{
		{"short", "nhe-worker"},
		{"uppercase node", "Node_01"},
		{"long node", long},
		{"long everything", long},
	}
	for _, tc := range cases {
		name := RunName(tc.test, tc.node, time.Unix(1, 0))
		if len(name) > nameMaxLength {
			t.Errorf("%s: name is %d characters long, limit is %d", tc.test, len(name), nameMaxLength)
		}
		for _, label := range strings.Split(name, ".") {
			if !dnsLabel.MatchString(label) {
				t.Errorf("%s: %q is not a valid DNS label of %q", tc.test, label, name)
			}
		}
	}
	// Sanitizing must not merge two different nodes into one name.
	if RunName("t", "Node_1", time.Unix(1, 0)) == RunName("t", "Node-1", time.Unix(1, 0)) {
		t.Error("Node_1 and Node-1 got the same run name")
	}
}

func TestTriggerRunNameIsDeterministicInNonce(t *testing.T) {
	a, b := TriggerRunName("taints", "nhe-worker", "nonce-1"), TriggerRunName("taints", "nhe-worker", "nonce-1")
	if a != b {
		t.Fatalf("the same nonce produced %q and %q", a, b)
	}
	if a == TriggerRunName("taints", "nhe-worker", "nonce-2") {
		t.Error("two nonces produced the same run name")
	}
}

// NameOfEngineRun is the shape a run created by hand is held against when
// --manual-runs-targets-only is on: a run the engine could have made carries
// the name the engine computes from its spec, a manual run never does, and a
// scheduled run without its slot has no name at all.
func TestNameOfEngineRun(t *testing.T) {
	slot := time.Unix(1797695207, 123456789) // an @every schedule rounds from the nanoseconds (T5)
	noon := time.Unix(1797695207, 0)         // what the API server stores: metav1.Time has second precision

	for _, tc := range []struct {
		name        string
		spec        v1alpha1.CheckRunSpec
		annotations map[string]string
		wantName    string
		wantOK      bool
	}{
		{
			name: "a manual run is never one of the engine",
			spec: v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerManual},
		},
		{
			name: "a run that claims no trigger at all",
			spec: v1alpha1.CheckRunSpec{Test: "t", Node: "w1"},
		},
		{
			name: "a scheduled run without its slot has no name",
			spec: v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerSchedule},
		},
		{
			name: "the scheduled run of a slot",
			spec: v1alpha1.CheckRunSpec{
				Test: "t", Node: "w1", Trigger: v1alpha1.TriggerSchedule, ScheduledTime: &metav1.Time{Time: noon},
			},
			wantName: "t.w1.1797695207",
			wantOK:   true,
		},
		{
			// The slot the engine named carries nanoseconds (@every rounds
			// from them), the scheduledTime the API server stores does not:
			// RunName names the slot in whole Unix seconds, so the name must
			// survive the cut (T5).
			name: "the name of a slot with nanoseconds survives the second cut",
			spec: v1alpha1.CheckRunSpec{
				Test: "t", Node: "w1", Trigger: v1alpha1.TriggerSchedule, ScheduledTime: &metav1.Time{Time: noon},
			},
			wantName: RunName("t", "w1", slot),
			wantOK:   true,
		},
		{
			name: "the run of a trigger nonce",
			spec: v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerByEvent},
			annotations: map[string]string{
				v1alpha1.AnnotationTrigger: "nonce-1",
			},
			wantName: TriggerRunName("t", "w1", "nonce-1"),
			wantOK:   true,
		},
		{
			// The engine fires only on a non-empty annotation and stamps the
			// nonce on every trigger run it makes: a trigger run without one
			// is not shaped like a run of the engine.
			name:        "a trigger run without the nonce on it",
			spec:        v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerByEvent},
			annotations: nil,
		},
		{
			// A nonce has to be new, not long: the engine fires none longer
			// than the cap, so a run that carries one is not shaped like a
			// run of the engine either.
			name:        "a nonce longer than the cap is not a run of the engine",
			spec:        v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerByEvent},
			annotations: map[string]string{v1alpha1.AnnotationTrigger: strings.Repeat("n", 129)},
		},
		{
			name:        "a nonce of exactly the cap is named like any other",
			spec:        v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerByEvent},
			annotations: map[string]string{v1alpha1.AnnotationTrigger: strings.Repeat("n", 128)},
			wantName:    TriggerRunName("t", "w1", strings.Repeat("n", 128)),
			wantOK:      true,
		},
		{
			// The cap counts bytes, not characters: 43 runes of three bytes
			// are 129 bytes.
			name:        "a multibyte nonce is counted in bytes",
			spec:        v1alpha1.CheckRunSpec{Test: "t", Node: "w1", Trigger: v1alpha1.TriggerByEvent},
			annotations: map[string]string{v1alpha1.AnnotationTrigger: strings.Repeat("日", 43)},
		},
		{
			name:        "empty test and node are named like the engine names them",
			spec:        v1alpha1.CheckRunSpec{Trigger: v1alpha1.TriggerByEvent},
			annotations: map[string]string{v1alpha1.AnnotationTrigger: "n"},
			wantName:    TriggerRunName("", "", "n"),
			wantOK:      true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := NameOfEngineRun(tc.spec, tc.annotations)
			if ok != tc.wantOK {
				t.Fatalf("NameOfEngineRun() ok = %t, want %t", ok, tc.wantOK)
			}
			if got != tc.wantName {
				t.Errorf("NameOfEngineRun() = %q, want %q", got, tc.wantName)
			}
			if !tc.wantOK && got != "" {
				t.Errorf("NameOfEngineRun() = %q without a name, want the empty name", got)
			}
		})
	}
}

func TestPodName(t *testing.T) {
	uid := types.UID("c69f6d5d-c769-44f7-b8a6-bd92353cc476")
	if got, want := PodName(uid, "ns", "run"), "nhe-c69f6d5d-c769-44f7-b8a6-bd92353cc476"; got != want {
		t.Errorf("PodName() = %q, want %q", got, want)
	}
	// Without a UID (unit tests) the name is still stable per run.
	first, second := PodName("", "ns", "run"), PodName("", "ns", "run")
	if first != second || first == PodName("", "ns", "other") {
		t.Error("PodName without UID is not stable per namespace/name")
	}
	if errs := validation.IsValidLabelValue(PodName(uid, "ns", "run")); len(errs) > 0 {
		t.Errorf("PodName() is not a valid label value: %v", errs)
	}
}

func TestIsActive(t *testing.T) {
	now := metav1.Now()
	cases := map[string]struct {
		run  v1alpha1.CheckRun
		want bool
	}{
		"never touched": {v1alpha1.CheckRun{}, true},
		"pending":       {v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunPending}}, true},
		"running":       {v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunRunning}}, true},
		"succeeded":     {v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunSucceeded}}, false},
		"error":         {v1alpha1.CheckRun{Status: v1alpha1.CheckRunStatus{Phase: v1alpha1.CheckRunError}}, false},
		"being deleted": {v1alpha1.CheckRun{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}, false},
	}
	for name, tc := range cases {
		if got := IsActive(&tc.run); got != tc.want {
			t.Errorf("%s: IsActive() = %t, want %t", name, got, tc.want)
		}
	}
}

func TestSelectNodes(t *testing.T) {
	worker := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w1", Labels: map[string]string{"role": "worker"}}}
	other := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w2", Labels: map[string]string{"role": "other"}}}
	excluded := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "w3", Labels: map[string]string{"role": "worker"}}}
	controlPlane := corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "cp", Labels: map[string]string{ControlPlaneLabel: ""}},
		Spec: corev1.NodeSpec{Taints: []corev1.Taint{{Key: ControlPlaneTaint, Effect: corev1.TaintEffectNoSchedule}}}}
	nodes := []corev1.Node{controlPlane, other, excluded, worker}

	cases := map[string]struct {
		spec v1alpha1.NodeTestSpec
		want string
	}{
		"all nodes including the control plane": {v1alpha1.NodeTestSpec{}, "cp w1 w2 w3"},
		"by label":                              {v1alpha1.NodeTestSpec{NodeSelector: map[string]string{"role": "worker"}}, "w1 w3"},
		"excluding a node":                      {v1alpha1.NodeTestSpec{NodeSelector: map[string]string{"role": "worker"}, ExcludeNodes: []string{"w3"}}, "w1"},
		"no control plane":                      {v1alpha1.NodeTestSpec{IncludeControlPlane: ptrTo(false)}, "w1 w2 w3"},
		"no match":                              {v1alpha1.NodeTestSpec{NodeSelector: map[string]string{"role": "gpu"}}, ""},
	}
	for name, tc := range cases {
		if got := strings.Join(SelectNodes(nodes, &tc.spec), " "); got != tc.want {
			t.Errorf("%s: SelectNodes() = %q, want %q", name, got, tc.want)
		}
	}
}

func ptrTo[T any](v T) *T { return &v }

func TestParseSchedule(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	for _, spec := range []string{"*/5 * * * *", "@hourly", "@every 1m", "  0 9 * * 1-5  ", "CRON_TZ=Europe/Moscow 0 9 * * *"} {
		if _, err := ParseSchedule(spec, now); err != nil {
			t.Errorf("ParseSchedule(%q) unexpected error: %v", spec, err)
		}
	}
	for _, spec := range []string{"", "every minute", "* * *", "0 25 * * *", "@sometimes"} {
		if _, err := ParseSchedule(spec, now); err == nil {
			t.Errorf("ParseSchedule(%q) accepted an invalid schedule", spec)
		}
	}
}

func TestParseScheduleRejectsExpressionsWithoutOccurrence(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	// February 31st exists in no year; February 29th exists within four.
	if _, err := ParseSchedule("0 0 31 2 *", now); err == nil || !strings.Contains(err.Error(), "no occurrence") {
		t.Errorf("ParseSchedule(%q) error = %v, want one about the missing occurrence", "0 0 31 2 *", err)
	}
	if _, err := ParseSchedule("0 0 29 2 *", now); err != nil {
		t.Errorf("ParseSchedule(%q) unexpected error: %v", "0 0 29 2 *", err)
	}
}

func TestMissedSlotWithoutAnyOccurrence(t *testing.T) {
	// The cron library parses this expression but never finds a slot for it.
	sched, err := cron.ParseStandard("0 0 31 2 *")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	if slot, ok := MissedSlot(sched, now.AddDate(-2, 0, 0), now); ok {
		t.Errorf("MissedSlot() = %v, true; want no slot", slot)
	}
}

func TestMissedSlot(t *testing.T) {
	sched, err := cron.ParseStandard("*/5 * * * *")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		earliest, now time.Time
		want          time.Time
		wantOK        bool
	}{
		"nothing due yet":     {start, start.Add(2 * time.Minute), time.Time{}, false},
		"first slot":          {start, start.Add(5 * time.Minute), start.Add(5 * time.Minute), true},
		"just after the slot": {start, start.Add(5*time.Minute + time.Second), start.Add(5 * time.Minute), true},
		"an hour of downtime is one catch up run": {start, start.Add(61 * time.Minute), start.Add(60 * time.Minute), true},
		"earliest in the future":                  {start.Add(time.Hour), start, time.Time{}, false},
		"a scheduled slot is not repeated":        {start.Add(5 * time.Minute), start.Add(9 * time.Minute), time.Time{}, false},
		"two years of downtime is still one run":  {start.AddDate(-2, 0, 0), start, start, true},
		"exactly on the slot":                     {start, start.Add(5 * time.Minute), start.Add(5 * time.Minute), true},
	}
	for name, tc := range cases {
		got, ok := MissedSlot(sched, tc.earliest, tc.now)
		if ok != tc.wantOK || !got.Equal(tc.want) {
			t.Errorf("%s: MissedSlot() = %v, %t; want %v, %t", name, got, ok, tc.want, tc.wantOK)
		}
	}
}

func TestMissedSlotEverySecond(t *testing.T) {
	sched, err := cron.ParseStandard("@every 1s")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	// A million missed slots must return the latest one, quickly.
	got, ok := MissedSlot(sched, start, start.Add(1000000*time.Second+500*time.Millisecond))
	if !ok || !got.Equal(start.Add(1000000*time.Second)) {
		t.Errorf("MissedSlot() = %v, %t; want %v, true", got, ok, start.Add(1000*time.Second))
	}
}
