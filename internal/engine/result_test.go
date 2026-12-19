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
	"errors"
	"math"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

func TestParseResult(t *testing.T) {
	cases := map[string]struct {
		output   string
		wantFail bool
		wantErr  bool
	}{
		"single line":                 {`{"status":"Pass","summary":"ok","metrics":{"taints":0}}`, false, false},
		"trailing newline and spaces": {"  {\"status\":\"Fail\"}  \n\n", true, false},
		"banner before the result":    {"starting up\nfetching node\n{\"status\":\"Pass\",\"summary\":\"done\"}\n", false, false},
		"json without status":         {`{"foo":1}`, false, true},
		"unknown status":              {`{"status":"Maybe"}`, false, true},
		"not json":                    {`all good`, false, true},
		"empty output":                {"", false, true},
	}
	for name, tc := range cases {
		res, err := ParseResult(tc.output)
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: ParseResult() error = %v, wantErr %t", name, err, tc.wantErr)
			continue
		}
		if tc.wantErr {
			continue
		}
		if gotFail := res.Status == string(sdkFail); gotFail != tc.wantFail {
			t.Errorf("%s: status = %q, want Fail=%t", name, res.Status, tc.wantFail)
		}
	}

	res, err := ParseResult(`{"status":"Pass","metrics":{"taints":2},"details":[{"name":"k","value":"NoSchedule","severity":"warning","message":"v"}]}`)
	if err != nil {
		t.Fatal(err)
	}
	if res.Metrics["taints"] != 2 || len(res.Details) != 1 || res.Details[0] != (v1alpha1.PluginFinding{Name: "k", Value: "NoSchedule", Severity: "warning", Message: "v"}) {
		t.Errorf("result not decoded as expected: %+v", res)
	}
}

const sdkFail = "Fail"

func TestJudge(t *testing.T) {
	passLine := `{"status":"Pass","summary":"ok","metrics":{"taints":1}}`
	failLine := `{"status":"Fail","summary":"bad"}`
	lessOrZero := []v1alpha1.Expectation{{Metric: "taints", Op: v1alpha1.CompareLe, Value: ptrTo(0.0)}}
	atLeastOne := []v1alpha1.Expectation{{Metric: "taints", Op: v1alpha1.CompareGe, Value: ptrTo(1.0)}}
	missing := []v1alpha1.Expectation{{Metric: "uptime", Op: v1alpha1.CompareGt, Value: ptrTo(1.0)}}

	cases := map[string]struct {
		outcome   Outcome
		expect    []v1alpha1.Expectation
		wantPhase v1alpha1.CheckRunPhase
		wantReas  string
		wantMsg   string
	}{
		"pass without expectations":                 {Outcome{Terminated: true, Output: passLine}, nil, v1alpha1.CheckRunSucceeded, "", "ok"},
		"expectation satisfied":                     {Outcome{Terminated: true, Output: passLine}, lessOrZero, v1alpha1.CheckRunFailed, ReasonExpectationViolated, "expected taints Le 0, got 1"},
		"expectation satisfied (other)":             {Outcome{Terminated: true, Output: passLine}, atLeastOne, v1alpha1.CheckRunSucceeded, "", "ok"},
		"expectation on a missing metric":           {Outcome{Terminated: true, Output: passLine}, missing, v1alpha1.CheckRunError, ReasonMetricMissing, `the plugin reported no metric "uptime"`},
		"plugin reports Fail":                       {Outcome{Terminated: true, Output: failLine}, nil, v1alpha1.CheckRunFailed, ReasonCheckFailed, "bad"},
		"exit code without a result":                {Outcome{Terminated: true, ExitCode: 2, Output: "boom"}, nil, v1alpha1.CheckRunError, ReasonPluginExited, "the plugin exited with code 2 without printing a result"},
		"exit code with a result is still an error": {Outcome{Terminated: true, ExitCode: 1, Output: passLine}, nil, v1alpha1.CheckRunError, ReasonPluginExited, "the plugin exited with code 1"},
		"no result":                           {Outcome{Terminated: true, Output: "hello"}, nil, v1alpha1.CheckRunError, ReasonInvalidOutput, "no result line"},
		"deadline exceeded":                   {Outcome{Terminated: true, TerminatedReason: "DeadlineExceeded"}, nil, v1alpha1.CheckRunTimedOut, ReasonDeadlineExceeded, "Pod deadline"},
		"OOM killed":                          {Outcome{Terminated: true, TerminatedReason: "OOMKilled", ExitCode: 137}, nil, v1alpha1.CheckRunError, ReasonOOMKilled, "memory limit"},
		"pod failed before the container ran": {Outcome{PodReason: "MaxPods", PodMessage: "too many pods"}, nil, v1alpha1.CheckRunError, ReasonPodFailed, "MaxPods: too many pods"},
		"logs unavailable":                    {Outcome{OutputErr: errors.New("gone")}, nil, v1alpha1.CheckRunError, ReasonLogsUnavailable, "gone"},
	}
	for name, tc := range cases {
		got := Judge(tc.outcome, tc.expect)
		if got.Phase != tc.wantPhase || got.Reason != tc.wantReas || !strings.Contains(got.Message, tc.wantMsg) {
			t.Errorf("%s: Judge() = %s/%s/%q, want %s/%s containing %q", name, got.Phase, got.Reason, got.Message, tc.wantPhase, tc.wantReas, tc.wantMsg)
		}
		if tc.outcome.Terminated && strings.Contains(tc.outcome.Output, "status") && got.Result == nil {
			t.Errorf("%s: the plugin result was dropped", name)
		}
	}
}

func TestJudgeRecordsExpectationStatuses(t *testing.T) {
	outcome := Outcome{Terminated: true, Output: `{"status":"Pass","metrics":{"taints":1,"uptime":10}}`}
	expect := []v1alpha1.Expectation{
		{Metric: "taints", Op: v1alpha1.CompareLe, Value: ptrTo(0.0)},
		{Metric: "uptime", Op: v1alpha1.CompareGt, Value: ptrTo(5.0)},
		{Metric: "missing", Op: v1alpha1.CompareEq, Value: ptrTo(0.0)},
	}
	got := Judge(outcome, expect)
	if len(got.Expectations) != 3 {
		t.Fatalf("got %d expectation statuses, want 3", len(got.Expectations))
	}
	if got.Expectations[0].Satisfied || *got.Expectations[0].Actual != 1 {
		t.Errorf("violated expectation recorded as %+v", got.Expectations[0])
	}
	if !got.Expectations[1].Satisfied || *got.Expectations[1].Actual != 10 {
		t.Errorf("satisfied expectation recorded as %+v", got.Expectations[1])
	}
	if got.Expectations[2].Satisfied || got.Expectations[2].Actual != nil {
		t.Errorf("missing metric recorded as %+v", got.Expectations[2])
	}
}

func TestCompare(t *testing.T) {
	cases := []struct {
		op     v1alpha1.Comparison
		actual float64
		want   bool
	}{
		{v1alpha1.CompareEq, 1, true}, {v1alpha1.CompareEq, 2, false},
		{v1alpha1.CompareNe, 2, true}, {v1alpha1.CompareNe, 1, false},
		{v1alpha1.CompareGt, 2, true}, {v1alpha1.CompareGt, 1, false},
		{v1alpha1.CompareGe, 1, true}, {v1alpha1.CompareGe, 0.5, false},
		{v1alpha1.CompareLt, 0.5, true}, {v1alpha1.CompareLt, 1, false},
		{v1alpha1.CompareLe, 1, true}, {v1alpha1.CompareLe, 1.5, false},
		{"SomethingElse", 1, false},
	}
	for _, tc := range cases {
		if got := Compare(tc.actual, tc.op, 1); got != tc.want {
			t.Errorf("Compare(%v, %s, 1) = %t, want %t", tc.actual, tc.op, got, tc.want)
		}
	}
	if Compare(math.NaN(), v1alpha1.CompareEq, math.NaN()) {
		t.Error("NaN must not equal NaN")
	}
}

func TestFatalWaitingReason(t *testing.T) {
	waiting := func(reason string) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
			{Name: ContainerName, State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}},
		}}}
	}
	for _, reason := range []string{"ImagePullBackOff", "InvalidImageName", "CreateContainerConfigError"} {
		if got := FatalWaitingReason(waiting(reason)); got != reason {
			t.Errorf("FatalWaitingReason(%s) = %q, want it reported", reason, got)
		}
	}
	for _, reason := range []string{"ContainerCreating", "PodInitializing", ""} {
		if got := FatalWaitingReason(waiting(reason)); got != "" {
			t.Errorf("FatalWaitingReason(%q) = %q, want an empty reason", reason, got)
		}
	}
	// The waiting state of another container does not count.
	other := corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{Name: "sidecar", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}},
	}}}
	if got := FatalWaitingReason(&other); got != "" {
		t.Errorf("FatalWaitingReason() = %q for another container, want empty", got)
	}
}

func TestTerminatedState(t *testing.T) {
	pod := corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{
		{Name: ContainerName, State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 3}}},
	}}}
	state, ok := TerminatedState(&pod)
	if !ok || state.ExitCode != 3 {
		t.Errorf("TerminatedState() = %+v, %t; want exit code 3, true", state, ok)
	}
	if _, ok := TerminatedState(&corev1.Pod{}); ok {
		t.Error("TerminatedState() reported a terminated container for an empty Pod")
	}
}

func TestTail(t *testing.T) {
	short := "short"
	if got := Tail(short, 100); got != short {
		t.Errorf("Tail() of a short string = %q", got)
	}
	long := "line-one\nline-two\nline-three\n"
	got := Tail(long, len("line-two\nline-three\n")+len("line-one"))
	// Cutting starts at the next line boundary.
	if !strings.HasSuffix(got, "line-three\n") || strings.HasPrefix(got, "e-one") {
		t.Errorf("Tail() = %q, want it to start at a line boundary and keep the end", got)
	}
}
