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
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// Bounds on plugin output to protect Prometheus and etcd cardinality.
const (
	MaxResultMetrics    = 128
	MaxMetricNameLength = 128
	// MaxSummaryBytes bounds the one line explanation of a result. It is
	// copied into three statuses and into Events, whose messages are capped.
	MaxSummaryBytes = 512
	// MaxResultDetails bounds the findings of a result.
	MaxResultDetails = 32
	// MaxDetailBytes bounds every text field of a finding. A taint key, the
	// name of the findings of the reference plugin, is at most 253 bytes.
	MaxDetailBytes = 256
)

// Reasons recorded on a CheckRun that did not succeed.
const (
	ReasonCheckFailed         = "CheckFailed"
	ReasonExpectationViolated = "ExpectationViolated"
	ReasonMetricMissing       = "MetricMissing"
	ReasonPluginExited        = "PluginExited"
	ReasonInvalidOutput       = "InvalidOutput"
	ReasonLogsUnavailable     = "LogsUnavailable"
	ReasonOOMKilled           = "OOMKilled"
	ReasonDeadlineExceeded    = "DeadlineExceeded"
	ReasonPodStuck            = "PodStuck"
	ReasonPodLost             = "PodLost"
	ReasonPodFailed           = "PodFailed"
	ReasonPodRejected         = "PodRejected"
	ReasonTestNotFound        = "TestNotFound"
	ReasonPluginNotFound      = "PluginNotFound"
	ReasonInvalidParams       = "InvalidParams"
	ReasonNodeNotTargeted     = "NodeNotTargeted"
	ReasonNotEngineMade       = "NotEngineMade"
)

// Judgment is the outcome of a plugin execution.
type Judgment struct {
	Phase        v1alpha1.CheckRunPhase
	Reason       string
	Message      string
	Expectations []v1alpha1.ExpectationStatus
	Result       *v1alpha1.PluginResult
}

// Outcome is what was observed of a finished plugin Pod.
type Outcome struct {
	// Terminated tells whether the plugin container reached a terminated
	// state. A Pod can fail before its container ever runs.
	Terminated bool
	// ExitCode of the plugin container.
	ExitCode int32
	// TerminatedReason is the reason of the terminated container state, e.g.
	// OOMKilled or DeadlineExceeded.
	TerminatedReason string
	// PodReason and PodMessage explain a Pod that failed without its
	// container terminating.
	PodReason  string
	PodMessage string
	// Output is everything the Pod printed.
	Output string
	// OutputErr is set when the Pod output could not be read.
	OutputErr error
}

// ParseResult extracts the plugin Result from the Pod output. The result is
// the last stdout line that is a JSON object with a Pass or Fail status, so
// plugins may print banners before it. Logs must go to stderr.
func ParseResult(output string) (*v1alpha1.PluginResult, error) {
	lines := strings.Split(output, "\n")
	var decodeErr error
	for i := range slices.Backward(lines) {
		line := strings.TrimSpace(lines[i])
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var probe struct {
			Status string `json:"status"`
		}
		if err := json.Unmarshal([]byte(line), &probe); err != nil {
			if decodeErr == nil {
				decodeErr = err
			}
			continue
		}
		if probe.Status != string(sdk.Pass) && probe.Status != string(sdk.Fail) {
			continue
		}
		res := &v1alpha1.PluginResult{}
		if err := json.Unmarshal([]byte(line), res); err != nil {
			if decodeErr == nil {
				decodeErr = err
			}
			continue
		}
		if len(res.Metrics) > MaxResultMetrics {
			return nil, fmt.Errorf("plugin reported %d metrics, limit is %d", len(res.Metrics), MaxResultMetrics)
		}
		for name := range res.Metrics {
			if len(name) > MaxMetricNameLength {
				return nil, fmt.Errorf("plugin metric name exceeds %d characters", MaxMetricNameLength)
			}
		}
		// Text is bounded rather than rejected: it ends up in statuses and
		// Events, and a verbose plugin must not fail its check for that.
		res.Summary = Truncate(res.Summary, MaxSummaryBytes)
		if len(res.Details) > MaxResultDetails {
			res.Details = res.Details[:MaxResultDetails]
		}
		for i := range res.Details {
			finding := &res.Details[i]
			finding.Name = Truncate(finding.Name, MaxDetailBytes)
			finding.Value = Truncate(finding.Value, MaxDetailBytes)
			finding.Severity = Truncate(finding.Severity, MaxDetailBytes)
			finding.Message = Truncate(finding.Message, MaxDetailBytes)
		}
		return res, nil
	}
	if decodeErr != nil {
		return nil, fmt.Errorf("malformed result JSON: %w", decodeErr)
	}
	return nil, errors.New("no result line: the plugin must print a JSON object with status Pass or Fail on stdout")
}

// Judge turns the outcome of a finished plugin Pod into a phase, verdict
// style reasons and the plugin result.
func Judge(outcome Outcome, expect []v1alpha1.Expectation) Judgment {
	if outcome.OutputErr != nil {
		return Judgment{Phase: v1alpha1.CheckRunError, Reason: ReasonLogsUnavailable, Message: outcome.OutputErr.Error()}
	}
	res, parseErr := ParseResult(outcome.Output)
	judgment := Judgment{Result: res}
	switch {
	case outcome.TerminatedReason == "DeadlineExceeded":
		judgment.Phase, judgment.Reason = v1alpha1.CheckRunTimedOut, ReasonDeadlineExceeded
		judgment.Message = "the plugin did not finish before the Pod deadline"
	case outcome.TerminatedReason == "OOMKilled":
		judgment.Phase, judgment.Reason = v1alpha1.CheckRunError, ReasonOOMKilled
		judgment.Message = "the plugin container was killed for exceeding its memory limit"
	case !outcome.Terminated:
		judgment.Phase, judgment.Reason = v1alpha1.CheckRunError, ReasonPodFailed
		judgment.Message = formatPodFailure(outcome.PodReason, outcome.PodMessage)
	case outcome.ExitCode != 0:
		judgment.Phase, judgment.Reason = v1alpha1.CheckRunError, ReasonPluginExited
		judgment.Message = fmt.Sprintf("the plugin exited with code %d", outcome.ExitCode)
		if parseErr != nil {
			judgment.Message += " without printing a result"
		}
	case parseErr != nil:
		judgment.Phase, judgment.Reason = v1alpha1.CheckRunError, ReasonInvalidOutput
		judgment.Message = parseErr.Error()
	default:
		judgment.Expectations = evaluate(res, expect)
		judgment.Phase, judgment.Reason, judgment.Message = verdictOf(res, judgment.Expectations)
	}
	return judgment
}

// evaluate compares every expectation with the plugin metrics. A metric the
// plugin did not report is recorded as an unsatisfied expectation with no
// actual value.
func evaluate(res *v1alpha1.PluginResult, expect []v1alpha1.Expectation) []v1alpha1.ExpectationStatus {
	statuses := make([]v1alpha1.ExpectationStatus, 0, len(expect))
	for _, e := range expect {
		status := v1alpha1.ExpectationStatus{Metric: e.Metric, Op: e.Op}
		if e.Value != nil {
			status.Value = *e.Value
		}
		actual, ok := res.Metrics[e.Metric]
		if ok {
			status.Actual = &actual
			status.Satisfied = Compare(actual, e.Op, status.Value)
		}
		statuses = append(statuses, status)
	}
	return statuses
}

// verdictOf is the phase a plugin result maps to once the expectations were
// evaluated.
func verdictOf(res *v1alpha1.PluginResult, statuses []v1alpha1.ExpectationStatus) (v1alpha1.CheckRunPhase, string, string) {
	if res.Status == string(sdk.Fail) {
		return v1alpha1.CheckRunFailed, ReasonCheckFailed, res.Summary
	}
	for _, status := range statuses {
		if status.Actual == nil {
			return v1alpha1.CheckRunError, ReasonMetricMissing, fmt.Sprintf("the plugin reported no metric %q", status.Metric)
		}
		if !status.Satisfied {
			return v1alpha1.CheckRunFailed, ReasonExpectationViolated,
				fmt.Sprintf("expected %s %s %v, got %v", status.Metric, status.Op, status.Value, *status.Actual)
		}
	}
	return v1alpha1.CheckRunSucceeded, "", res.Summary
}

// Compare reports whether actual op value holds.
func Compare(actual float64, op v1alpha1.Comparison, value float64) bool {
	switch op {
	case v1alpha1.CompareEq:
		return actual == value
	case v1alpha1.CompareNe:
		return actual != value
	case v1alpha1.CompareGt:
		return actual > value
	case v1alpha1.CompareGe:
		return actual >= value
	case v1alpha1.CompareLt:
		return actual < value
	case v1alpha1.CompareLe:
		return actual <= value
	}
	return false
}

// fatalWaitingReasons are container waiting reasons that never resolve by
// themselves, so the run fails as soon as one of them shows up.
var fatalWaitingReasons = map[string]bool{
	"ImagePullBackOff":           true,
	"InvalidImageName":           true,
	"ErrImageNeverPull":          true,
	"CreateContainerConfigError": true,
	"CreateContainerError":       true,
}

// FatalWaitingReason returns the waiting reason of a plugin container that
// cannot recover, or "" while the Pod may still start.
func FatalWaitingReason(pod *corev1.Pod) string {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != ContainerName || status.State.Waiting == nil {
			continue
		}
		if fatalWaitingReasons[status.State.Waiting.Reason] {
			return status.State.Waiting.Reason
		}
	}
	return ""
}

// TerminatedState returns the terminated state of the plugin container and
// whether it terminated.
func TerminatedState(pod *corev1.Pod) (*corev1.ContainerStateTerminated, bool) {
	for _, status := range pod.Status.ContainerStatuses {
		if status.Name != ContainerName {
			continue
		}
		if terminated := status.State.Terminated; terminated != nil {
			return terminated, true
		}
	}
	return nil, false
}

func formatPodFailure(reason, message string) string {
	switch {
	case reason != "" && message != "":
		return reason + ": " + message
	case reason != "":
		return reason
	case message != "":
		return message
	default:
		return "the plugin Pod failed before the container started"
	}
}

// Tail keeps at most the last n bytes of s, starting at a valid UTF-8 rune
// and line boundary when the text had to be cut.
func Tail(s string, n int) string {
	if len(s) <= n {
		return s
	}
	cut := s[len(s)-n:]
	for len(cut) > 0 && !utf8.RuneStart(cut[0]) {
		cut = cut[1:]
	}
	if i := strings.IndexByte(cut, '\n'); i >= 0 {
		cut = cut[i+1:]
	}
	return cut
}

// Truncate cuts s down to at most maxBytes, never in the middle of a rune,
// and marks a cut with an ellipsis.
func Truncate(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}
	return s[:cut] + "..."
}
