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
	"strings"
	"testing"
	"time"
)

func TestLongestLeasePoll(t *testing.T) {
	for _, tc := range []struct {
		name        string
		retryPeriod time.Duration
		jitter      float64
		want        time.Duration
	}{
		{"zero period stays at zero", 0, 1.2, 0},
		{"zero jitter keeps the period", 2 * time.Second, 0, 2 * time.Second},
		{"jitter of the manager stretches the period", 2 * time.Second, 1.2, 4400 * time.Millisecond},
		{"jitter of one doubles the period", 2 * time.Second, 1.0, 4 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := LongestLeasePoll(tc.retryPeriod, tc.jitter); got != tc.want {
				t.Errorf("LongestLeasePoll(%s, %v) = %s, want %s", tc.retryPeriod, tc.jitter, got, tc.want)
			}
		})
	}
}

func TestLeaseHandoverBound(t *testing.T) {
	for _, tc := range []struct {
		name          string
		leaseDuration time.Duration
		renewDeadline time.Duration
		retryPeriod   time.Duration
		jitter        float64
		grace         time.Duration
		wantBound     time.Duration
		wantEarliest  time.Duration
	}{
		{
			name: "zero inputs give a zero bound and a zero earliest expiry",
		},
		{
			name:          "the defaults of controller-runtime with the grace period of the manifests",
			leaseDuration: 15 * time.Second,
			renewDeadline: 10 * time.Second,
			retryPeriod:   2 * time.Second,
			jitter:        1.2,
			grace:         15 * time.Second,
			wantBound:     18*time.Second + 800*time.Millisecond,
			wantEarliest:  25*time.Second + 600*time.Millisecond,
		},
		{
			name:          "the grace period above the renew deadline does not raise the bound",
			leaseDuration: 15 * time.Second,
			renewDeadline: 10 * time.Second,
			retryPeriod:   2 * time.Second,
			jitter:        1.2,
			grace:         30 * time.Second,
			wantBound:     18*time.Second + 800*time.Millisecond,
			wantEarliest:  40*time.Second + 600*time.Millisecond,
		},
		{
			name:          "a zero grace period bounds the release at nothing",
			leaseDuration: 15 * time.Second,
			renewDeadline: 10 * time.Second,
			retryPeriod:   2 * time.Second,
			jitter:        1.2,
			grace:         0,
			wantBound:     8*time.Second + 800*time.Millisecond,
			wantEarliest:  10*time.Second + 600*time.Millisecond,
		},
		{
			name:          "a grace period below the renew deadline bounds the release at itself",
			leaseDuration: 15 * time.Second,
			renewDeadline: 10 * time.Second,
			retryPeriod:   2 * time.Second,
			jitter:        1.2,
			grace:         5 * time.Second,
			wantBound:     13*time.Second + 800*time.Millisecond,
			wantEarliest:  15*time.Second + 600*time.Millisecond,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bound, earliestExpiry := LeaseHandoverBound(tc.leaseDuration, tc.renewDeadline, tc.retryPeriod, tc.jitter, tc.grace)
			if bound != tc.wantBound {
				t.Errorf("bound = %s, want %s", bound, tc.wantBound)
			}
			if earliestExpiry != tc.wantEarliest {
				t.Errorf("earliestExpiry = %s, want %s", earliestExpiry, tc.wantEarliest)
			}
		})
	}
}

func TestDiagnoseBrokenConnection(t *testing.T) {
	killing := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name             string
		killing          time.Time
		dropped          time.Time
		wantAccusation   string
		exact            bool // match the whole accusation, not only a part
		wantBrokenBefore bool
	}{
		{
			name:    "a connection that never breaks is not accused",
			killing: killing,
			dropped: time.Time{},
			exact:   true,
		},
		{
			name:             "a break after the Killing is reported with the delay rounded to the second",
			killing:          killing,
			dropped:          killing.Add(2600 * time.Millisecond),
			wantAccusation:   "the connection held on it broke 3s after its Killing",
			exact:            true,
			wantBrokenBefore: false,
		},
		{
			name:             "a break within the second of the Killing is not called an earlier break",
			killing:          killing,
			dropped:          killing.Add(-500 * time.Millisecond),
			wantAccusation:   "the connection held on it broke -1s after its Killing",
			exact:            true,
			wantBrokenBefore: false,
		},
		{
			name:             "a break before the Killing is flagged",
			killing:          killing,
			dropped:          killing.Add(-5 * time.Second),
			wantAccusation:   "the connection held on it broke -5s after its Killing",
			exact:            true,
			wantBrokenBefore: true,
		},
		{
			name:    "a zero Killing still reports the break and flags nothing",
			killing: time.Time{},
			dropped: killing,
			// The delay counts from the zero time; only the shape is pinned.
			wantAccusation: "the connection held on it broke ",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accusation, brokeBeforeKilling := DiagnoseBrokenConnection(tc.killing, tc.dropped)
			if tc.exact && accusation != tc.wantAccusation {
				t.Errorf("accusation = %q, want %q", accusation, tc.wantAccusation)
			}
			if !tc.exact && !strings.HasPrefix(accusation, tc.wantAccusation) {
				t.Errorf("accusation = %q, want it to start with %q", accusation, tc.wantAccusation)
			}
			if brokeBeforeKilling != tc.wantBrokenBefore {
				t.Errorf("brokeBeforeKilling = %t, want %t", brokeBeforeKilling, tc.wantBrokenBefore)
			}
		})
	}
}

// TestLeaseHandoverWindowMatchesTheArchitectureDocument pins the two numbers
// docs/architecture.md states for the handover after the death of a holder
// that never released its lease, so the document and the code cannot drift.
// The inputs are the three timings the document names: a lease of 15 s, a
// poll every 2 s, jittered to 4.4 s.
func TestLeaseHandoverWindowMatchesTheArchitectureDocument(t *testing.T) {
	const (
		leaseDuration = 15 * time.Second
		renewal       = 2 * time.Second // the holder renews flat, without jitter
	)
	longestPoll := LongestLeasePoll(renewal, 1.2)

	// The last renewal of a flat renewer is up to one renewal interval old at
	// the death, and the lease expires one lease duration after the renewal
	// the successor last saw: the earliest takeover is the lease duration
	// minus that renewal interval. The latest adds one longest poll for
	// learning of the last renewal late and one more for the attempt that
	// takes the lease: 23.8 s, the "about 24 s" of the document.
	shortest := leaseDuration - renewal
	widest := leaseDuration + 2*longestPoll

	if shortest != 13*time.Second {
		t.Errorf("the earliest takeover after a death without a release is %s, want 13s: "+
			"the lease expires one lease duration after the renewal the successor saw, "+
			"and the last renewal of a flat renewer is 2 s old at the death", shortest)
	}
	if widest != 23*time.Second+800*time.Millisecond {
		t.Errorf("the latest takeover after a death without a release is %s, want 23.8s: "+
			"one lease duration plus two poll intervals of 4.4 s", widest)
	}
	if widest > 24*time.Second {
		t.Errorf("the latest takeover after a death without a release is %s, "+
			"want at most the about 24 s of docs/architecture.md", widest)
	}
}
