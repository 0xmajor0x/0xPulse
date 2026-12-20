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
	"fmt"
	"time"
)

// leaseHandoverMarginPolls is the margin of LeaseHandoverBound, in poll
// intervals of a candidate: the API stores timestamps in whole seconds.
const leaseHandoverMarginPolls = 1

// LongestLeasePoll is the longest a candidate waits between two attempts on
// the leader lease: the retry period plus up to jitter times the retry
// period more (client-go's JitterFactor, 1.2: up to 4.4 s for the 2 s retry
// period). Only the attempts of a candidate are stretched this way (client-go
// waits with wait.JitterUntilWithContext in tools/leaderelection); the
// renewals of a holder are not (wait.UntilWithContext), so the holder renews
// every retry period flat.
func LongestLeasePoll(retryPeriod time.Duration, jitter float64) time.Duration {
	return time.Duration(float64(retryPeriod) * (1 + jitter))
}

// LeaseHandoverBound returns how long a rolling restart may leave the
// cluster without a leader, and the earliest moment after the old manager
// was asked to stop at which a lease that was not released can be taken over
// instead. A manager that is asked to stop releases its lease at once
// (cmd/main.go); client-go gives the release up to the renew deadline and
// the kubelet kills the Pod after its grace period, so the release is over
// after the shorter of the two. The successor takes a released lease at its
// next attempt, and one more longest poll is the margin, because the API
// stores timestamps in whole seconds. A manager that cannot release keeps
// renewing until the kubelet kills it, so its last renewal is at most one
// flat renewal interval old at that moment; counted conservatively as one
// longest poll, which is never shorter, the successor cannot take the lease
// before one lease duration after the renewal it last saw. The bound lies
// below that, or the scenario that measures the handover cannot tell a
// handover by release from one by expiry.
func LeaseHandoverBound(leaseDuration, renewDeadline, retryPeriod time.Duration, jitter float64, grace time.Duration) (bound, earliestExpiry time.Duration) {
	release := min(grace, renewDeadline)
	return release + time.Duration(leaseHandoverMarginPolls+1)*LongestLeasePoll(retryPeriod, jitter),
		grace - LongestLeasePoll(retryPeriod, jitter) + leaseDuration
}

// DiagnoseBrokenConnection says when the connection a helper Pod held open
// on the old manager broke: killing is the SIGTERM of the old Pod, dropped
// the moment the connection was first seen broken. The accusation names the
// delay from the SIGTERM to the break, rounded to the second, and the flag
// marks a connection that broke before the old manager was asked to stop: a
// premise that fails, because the old manager then had nothing to wait for,
// so the handover says nothing about the release of the lease. A zero
// dropped means the connection never broke: no accusation, no flag. A zero
// killing compares against the zero time; the scenario that calls this
// fails before it can reach that case.
func DiagnoseBrokenConnection(killing, dropped time.Time) (accusation string, brokeBeforeKilling bool) {
	if dropped.IsZero() {
		return "", false
	}
	accusation = fmt.Sprintf("the connection held on it broke %s after its Killing", dropped.Sub(killing).Round(time.Second))
	return accusation, dropped.Before(killing.Add(-time.Second))
}
