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
	"strings"
	"time"

	cron "github.com/robfig/cron/v3"
)

// ParseSchedule parses a NodeTest schedule: a 5 field cron expression, a
// descriptor such as @hourly, or @every 1m, each optionally prefixed with
// "CRON_TZ=<zone>". An expression without an occurrence in the five years
// after now, such as "0 0 31 2 *", is rejected: the cron library reports no
// slot for it, and without the check such a test would be retried every
// second for good.
func ParseSchedule(spec string, now time.Time) (cron.Schedule, error) {
	sched, err := cron.ParseStandard(strings.TrimSpace(spec))
	if err != nil {
		return nil, err
	}
	if sched.Next(now).IsZero() {
		return nil, fmt.Errorf("no occurrence in the five years after %s", now.Format(time.RFC3339))
	}
	return sched, nil
}

// MissedSlot returns the latest slot in (earliest, now] and whether there is
// one. A slot before earliest was either scheduled already or is older than
// the starting deadline. Downtime produces a single catch up run for the most
// recent slot instead of a run per missed slot. A schedule without any slot
// yields false.
//
// The slot is found by bisection, so a long downtime with a frequent
// schedule costs a few dozen Next calls rather than one per missed slot.
func MissedSlot(sched cron.Schedule, earliest, now time.Time) (time.Time, bool) {
	// Slots are whole seconds; work on whole seconds so the interval can
	// not get stuck between them.
	lo, hi := earliest.Truncate(time.Second), now.Truncate(time.Second)
	if sched.Next(lo).After(now) {
		// The first slot after earliest is still ahead.
		return time.Time{}, false
	}
	// Invariant: a slot exists after lo and not after now, and none exists
	// in [hi, now].
	for hi.Sub(lo) > time.Second {
		mid := lo.Add(hi.Sub(lo) / 2).Truncate(time.Second)
		if sched.Next(mid).After(now) {
			hi = mid
		} else {
			lo = mid
		}
	}
	slot := sched.Next(lo)
	if slot.IsZero() || slot.After(now) {
		return time.Time{}, false
	}
	return slot, true
}

// NextSlot returns the first slot after t.
func NextSlot(sched cron.Schedule, t time.Time) time.Time {
	return sched.Next(t)
}
