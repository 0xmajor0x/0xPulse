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
// second for good. A prefix that carries no zone, no space or no expression
// behind it is rejected before the library is called: the library slices the
// zone out of the spec and panics when the separator is missing. ParseSchedule
// never panics.
func ParseSchedule(spec string, now time.Time) (cron.Schedule, error) {
	trimmed := strings.TrimSpace(spec)
	if err := checkTimezonePrefix(trimmed); err != nil {
		return nil, err
	}
	sched, err := parseWith(cron.ParseStandard, trimmed)
	if err != nil {
		return nil, err
	}
	if sched.Next(now).IsZero() {
		return nil, fmt.Errorf("no occurrence in the five years after %s", now.Format(time.RFC3339))
	}
	return sched, nil
}

// checkTimezonePrefix rejects a spec that carries a timezone prefix and
// nothing behind it the library could parse. The library reads the zone from
// the text between "=" and the first space and panics when the spec carries
// no space at all, so the shape is checked here first: the zone must be
// non-empty, followed by at least one space and then the expression. A tab is
// not the separator the library looks for, and the name of the zone itself is
// validated by the library (time.LoadLocation).
func checkTimezonePrefix(spec string) error {
	for _, prefix := range []string{"CRON_TZ=", "TZ="} {
		if !strings.HasPrefix(spec, prefix) {
			continue
		}
		zone, expr, _ := strings.Cut(spec[len(prefix):], " ")
		if strings.TrimSpace(zone) == "" || strings.TrimSpace(expr) == "" {
			return fmt.Errorf("a timezone prefix needs a zone, a space and an expression: %q", spec)
		}
		return nil
	}
	return nil
}

// parseWith calls the parser and turns a panic of it into an error, so that
// the next malformed spec of the same kind costs one error line instead of a
// panic on every reconcile.
func parseWith(parse func(string) (cron.Schedule, error), spec string) (sched cron.Schedule, err error) {
	defer func() {
		if r := recover(); r != nil {
			sched, err = nil, fmt.Errorf("the schedule parser failed: %v", r)
		}
	}()
	return parse(spec)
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
