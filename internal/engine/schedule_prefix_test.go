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

	cron "github.com/robfig/cron/v3"
)

// A timezone prefix without a zone, a space or an expression behind it made
// the pinned cron library slice the zone out of the spec and panic. Every
// such spec is an error now, with a message that names the problem.
func TestParseScheduleRejectsTimezonePrefixesWithoutExpression(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		spec string
	}{
		"zone without an expression":         {"CRON_TZ=Europe/Moscow"},
		"prefix without a zone":              {"CRON_TZ="},
		"short prefix without a zone":        {"TZ="},
		"short prefix without an expression": {"TZ=UTC"},
		"a tab is not the separator":         {"CRON_TZ=UTC\t@hourly"},
		"nothing but spaces after the zone":  {"CRON_TZ=UTC   "},
		"zone left empty before the space":   {"TZ=  @hourly"},
		"the check runs on the trimmed spec": {"\t CRON_TZ=Europe/Moscow \n"},
	}
	for name, tc := range cases {
		sched, err := ParseSchedule(tc.spec, now)
		if err == nil {
			t.Errorf("%s: ParseSchedule(%q) = %v, want an error", name, tc.spec, sched)
			continue
		}
		if !strings.Contains(err.Error(), "a timezone prefix needs a zone, a space and an expression") {
			t.Errorf("%s: ParseSchedule(%q) error = %v, want one about the missing zone, space and expression", name, tc.spec, err)
		}
	}
}

// Prefixed schedules that carry the zone, the space and the expression keep
// working, whatever whitespace surrounds them.
func TestParseScheduleAcceptsTimezonePrefixes(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		spec string
	}{
		"five fields behind the zone":  {"CRON_TZ=Europe/Moscow 30 9 * * 1-5"},
		"the short prefix":             {"TZ=UTC 0 9 * * *"},
		"descriptor behind the zone":   {"CRON_TZ=Europe/Moscow @hourly"},
		"whitespace around and inside": {"  CRON_TZ=Europe/Moscow   @hourly  "},
	}
	for name, tc := range cases {
		sched, err := ParseSchedule(tc.spec, now)
		if err != nil {
			t.Errorf("%s: ParseSchedule(%q) unexpected error: %v", name, tc.spec, err)
			continue
		}
		if sched == nil {
			t.Errorf("%s: ParseSchedule(%q) = nil, want a schedule", name, tc.spec)
			continue
		}
		if sched.Next(now).IsZero() {
			t.Errorf("%s: ParseSchedule(%q) schedule has no next slot", name, tc.spec)
		}
	}
}

// The empty and the whitespace-only spec stay errors of the library; no
// input panics.
func TestParseScheduleRejectsEmptySpecs(t *testing.T) {
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	for _, spec := range []string{"", "   ", "\t\n"} {
		sched, err := ParseSchedule(spec, now)
		if err == nil {
			t.Errorf("ParseSchedule(%q) = %v, want an error", spec, sched)
		}
	}
}

// The recover is testable through the seam: a parser that panics comes back
// as an error that names the panic, and ParseSchedule hands it the real
// parser.
func TestParseWithTurnsAPanicIntoAnError(t *testing.T) {
	sched, err := parseWith(func(string) (cron.Schedule, error) {
		panic("slice bounds out of range [-1:]")
	}, "CRON_TZ=Europe/Moscow")
	if sched != nil {
		t.Errorf("parseWith() schedule = %v, want nil", sched)
	}
	if err == nil {
		t.Fatal("parseWith() error = nil, want one about the panic")
	}
	if !strings.Contains(err.Error(), "the schedule parser failed") || !strings.Contains(err.Error(), "slice bounds out of range [-1:]") {
		t.Errorf("parseWith() error = %v, want one that names the parser and the panic", err)
	}
}
