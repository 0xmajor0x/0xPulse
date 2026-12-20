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

// Package engine holds the parts of node-health-engine that do not talk to
// the Kubernetes API: naming, scheduling, queue budgets, the plugin result
// contract and the plugin Pod. Everything here is a pure function of its
// inputs, so the controllers stay thin and the logic is unit tested.
package engine

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/nodehealth-io/node-health-engine/api/v1alpha1"
)

const (
	// nameMaxLength is the limit for resource names (DNS subdomain).
	nameMaxLength = 253
	// PodPrefix starts the name of every plugin Pod.
	PodPrefix = "nhe-"
	// ContainerName is the name of the plugin container in a plugin Pod.
	ContainerName = "plugin"
)

// RunName returns the name of the CheckRun of a cron slot. It is
// deterministic, so scheduling the same slot twice creates the run once.
func RunName(test, node string, slot time.Time) string {
	return buildName(test, node, fmt.Sprintf("%d", slot.Unix()))
}

// MaxTriggerNonceBytes caps the nodehealth.io/trigger annotation. A nonce
// has to be new, not long - a UUID, a timestamp, a commit fits into 128
// bytes - and the value is copied into status.lastTrigger and into the
// annotation of every CheckRun the trigger fires, so an unbounded value
// would be multiplied into the API server with it.
const MaxTriggerNonceBytes = 128

// TriggerRunName returns the name of the CheckRun created by the
// nodehealth.io/trigger annotation. It is deterministic in the nonce, so
// retrying a trigger creates the run once.
func TriggerRunName(test, node, nonce string) string {
	return buildName(test, node, "trg-"+shortHash(nonce))
}

// NameOfEngineRun returns the name the engine gives the CheckRun of a spec,
// and reports whether the spec is shaped like a run the engine makes. A run
// created by hand never is (the engine names none of them), and a scheduled
// run without the cron slot it belongs to is not: the engine always knows
// the slot it named. A trigger run is named by the nonce the engine stamps
// on it under AnnotationTrigger; the engine fires only on a non-empty
// annotation of at most MaxTriggerNonceBytes bytes, so a trigger run
// without a nonce on it, or with one longer than the cap, is not one of its
// runs either. The empty name pairs with ok == false.
func NameOfEngineRun(spec v1alpha1.CheckRunSpec, annotations map[string]string) (string, bool) {
	switch spec.Trigger {
	case v1alpha1.TriggerSchedule:
		if spec.ScheduledTime == nil {
			return "", false
		}
		return RunName(spec.Test, spec.Node, spec.ScheduledTime.Time), true
	case v1alpha1.TriggerByEvent:
		nonce := annotations[v1alpha1.AnnotationTrigger]
		if nonce == "" || len(nonce) > MaxTriggerNonceBytes {
			return "", false
		}
		return TriggerRunName(spec.Test, spec.Node, nonce), true
	}
	return "", false
}

func buildName(parts ...string) string {
	clean := make([]string, len(parts))
	lossy := false
	for i, p := range parts {
		clean[i] = sanitizeName(p)
		lossy = lossy || clean[i] != p
	}
	// Join sanitized parts with '.' (valid in DNS-1123 subdomains and label
	// values, and never produced by sanitizeName), so hyphens inside a part
	// such as ("a-b", "c") vs ("a", "b-c") cannot collide.
	name := strings.Join(clean, ".")
	// A hash keeps names unique when sanitizing lost information, and marks
	// names that had to be shortened.
	if lossy || len(name) > nameMaxLength {
		digest := shortHash(strings.Join(parts, "\x00"))
		if room := nameMaxLength - len(digest) - 1; len(name) > room {
			name = name[:room]
		}
		name = strings.TrimRight(name, "-.") + "." + digest
	}
	return name
}

// sanitizeName turns s into a valid DNS label fragment.
func sanitizeName(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	dash := false
	for _, r := range strings.ToLower(s) {
		ok := r == '-' || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')
		if !ok {
			if !dash && b.Len() > 0 {
				b.WriteByte('-')
				dash = true
			}
			continue
		}
		if r == '-' {
			if dash {
				continue
			}
			dash = true
		} else {
			dash = false
		}
		b.WriteRune(r)
	}
	out := strings.TrimRight(b.String(), "-")
	if out == "" {
		return "x"
	}
	return out
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:4])
}

// PodName returns the name of the plugin Pod of a CheckRun. It is derived
// from the UID, so a reconciler that restarts finds the Pod it created
// before.
func PodName(uid types.UID, namespace, name string) string {
	if uid == "" {
		return PodPrefix + shortHash(namespace+"/"+name)
	}
	return PodPrefix + strings.ToLower(string(uid))
}

// OwnedPrefix is the label and taint key prefix the engine owns on nodes:
// anything under it is managed by the engine and may be removed.
const OwnedPrefix = "nodehealth.io/"

// IsOwnedKey reports whether a node label or taint key belongs to the engine.
func IsOwnedKey(key string) bool {
	return strings.HasPrefix(key, OwnedPrefix)
}

// IsActive reports whether a CheckRun still counts against queue capacity:
// it is pending or running and not being deleted.
func IsActive(run *v1alpha1.CheckRun) bool {
	if !run.DeletionTimestamp.IsZero() {
		return false
	}
	switch run.Status.Phase {
	case "", v1alpha1.CheckRunPending, v1alpha1.CheckRunRunning:
		return true
	}
	return false
}
