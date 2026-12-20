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
	"slices"
	"strings"
)

// SupportedKubernetesMinors are the Kubernetes minors this manager supports,
// oldest first, as major.minor. It mirrors hack/k8s-versions.txt, the file CI
// reads (hack/k8s-versions.sh, .github/workflows/test-e2e.yml) and the daily
// drift workflow (k8s-matrix-drift.yml) keeps current against upstream: the
// file is the source for CI, the constant is what the binary knows, and
// TestSupportedKubernetesMinorsMatchTheVersionsFile fails when the two
// disagree.
var SupportedKubernetesMinors = []string{"1.36", "1.37", "1.38"}

// CheckKubernetesVersion reports whether gitVersion, the string the /version
// endpoint of an API server answers with, runs one of the minors in
// supported. The message is empty when ok, and otherwise a line that reads
// well in a log: it names the version that was read and the supported minors,
// and never ends with a period. A nil or empty supported list makes ok false
// with a message that says the list is empty. Whether the server is supported
// is a statement, not a gate: the caller decides what to do with ok.
func CheckKubernetesVersion(gitVersion string, supported []string) (ok bool, message string) {
	if len(supported) == 0 {
		return false, "the list of supported Kubernetes minors is empty: nothing counts as supported"
	}
	minor, valid := kubernetesMinor(gitVersion)
	if !valid {
		return false, fmt.Sprintf("Kubernetes server version %q is not a version this engine can read (supported minors: %s)",
			gitVersion, strings.Join(supported, ", "))
	}
	if !slices.Contains(supported, minor) {
		return false, fmt.Sprintf("Kubernetes server version %s is outside the supported minors (%s)",
			gitVersion, strings.Join(supported, ", "))
	}
	return true, ""
}

// kubernetesMinor cuts the minor a gitVersion names, as major.minor: v1.37.0,
// a vendor suffix such as v1.37.0-eks-cbe051e, a pre-release such as
// v1.38.0-alpha.1 and a build without a patch such as v1.37 all give 1.37.
// It is valid only when the string starts with two dot-separated runs of
// digits after an optional v; the empty string and text that is no version
// are not.
func kubernetesMinor(gitVersion string) (minor string, valid bool) {
	version := strings.TrimPrefix(gitVersion, "v")
	major, rest, found := strings.Cut(version, ".")
	if !found {
		return "", false
	}
	m, _, _ := strings.Cut(rest, ".")
	if !isDigits(major) || !isDigits(m) {
		return "", false
	}
	return major + "." + m, true
}

// isDigits reports whether s is a non-empty run of ASCII digits.
func isDigits(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}
