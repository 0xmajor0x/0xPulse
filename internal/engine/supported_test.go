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
	"os"
	"slices"
	"strings"
	"testing"
)

// TestSupportedKubernetesMinorsMatchTheVersionsFile keeps the constant and
// hack/k8s-versions.txt equal. The file is the source for CI (one e2e leg per
// minor) and for the daily drift workflow that compares it with upstream, so
// the constant cannot fall behind the file without a failing pull request,
// and the file cannot drift behind upstream without the drift workflow
// opening the issue that makes somebody change both together. The test skips
// comments and blank lines and reads the first column of the rest, the same
// lines hack/k8s-versions.sh minors prints.
func TestSupportedKubernetesMinorsMatchTheVersionsFile(t *testing.T) {
	data, err := os.ReadFile("../../hack/k8s-versions.txt")
	if err != nil {
		t.Fatalf("reading hack/k8s-versions.txt: %v", err)
	}
	var file []string
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || strings.HasPrefix(fields[0], "#") {
			continue
		}
		file = append(file, fields[0])
	}
	if len(file) == 0 {
		t.Fatal("hack/k8s-versions.txt lists no minors; the constant of internal/engine/supported.go needs the same list")
	}
	if !slices.Equal(file, SupportedKubernetesMinors) {
		t.Fatalf("hack/k8s-versions.txt lists %v but engine.SupportedKubernetesMinors is %v: "+
			"update SupportedKubernetesMinors in internal/engine/supported.go so the binary knows what CI tests",
			file, SupportedKubernetesMinors)
	}
}

// TestCheckKubernetesVersion pins the verdicts and the messages for the
// shapes a /version endpoint answers with: the empty string, text that is no
// version, a build without a patch, a pre-release, a build-metadata suffix, a
// vendor suffix, every supported minor, the minors below and above, a
// two-digit minor, and a nil or empty supported list.
func TestCheckKubernetesVersion(t *testing.T) {
	supported := []string{"1.36", "1.37", "1.38"}
	for _, tc := range []struct {
		name       string
		gitVersion string
		list       []string
		wantOK     bool
		wantMsg    string
	}{
		{"the empty string", "", supported, false,
			`Kubernetes server version "" is not a version this engine can read (supported minors: 1.36, 1.37, 1.38)`},
		{"text that is not a version", "yesterday", supported, false,
			`Kubernetes server version "yesterday" is not a version this engine can read (supported minors: 1.36, 1.37, 1.38)`},
		{"a version without a minor", "v1", supported, false,
			`Kubernetes server version "v1" is not a version this engine can read (supported minors: 1.36, 1.37, 1.38)`},
		{"text that looks like a version", "vX.Y.Z", supported, false,
			`Kubernetes server version "vX.Y.Z" is not a version this engine can read (supported minors: 1.36, 1.37, 1.38)`},
		{"a build without a patch", "v1.37", supported, true, ""},
		{"a pre-release", "v1.38.0-alpha.1", supported, true, ""},
		{"build metadata", "v1.37.0+build.5", supported, true, ""},
		{"a vendor suffix", "v1.37.0-eks-cbe051e", supported, true, ""},
		{"the oldest supported minor", "v1.36.4", supported, true, ""},
		{"the middle supported minor", "v1.37.0", supported, true, ""},
		{"the newest supported minor", "v1.38.0", supported, true, ""},
		{"the minor below the range", "v1.35.3", supported, false,
			"Kubernetes server version v1.35.3 is outside the supported minors (1.36, 1.37, 1.38)"},
		{"the minor above the range", "v1.39.0", supported, false,
			"Kubernetes server version v1.39.0 is outside the supported minors (1.36, 1.37, 1.38)"},
		{"a two-digit minor", "v1.105.3", supported, false,
			"Kubernetes server version v1.105.3 is outside the supported minors (1.36, 1.37, 1.38)"},
		{"a two-digit minor that is supported", "v1.105.3", []string{"1.105"}, true, ""},
		{"a nil list", "v1.37.0", nil, false,
			"the list of supported Kubernetes minors is empty: nothing counts as supported"},
		{"an empty list", "v1.37.0", []string{}, false,
			"the list of supported Kubernetes minors is empty: nothing counts as supported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ok, message := CheckKubernetesVersion(tc.gitVersion, tc.list)
			if ok != tc.wantOK {
				t.Errorf("CheckKubernetesVersion(%q, %v) ok = %t, want %t", tc.gitVersion, tc.list, ok, tc.wantOK)
			}
			if message != tc.wantMsg {
				t.Errorf("CheckKubernetesVersion(%q, %v) message = %q, want %q",
					tc.gitVersion, tc.list, message, tc.wantMsg)
			}
		})
	}
}
