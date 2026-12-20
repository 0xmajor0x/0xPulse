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

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// The recipes of install and uninstall used to run kustomize with
// 2>/dev/null || true, so a failing build of the CRDs ended as
// "No CRDs to install; skipping." and make exited 0 (#126). The build must
// fail the recipe, with its stderr in the output, and kubectl must only be
// called with what a successful build produced. The test drives the real
// Makefile of the tree with two stubs: a kustomize that behaves as each case
// needs, and a kubectl that records its arguments and its standard input.
// -o manifests -o kustomize keeps make from building the tool prerequisites,
// which are not installed everywhere the unit tests run; the Makefile takes
// KUSTOMIZE and KUBECTL from its environment.
func TestMakeInstallFailsWhenTheCRDBuildFails(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the stubs are bash scripts and make -C needs a POSIX shell")
	}
	if _, err := exec.LookPath("make"); err != nil {
		t.Skip("make is not on PATH")
	}
	for _, tc := range []struct {
		name        string
		target      string
		stub        string
		wantErr     string // non-empty: make must fail and the output must carry it
		wantSkipped string // non-empty: the output must carry the skipping message
		wantDoc     bool   // the kubectl stub must have received the document
	}{
		{
			name:    "install fails with the build",
			target:  "install",
			stub:    failStubBody,
			wantErr: "error: the CRD build failed",
		},
		{
			name:    "install applies the document",
			target:  "install",
			stub:    documentStubBody,
			wantDoc: true,
		},
		{
			name:        "install reports nothing to install",
			target:      "install",
			stub:        emptyStubBody,
			wantSkipped: "No CRDs to install; skipping.",
		},
		{
			name:    "uninstall fails with the build",
			target:  "uninstall",
			stub:    failStubBody,
			wantErr: "error: the CRD build failed",
		},
		{
			name:    "uninstall deletes the document",
			target:  "uninstall",
			stub:    documentStubBody,
			wantDoc: true,
		},
		{
			name:        "uninstall reports nothing to delete",
			target:      "uninstall",
			stub:        emptyStubBody,
			wantSkipped: "No CRDs to delete; skipping.",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "kubectl.log")
			kustomize := writeStub(t, dir, "kustomize", tc.stub)
			kubectl := writeStub(t, dir, "kubectl", kubectlStubBody)

			cmd := exec.Command("make", "-C", "..", "-o", "manifests", "-o", "kustomize", tc.target)
			cmd.Env = append(os.Environ(),
				"KUSTOMIZE="+kustomize,
				"KUBECTL="+kubectl,
				"KUBECTL_LOG="+log,
			)
			out, err := cmd.CombinedOutput()
			if tc.wantErr != "" {
				if err == nil {
					t.Fatalf("make %s exited 0 although the kustomize build fails; output:\n%s", tc.target, out)
				}
				if !strings.Contains(string(out), tc.wantErr) {
					t.Fatalf("make %s error = %v, the output does not carry %q:\n%s", tc.target, err, tc.wantErr, out)
				}
				if _, statErr := os.Stat(log); !os.IsNotExist(statErr) {
					t.Errorf("the kubectl stub was called although the build failed: %v", statErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("make %s error = %v, output:\n%s", tc.target, err, out)
			}
			if tc.wantSkipped != "" && !strings.Contains(string(out), tc.wantSkipped) {
				t.Errorf("make %s output does not carry %q:\n%s", tc.target, tc.wantSkipped, out)
			}
			if tc.wantDoc {
				raw, readErr := os.ReadFile(log)
				if readErr != nil {
					t.Fatalf("the kubectl stub logged nothing: %v", readErr)
				}
				if !strings.Contains(string(raw), documentStubOutput) {
					t.Errorf("kubectl received %q, want the CRD document", raw)
				}
			}
		})
	}
}

// writeStub writes a bash script into dir, executable from Go, and returns
// its path.
func writeStub(t *testing.T, dir, name, body string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte("#!/usr/bin/env bash\n"+body), 0o755); err != nil {
		t.Fatalf("writing %s: %v", name, err)
	}
	return path
}

const (
	// documentStubOutput is one line of the document the kustomize stub of a
	// successful build prints, asserted in the kubectl log.
	documentStubOutput = "kind: CustomResourceDefinition"
	// failStubBody makes the kustomize stub fail the way a broken build does:
	// a message on stderr and exit 1.
	failStubBody = "echo \"error: the CRD build failed\" >&2\nexit 1\n"
	// documentStubBody makes the kustomize stub succeed and print the document.
	documentStubBody = "echo 'apiVersion: apiextensions.k8s.io/v1'\necho 'kind: CustomResourceDefinition'\n"
	// emptyStubBody makes the kustomize stub succeed with no output.
	emptyStubBody = ""
	// kubectlStubBody makes the kubectl stub append its arguments and its
	// standard input to the file $KUBECTL_LOG names.
	kubectlStubBody = `{ printf 'ARGS: %s\n' "$*"; cat; } >> "$KUBECTL_LOG"`
)
