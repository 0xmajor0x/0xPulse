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
	"path/filepath"
	"strings"
	"testing"
)

// The repository was renamed to 0xPulse (#10): the module path, the images,
// Kustomize, the chart, the scripts and the documents carry the new name,
// while the API group nodehealth.io, the NHE_* variables and the metrics
// node_health_engine_* keep the old names on purpose. The working title
// survives in exactly one place, the sentence of the README that says the
// project was formerly called so; anywhere else it is a regression that this
// test catches before a reviewer has to. The module host of the old module
// path is gone without exception.
//
// Both patterns live in this file, so the walk skips it.
func TestNoWorkingTitleLeft(t *testing.T) {
	const (
		// Both patterns are built from pieces so that a grep for the working
		// title over the tree finds nothing but the sentence of the README
		// and no constant of this file.
		workingTitle = "node-health-" + "engine"
		moduleHost   = "nodehealth" + "-io"
		readmeMarker = "formerly called"
	)
	root := ".."
	self, err := filepath.Abs("rename_test.go")
	if err != nil {
		t.Fatalf("resolving the path of this test: %v", err)
	}
	titleHits := 0
	walkErr := filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if rel == "." || rel == ".." {
			return nil
		}
		// Git internals and build output only: every other file of the tree
		// is text this test can read. .git is a directory in a clone and a
		// file that points at the git dir of the main tree in a git worktree;
		// skip it either way.
		if rel == filepath.FromSlash(".git") {
			if d.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		if d.IsDir() {
			if rel == filepath.FromSlash("bin") {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() {
			return nil
		}
		abs, err := filepath.Abs(path)
		if err != nil {
			return err
		}
		if abs == self {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for i, line := range strings.Split(string(data), "\n") {
			if strings.Contains(line, moduleHost) {
				t.Errorf("%s:%d: the module host %q survived the rename (#10)", path, i+1, moduleHost)
			}
			if !strings.Contains(line, workingTitle) {
				continue
			}
			if rel == filepath.FromSlash("README.md") {
				titleHits++
				if !strings.Contains(line, readmeMarker) {
					t.Errorf("%s:%d: the one README line that may carry the working title must say it was %q",
						path, i+1, readmeMarker)
				}
				continue
			}
			t.Errorf("%s:%d: the working title %q survived the rename to 0xPulse (#10)", path, i+1, workingTitle)
		}
		return nil
	})
	if walkErr != nil {
		t.Fatalf("walking the tree below %s: %v", root, walkErr)
	}
	if titleHits != 1 {
		t.Fatalf("README.md carries the working title on %d lines, want exactly 1: "+
			"the sentence that says the project was formerly called so", titleHits)
	}
}
