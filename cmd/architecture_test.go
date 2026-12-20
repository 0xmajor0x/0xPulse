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
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The constants table of "8. Constants and timings" in docs/architecture.md
// is where a reader looks up the limits of the engine. A limit the engine
// declares but the table leaves out is a limit nobody reads; the table
// drifted that way once (#157: MaxParamsBytes, MaxStatusNodes and
// MaxStatusNodesBytes were missing). The test parses the package the way the
// README tests read their files, and names what is missing when the two
// drift apart.

// engineLimitConstants returns the names of the exported constants of
// internal/engine whose name starts with Max, collected from every non-test
// .go file of the package.
func engineLimitConstants(t *testing.T) []string {
	t.Helper()
	dir := filepath.Join("..", "internal", "engine")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("reading %s: %v", dir, err)
	}
	var names []string
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Join(dir, entry.Name()), nil, 0)
		if err != nil {
			t.Fatalf("parsing %s: %v", entry.Name(), err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok || gen.Tok != token.CONST {
				continue
			}
			for _, spec := range gen.Specs {
				value, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for _, name := range value.Names {
					if name.IsExported() && strings.HasPrefix(name.Name, "Max") {
						names = append(names, name.Name)
					}
				}
			}
		}
	}
	if len(names) == 0 {
		t.Fatalf("internal/engine declares no exported constant whose name starts with Max: the test lost its subject")
	}
	slices.Sort(names)
	return names
}

// architectureConstantsSection returns the text of "8. Constants and
// timings" in docs/architecture.md, from its heading line to the line
// before the next heading.
func architectureConstantsSection(t *testing.T) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "docs", "architecture.md"))
	if err != nil {
		t.Fatalf("reading docs/architecture.md: %v", err)
	}
	lines := strings.Split(string(data), "\n")
	start := slices.Index(lines, "## 8. Constants and timings")
	if start < 0 {
		t.Fatalf("docs/architecture.md has no '## 8. Constants and timings' section")
	}
	end := len(lines)
	for i := start + 1; i < len(lines); i++ {
		if strings.HasPrefix(lines[i], "## ") {
			end = i
			break
		}
	}
	return strings.Join(lines[start:end], "\n")
}

// TestArchitectureConstantsTableNamesEveryEngineLimit keeps the constants
// table of docs/architecture.md, section 8, equal to the limits the engine
// declares: every exported constant of internal/engine whose name starts
// with Max must appear in the section as a back-quoted word.
func TestArchitectureConstantsTableNamesEveryEngineLimit(t *testing.T) {
	limits := engineLimitConstants(t)
	section := architectureConstantsSection(t)
	var missing []string
	for _, name := range limits {
		if !strings.Contains(section, "`"+name+"`") {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		t.Fatalf("the constants table of docs/architecture.md has no row for: %v; "+
			"add a row to the table of docs/architecture.md, section 8", missing)
	}
}
