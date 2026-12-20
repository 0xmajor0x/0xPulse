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

package sdk

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// resetFlags clears the package flags between tests.
func resetFlags(t *testing.T) {
	t.Helper()
	flagNode, flagParams, flagParamsFile = "", "", ""
	t.Setenv(EnvInput, "")
}

func TestReadInputFromEnv(t *testing.T) {
	resetFlags(t)
	deadline := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	t.Setenv(EnvInput, `{"node":"w1","deadline":"2026-12-19T12:00:00Z","params":{"maxTaints":1},
		"run":{"name":"r1","namespace":"ns","test":"taints","plugin":"taints","trigger":"Schedule"}}`)

	in, err := ReadInput()
	if err != nil {
		t.Fatal(err)
	}
	if in.Node != "w1" || in.Run.Name != "r1" || in.Run.Trigger != TriggerSchedule ||
		in.Deadline == nil || !in.Deadline.Equal(deadline) {
		t.Errorf("ReadInput() = %+v", in)
	}
	if in.APIVersion != APIVersion {
		t.Errorf("APIVersion = %q, want %q", in.APIVersion, APIVersion)
	}
	p := struct {
		MaxTaints int `json:"maxTaints"`
	}{}
	if err := in.DecodeParams(&p); err != nil || p.MaxTaints != 1 {
		t.Errorf("DecodeParams() = %+v, %v", p, err)
	}
}

func TestReadInputFlagsOverrideTheEnvironment(t *testing.T) {
	resetFlags(t)
	t.Setenv(EnvInput, `{"node":"from-env","params":{"a":1}}`)
	flagNode = "from-flag"
	flagParams = `{"b":2}`

	in, err := ReadInput()
	if err != nil {
		t.Fatal(err)
	}
	if in.Node != "from-flag" {
		t.Errorf("Node = %q, want the flag to win", in.Node)
	}
	if _, has := in.Params["a"]; has || in.Params["b"] != json.Number("2") {
		t.Errorf("Params = %v, want them replaced by the flag, numbers as json.Number", in.Params)
	}
}

func TestReadInputParamsFile(t *testing.T) {
	resetFlags(t)
	path := filepath.Join(t.TempDir(), "params.json")
	if err := os.WriteFile(path, []byte(`{"maxTaints":3}`), 0o600); err != nil {
		t.Fatal(err)
	}
	flagNode = "w1"
	flagParamsFile = path

	in, err := ReadInput()
	if err != nil || in.Params["maxTaints"] != json.Number("3") {
		t.Errorf("ReadInput() = %+v, %v, want the number as it was written", in, err)
	}
}

func TestReadInputErrors(t *testing.T) {
	cases := map[string]func(t *testing.T){
		"no node": func(t *testing.T) { resetFlags(t) },
		"broken env": func(t *testing.T) {
			resetFlags(t)
			t.Setenv(EnvInput, `{not json`)
		},
		"broken params": func(t *testing.T) {
			resetFlags(t)
			flagNode, flagParams = "w1", `[1]`
		},
		"unknown apiVersion": func(t *testing.T) {
			resetFlags(t)
			t.Setenv(EnvInput, `{"node":"w1","apiVersion":"nodehealth.io/v2"}`)
		},
		"missing params file": func(t *testing.T) {
			resetFlags(t)
			flagNode, flagParamsFile = "w1", filepath.Join(t.TempDir(), "missing.json")
		},
	}
	for name, setup := range cases {
		t.Run(name, func(t *testing.T) {
			setup(t)
			if _, err := ReadInput(); err == nil {
				t.Error("ReadInput() accepted an unusable input")
			}
			resetFlags(t)
		})
	}
}

func TestDecodeParams(t *testing.T) {
	type config struct {
		MaxTaints int      `json:"maxTaints"`
		Ignore    []string `json:"ignore"`
	}
	// No params: the defaults survive.
	cfg := config{MaxTaints: 5}
	if (&Input{}).DecodeParams(&cfg) != nil || cfg.MaxTaints != 5 {
		t.Errorf("defaults were not kept: %+v", cfg)
	}
	// Unknown fields are rejected, so typos fail loudly.
	cfg = config{}
	err := (&Input{Params: map[string]any{"maxtaints": float64(1)}}).DecodeParams(&cfg)
	if err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Errorf("DecodeParams() error = %v, want an unknown field error", err)
	}
	cfg = config{}
	in := &Input{Params: map[string]any{"maxTaints": float64(2), "ignore": []any{"a"}}}
	if err := in.DecodeParams(&cfg); err != nil || cfg.MaxTaints != 2 || len(cfg.Ignore) != 1 {
		t.Errorf("DecodeParams() = %+v, %v", cfg, err)
	}
}

func TestStatusValid(t *testing.T) {
	for _, status := range []Status{Pass, Fail} {
		if !status.Valid() {
			t.Errorf("Status %q must be valid", status)
		}
	}
	for _, status := range []Status{"", "pass", "Unknown"} {
		if status.Valid() {
			t.Errorf("Status %q must be invalid", status)
		}
	}
}

func TestEncodeProducesTheResultLineTheEngineParses(t *testing.T) {
	res := Passf("node w1 has %d taint(s)", 0).
		WithMetrics(map[string]float64{"taints": 0}).
		WithDetails([]Detail{{Name: "k", Value: "v"}})

	line, err := Encode(res)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(line, []byte("\n")) {
		t.Error("Encode() must produce a single line")
	}
	var decoded Result
	if err := json.Unmarshal(line, &decoded); err != nil {
		t.Fatalf("Encode() produced invalid JSON: %v", err)
	}
	if decoded.Status != Pass || decoded.Summary != "node w1 has 0 taint(s)" ||
		decoded.Metrics["taints"] != 0 || len(decoded.Details) != 1 || decoded.Details[0].Name != "k" {
		t.Errorf("Encode() round trip = %+v", decoded)
	}

	var buf bytes.Buffer
	// EmitTo writes through an io.Writer, so a buffer is enough to check the newline.
	if err := EmitTo(&buf, res); err != nil {
		t.Fatal(err)
	}
	if !strings.HasSuffix(buf.String(), "\n") {
		t.Error("EmitTo() must end the result with a newline")
	}
}

func TestFailf(t *testing.T) {
	res := Failf("node %s has %d taint(s)", "w1", 3)
	if res.Status != Fail || res.Summary != "node w1 has 3 taint(s)" {
		t.Errorf("Failf() = %+v", res)
	}
}

func TestDecodeParamsRejectsUnknownKeysExactly(t *testing.T) {
	type inner struct {
		Depth int `json:"depth"`
	}
	type config struct {
		MaxTaints int               `json:"maxTaints"`
		Nested    inner             `json:"nested"`
		List      []inner           `json:"list"`
		Labels    map[string]string `json:"labels"`
		ignored   int
	}
	cases := map[string]map[string]any{
		"case mismatch":         {"maxtaints": float64(1)},
		"unknown top level":     {"nope": float64(1)},
		"unknown nested":        {"nested": map[string]any{"deep": float64(1)}},
		"unexported is not key": {"ignored": "x"},
	}
	for name, params := range cases {
		err := (&Input{Params: params}).DecodeParams(&config{})
		if err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Errorf("%s: DecodeParams() error = %v, want an unknown field error", name, err)
		}
	}
	// Everything that is declared is accepted, with arbitrary map keys.
	cfg := config{ignored: 7}
	err := (&Input{Params: map[string]any{
		"maxTaints": float64(1),
		"nested":    map[string]any{"depth": float64(2)},
		"labels":    map[string]any{"anything": "ok"},
	}}).DecodeParams(&cfg)
	if err != nil || cfg.MaxTaints != 1 || cfg.Nested.Depth != 2 || cfg.Labels["anything"] != "ok" {
		t.Errorf("DecodeParams() = %+v, %v", cfg, err)
	}
	if err := (&Input{Params: map[string]any{"a": 1}}).DecodeParams(&cfg.MaxTaints); err == nil {
		t.Error("DecodeParams() accepted a pointer to a non-struct")
	}
}

func TestDecodeParamsRejectsWrongCaseKeysInsideMapStructValues(t *testing.T) {
	type inner struct {
		MaxTaints int `json:"maxTaints"`
	}
	type config struct {
		Groups  map[string]inner            `json:"groups"`
		Ptrs    map[string]*inner           `json:"ptrs"`
		Lists   map[string][]inner          `json:"lists"`
		Nested  map[string]map[string]inner `json:"nested"`
	}

	badCases := map[string]map[string]any{
		"wrong-case in map struct value": {
			"groups": map[string]any{"ArbitraryKey": map[string]any{"maxtaints": float64(5)}},
		},
		"wrong-case in map pointer struct value": {
			"ptrs": map[string]any{"k": map[string]any{"MAXTAINTS": float64(2)}},
		},
		"wrong-case in map slice struct value": {
			"lists": map[string]any{"k": []any{map[string]any{"maxtaints": float64(3)}}},
		},
		"wrong-case in nested map struct value": {
			"nested": map[string]any{"outer": map[string]any{"inner": map[string]any{"maxtaints": float64(4)}}},
		},
	}
	for name, params := range badCases {
		err := (&Input{Params: params}).DecodeParams(&config{})
		if err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Errorf("%s: DecodeParams() error = %v, want unknown field error", name, err)
		}
	}

	var cfg config
	err := (&Input{Params: map[string]any{
		"groups": map[string]any{"Any-Case-Key": map[string]any{"maxTaints": float64(5)}},
		"ptrs":   map[string]any{"p": map[string]any{"maxTaints": float64(2)}},
		"lists":  map[string]any{"l": []any{map[string]any{"maxTaints": float64(3)}}},
		"nested": map[string]any{"o": map[string]any{"i": map[string]any{"maxTaints": float64(4)}}},
	}}).DecodeParams(&cfg)
	if err != nil {
		t.Fatalf("DecodeParams() unexpected error: %v", err)
	}
	if cfg.Groups["Any-Case-Key"].MaxTaints != 5 || cfg.Ptrs["p"].MaxTaints != 2 ||
		cfg.Lists["l"][0].MaxTaints != 3 || cfg.Nested["o"]["i"].MaxTaints != 4 {
		t.Errorf("DecodeParams() decoded unexpected values: %+v", cfg)
	}
}
