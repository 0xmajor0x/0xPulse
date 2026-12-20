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
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// num returns a number the way ReadInput puts it into Input.Params.
func num(literal string) any {
	return json.Number(literal)
}

// paramSources are the three places ReadInput takes the params from.
var paramSources = []string{EnvInput, "params", "params-file"}

// paramsInput is the text a source gets for a params object: NHE_INPUT carries
// it inside the Input, the flags carry it as it is.
func paramsInput(source, params string) string {
	if source == EnvInput {
		return `{"node":"w1","params":` + params + `}`
	}
	return params
}

// feedRaw makes ReadInput take raw from source, one of paramSources.
func feedRaw(t *testing.T, source, raw string) {
	t.Helper()
	switch source {
	case EnvInput:
		t.Setenv(EnvInput, raw)
	case "params":
		flagNode, flagParams = "w1", raw
	case "params-file":
		path := filepath.Join(t.TempDir(), "params.json")
		if err := os.WriteFile(path, []byte(raw), 0o600); err != nil {
			t.Fatal(err)
		}
		flagNode, flagParamsFile = "w1", path
	default:
		t.Fatalf("unknown source %q", source)
	}
	t.Cleanup(func() {
		flagNode, flagParams, flagParamsFile = "", "", ""
	})
}

// exactParams carries integers a float64 cannot hold, and a fraction, at the
// top level, in a nested object and in an array of objects.
const exactParams = `{"id":9007199254740993,"max":9223372036854775807,"huge":18446744073709551615,"ratio":1.5,
	"limits":{"min":9223372036854775807},"items":[{"id":18446744073709551615},{"id":9007199254740993}]}`

var exactParamsTree = map[string]any{
	"id":    num("9007199254740993"),
	"max":   num("9223372036854775807"),
	"huge":  num("18446744073709551615"),
	"ratio": num("1.5"),
	"limits": map[string]any{
		"min": num("9223372036854775807"),
	},
	"items": []any{
		map[string]any{"id": num("18446744073709551615")},
		map[string]any{"id": num("9007199254740993")},
	},
}

type exactParamsFields struct {
	ID     int64   `json:"id"`
	Max    int64   `json:"max"`
	Huge   uint64  `json:"huge"`
	Ratio  float64 `json:"ratio"`
	Limits struct {
		Min int64 `json:"min"`
	} `json:"limits"`
	Items []struct {
		ID uint64 `json:"id"`
	} `json:"items"`
}

// Issue #9: a number in the params became a float64 before the plugin saw
// it, and an integer above 2^53 arrived rounded. Whatever the source, every
// number is now a json.Number with the digits it was written with, and
// DecodeParams hands the integers to the fields without a float64 in between.
func TestReadInputKeepsNumbersExact(t *testing.T) {
	for _, source := range paramSources {
		t.Run(source, func(t *testing.T) {
			resetFlags(t)
			feedRaw(t, source, paramsInput(source, exactParams))
			in, err := ReadInput()
			if err != nil {
				t.Fatalf("ReadInput() error = %v", err)
			}
			if !reflect.DeepEqual(in.Params, exactParamsTree) {
				t.Errorf("Params = %#v, want every number as it was written", in.Params)
			}
			var p exactParamsFields
			if err := in.DecodeParams(&p); err != nil {
				t.Fatalf("DecodeParams() error = %v", err)
			}
			if p.ID != 9007199254740993 || p.Max != 9223372036854775807 || p.Huge != 18446744073709551615 ||
				p.Ratio != 1.5 || p.Limits.Min != 9223372036854775807 || len(p.Items) != 2 ||
				p.Items[0].ID != 18446744073709551615 || p.Items[1].ID != 9007199254740993 {
				t.Errorf("DecodeParams() = %+v, want the integers as they were written and 1.5", p)
			}
		})
	}
}

// The contract ignores unknown Input fields, so the validation must be blind
// to them too: a throwaway of another type would look at every number.
func TestReadInputIgnoresUnknownFields(t *testing.T) {
	resetFlags(t)
	t.Setenv(EnvInput, `{"node":"w1","future":{"n":1e999},"params":{"maxTaints":1}}`)

	in, err := ReadInput()
	if err != nil || in.Node != "w1" || in.Params["maxTaints"] != json.Number("1") {
		t.Errorf("ReadInput() = %+v, %v", in, err)
	}
}

// UseNumber() needs a json.Decoder, and a decoder on its own accepts what a
// plugin must never get. Every input here was rejected before json.Number too.
func TestReadInputKeepsWhatItRejects(t *testing.T) {
	for _, source := range paramSources {
		for _, tc := range []struct {
			name    string
			params  string
			after   string
			wantErr string
		}{
			{"data after the value", `{"n":1}`, ` trailing`, "after top-level value"},
			{"a number beyond float64", `{"n":1e999}`, "", "1e999"},
		} {
			t.Run(source+" "+tc.name, func(t *testing.T) {
				resetFlags(t)
				feedRaw(t, source, paramsInput(source, tc.params)+tc.after)
				_, err := ReadInput()
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Errorf("%s: ReadInput() error = %v, want it to mention %q", source, err, tc.wantErr)
				}
			})
		}
	}
}

func TestDecodeParamsNumbersAreExact(t *testing.T) {
	type fields struct {
		ID    int64   `json:"id"`
		Huge  uint64  `json:"huge"`
		Ratio float64 `json:"ratio"`
	}
	cases := []struct {
		name    string
		params  map[string]any
		want    fields
		wantErr string
	}{
		{"int64", map[string]any{"id": num("9223372036854775807")}, fields{ID: math.MaxInt64}, ""},
		{"uint64", map[string]any{"huge": num("18446744073709551615")}, fields{Huge: math.MaxUint64}, ""},
		{"float64", map[string]any{"ratio": num("1.5")}, fields{Ratio: 1.5}, ""},
		{"exponent form", map[string]any{"ratio": num("1.5e3")}, fields{Ratio: 1500}, ""},
		{"negative integer", map[string]any{"id": num("-9007199254740993")}, fields{ID: -9007199254740993}, ""},
		{"a float64 put in by hand", map[string]any{"ratio": float64(1.5)}, fields{Ratio: 1.5}, ""},
		{"integer above 2^64-1", map[string]any{"huge": num("18446744073709551616")}, fields{}, "of type uint64"},
		{"2^63 into int64", map[string]any{"id": num("9223372036854775808")}, fields{}, "of type int64"},
		{"fraction into an integer field", map[string]any{"id": num("1.5")}, fields{}, "of type int64"},
		{"1e999 into float64", map[string]any{"ratio": num("1e999")}, fields{}, "of type float64"},
		{"malformed number", map[string]any{"ratio": num("1e")}, fields{}, "encoding params"},
		{"not a number", map[string]any{"ratio": num("NaN")}, fields{}, "encoding params"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var got fields
			err := (&Input{Params: tc.params}).DecodeParams(&got)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("DecodeParams() error = %v, want it to mention %q", err, tc.wantErr)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Errorf("DecodeParams() = %+v, %v; want %+v", got, err, tc.want)
			}
		})
	}
}

func TestDecodeParamsIntFieldIsExact(t *testing.T) {
	var got struct {
		Count int `json:"count"`
	}
	err := (&Input{Params: map[string]any{"count": num("9007199254740993")}}).DecodeParams(&got)
	if strconv.IntSize < 64 {
		// No int holds 2^53+1 here: it must be refused, never rounded.
		if err == nil {
			t.Fatalf("DecodeParams() = %+v, want an error for a value that does not fit an int", got)
		}
		return
	}
	if err != nil || int64(got.Count) != 9007199254740993 {
		t.Errorf("DecodeParams() = %+v, %v; want 9007199254740993", got, err)
	}
}

// A json.Number is written back as the literal it carries. That is what keeps
// the digits through Input.JSON() and through the first step of DecodeParams.
func TestJSONWritesNumbersAsTheyWereWritten(t *testing.T) {
	in := &Input{Node: "w1", Params: map[string]any{
		"id":    num("9007199254740993"),
		"max":   num("9223372036854775807"),
		"huge":  num("18446744073709551615"),
		"ratio": num("1.5"),
		"e":     num("1.5e3"),
	}}
	raw, err := in.JSON()
	if err != nil {
		t.Fatalf("Input.JSON() error = %v", err)
	}
	for _, literal := range []string{`"id":9007199254740993`, `"max":9223372036854775807`, `"huge":18446744073709551615`,
		`"ratio":1.5`, `"e":1.5e3`} {
		if !strings.Contains(string(raw), literal) {
			t.Errorf("Input.JSON() = %s, want it to carry %s", raw, literal)
		}
	}
	// A literal that is not a JSON number is an error; it is never written out.
	if _, err := (&Input{Params: map[string]any{"bad": num("1e")}}).JSON(); err == nil {
		t.Error("Input.JSON() accepted the malformed number 1e")
	}
}

func TestDecodeParamsRejectsUnknownKeysInSlicesOfStructs(t *testing.T) {
	type item struct {
		Name string `json:"name"`
	}
	type cfg struct {
		Items []item `json:"items"`
	}
	err := (&Input{Params: map[string]any{
		"items": []any{map[string]any{"name": "ok"}, map[string]any{"typo": "bad"}},
	}}).DecodeParams(&cfg{})
	if err == nil || !strings.Contains(err.Error(), `unknown field "items[1].typo"`) {
		t.Fatalf("DecodeParams() error = %v, want unknown field items[1].typo", err)
	}

	// Valid slice of structs decodes cleanly.
	var ok cfg
	if err := (&Input{Params: map[string]any{
		"items": []any{map[string]any{"name": "one"}},
	}}).DecodeParams(&ok); err != nil || len(ok.Items) != 1 || ok.Items[0].Name != "one" {
		t.Fatalf("DecodeParams() = %+v, %v", ok, err)
	}
}

// Issue #117: the struct values of a map are checked like every struct.
// encoding/json matches keys case-insensitively there too, so a wrong-case key
// inside a map value must fail loudly, reported with the path of the value.
func TestDecodeParamsRejectsUnknownKeysInMapValues(t *testing.T) {
	type inner struct {
		MaxTaints int `json:"maxTaints"`
	}
	type cfg struct {
		Groups map[string]inner            `json:"groups"`
		Per    map[string][]inner          `json:"per"`
		Nodes  map[string]*inner           `json:"nodes"`
		Trees  map[string]map[string]inner `json:"trees"`
	}
	cases := []struct {
		name    string
		params  map[string]any
		wantErr string
	}{
		{
			"wrong-case key in a struct value",
			map[string]any{"groups": map[string]any{"a": map[string]any{"maxtaints": float64(5)}}},
			`unknown field "groups[a].maxtaints"`,
		},
		{
			"slice of structs in a map",
			map[string]any{"per": map[string]any{"w1": []any{map[string]any{"maxtaints": float64(1)}}}},
			`unknown field "per[w1][0].maxtaints"`,
		},
		{
			"pointer to a struct in a map",
			map[string]any{"nodes": map[string]any{"w1": map[string]any{"maxtaints": float64(1)}}},
			`unknown field "nodes[w1].maxtaints"`,
		},
		{
			"map nested in a map",
			map[string]any{"trees": map[string]any{"row": map[string]any{"a": map[string]any{"maxtaints": float64(1)}}}},
			`unknown field "trees[row][a].maxtaints"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := (&Input{Params: tc.params}).DecodeParams(&cfg{})
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("DecodeParams() error = %v, want it to mention %q", err, tc.wantErr)
			}
		})
	}

	// Arbitrary keys are accepted, and a map whose element type is a scalar or
	// an interface is not opened: only the struct values inside are checked.
	var ok cfg
	err := (&Input{Params: map[string]any{
		"groups": map[string]any{"anything": map[string]any{"maxTaints": float64(1)}},
		"per":    map[string]any{"w1": []any{map[string]any{"maxTaints": float64(4)}}},
		"nodes":  map[string]any{"w1": map[string]any{"maxTaints": float64(3)}},
		"trees":  map[string]any{"row": map[string]any{"other": map[string]any{"maxTaints": float64(2)}}},
	}}).DecodeParams(&ok)
	if err != nil || ok.Groups["anything"].MaxTaints != 1 || ok.Per["w1"][0].MaxTaints != 4 ||
		ok.Nodes["w1"] == nil || ok.Nodes["w1"].MaxTaints != 3 || ok.Trees["row"]["other"].MaxTaints != 2 {
		t.Errorf("DecodeParams() = %+v, %v", ok, err)
	}

	type scalars struct {
		Labels map[string]string  `json:"labels"`
		Counts map[string]int     `json:"counts"`
		Ratios map[string]float64 `json:"ratios"`
		Flags  map[string]bool    `json:"flags"`
		Any    map[string]any     `json:"any"`
	}
	got := scalars{}
	err = (&Input{Params: map[string]any{
		"labels": map[string]any{"anything": "ok"},
		"counts": map[string]any{"anything": float64(1)},
		"ratios": map[string]any{"anything": num("1.5")},
		"flags":  map[string]any{"anything": true},
		"any":    map[string]any{"arbitrary": map[string]any{"nested": "data"}},
	}}).DecodeParams(&got)
	if err != nil || got.Labels["anything"] != "ok" || got.Counts["anything"] != 1 ||
		got.Ratios["anything"] != 1.5 || !got.Flags["anything"] || got.Any["arbitrary"] == nil {
		t.Errorf("DecodeParams() = %+v, %v", got, err)
	}

	// A JSON null value is not opened, whatever the element type.
	var nulls cfg
	if err := (&Input{Params: map[string]any{
		"groups": nil,
		"nodes":  map[string]any{"w1": nil},
	}}).DecodeParams(&nulls); err != nil || nulls.Nodes["w1"] != nil {
		t.Errorf("DecodeParams() = %+v, %v; want null values accepted untouched", nulls, err)
	}
}
