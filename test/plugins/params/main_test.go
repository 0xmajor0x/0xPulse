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
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// exactInput is an NHE_INPUT whose params carry integers a float64 does not
// hold exactly.
const exactInput = `{"node":"w1","params":{"id":9007199254740993,"max":9223372036854775807,"huge":18446744073709551615,
	"ratio":1.5,"nested":{"id":9007199254740993,"ratio":0.5}}}`

// everyDigit is what the plugin must report for exactInput.
var everyDigit = []value{
	{Name: "id", Type: "json.Number", Text: "9007199254740993"},
	{Name: "id", Type: "int64", Text: "9007199254740993"},
	{Name: "max", Type: "int64", Text: "9223372036854775807"},
	{Name: "huge", Type: "uint64", Text: "18446744073709551615"},
	{Name: "ratio", Type: "float64", Text: "1.5"},
	{Name: "nested.id", Type: "int64", Text: "9007199254740993"},
	{Name: "nested.ratio", Type: "float64", Text: "0.5"},
}

// paramsOf is the params of exactInput as Input.Params carries them, with id
// set to the given literal.
func paramsOf(id string) map[string]any {
	number := func(literal string) any { return json.Number(literal) }
	return map[string]any{
		"id":     number(id),
		"max":    number("9223372036854775807"),
		"huge":   number("18446744073709551615"),
		"ratio":  number("1.5"),
		"nested": map[string]any{"id": number("9007199254740993"), "ratio": number("0.5")},
	}
}

func TestDecode(t *testing.T) {
	roundedID := slices.Clone(everyDigit)
	roundedID[0].Text, roundedID[1].Text = "9007199254740992", "9007199254740992"

	tests := []struct {
		name    string
		params  map[string]any
		want    []value
		wantErr string
	}{
		{
			name:   "every digit",
			params: paramsOf("9007199254740993"),
			want:   everyDigit,
		},
		{
			// The plugin reports what it got; whether the digits are the sent
			// ones is for the caller to see.
			name:   "a rounded literal is reported as it is",
			params: paramsOf("9007199254740992"),
			want:   roundedID,
		},
		{
			name: "a literal that no longer fits its field is an error",
			params: map[string]any{
				"id": json.Number("9007199254740993"), "max": json.Number("9223372036854775807"),
				"huge": json.Number("18446744073709552000"), "ratio": json.Number("1.5"),
				"nested": map[string]any{"id": json.Number("9007199254740993"), "ratio": json.Number("0.5")},
			},
			wantErr: "of type uint64",
		},
		{
			name:    "id is not a number",
			params:  map[string]any{"id": "x"},
			wantErr: "params.id: want a number, got x",
		},
		{
			name:    "no params",
			params:  nil,
			wantErr: "params.id: want a number, got <nil>",
		},
		{
			name:    "an unknown key",
			params:  map[string]any{"id": json.Number("1"), "typo": json.Number("1")},
			wantErr: "unknown field",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := decode(&sdk.Input{Params: tt.params})
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("decode() error = %v, want one that mentions %q", err, tt.wantErr)
				}
				return
			}
			if err != nil || !reflect.DeepEqual(got, tt.want) {
				t.Errorf("decode() = %+v, %v; want %+v", got, err, tt.want)
			}
		})
	}
}

// The whole way of a plugin: NHE_INPUT read by the SDK, then decoded.
func TestCheckReportsEveryValueWithItsType(t *testing.T) {
	t.Setenv(sdk.EnvInput, exactInput)
	in, err := sdk.ReadInput()
	if err != nil {
		t.Fatalf("ReadInput() error = %v", err)
	}

	result, err := check(context.Background(), in)
	if err != nil {
		t.Fatalf("check() error = %v", err)
	}
	wantSummary := "id=json.Number:9007199254740993 id=int64:9007199254740993 max=int64:9223372036854775807 " +
		"huge=uint64:18446744073709551615 ratio=float64:1.5 nested.id=int64:9007199254740993 nested.ratio=float64:0.5"
	if result.Status != sdk.Pass || result.Summary != wantSummary {
		t.Errorf("check() = %s %q, want Pass %q", result.Status, result.Summary, wantSummary)
	}
	wantDetails := make([]sdk.Detail, 0, len(everyDigit))
	for _, v := range everyDigit {
		wantDetails = append(wantDetails, sdk.Detail{Name: v.Name, Value: v.Text, Message: v.Type})
	}
	if !reflect.DeepEqual(result.Details, wantDetails) {
		t.Errorf("Details = %+v, want %+v", result.Details, wantDetails)
	}
}

func TestCheckFailsWhenAValueDoesNotFit(t *testing.T) {
	sdk.SetLogger(&strings.Builder{})
	params := paramsOf("9007199254740993")
	params["huge"] = json.Number("18446744073709552000")

	if _, err := check(context.Background(), &sdk.Input{Params: params}); err == nil ||
		!strings.Contains(err.Error(), "of type uint64") {
		t.Errorf("check() error = %v, want the uint64 that does not fit", err)
	}
}
