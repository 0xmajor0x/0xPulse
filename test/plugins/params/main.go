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

// Command params is a plugin for tests, not for users: it reports the numbers
// it received in its params, each with the Go type it was read as, and decides
// nothing. The integration suite reads the report back from the CheckRun and
// so sees whether an integer reaches a plugin Pod with every digit.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/nodehealth-io/node-health-engine/pkg/sdk"
)

// params are the NodeTest params of the plugin: integers a float64 does not
// hold exactly, a fraction, and both again in a nested object.
type params struct {
	ID     int64   `json:"id"`
	Max    int64   `json:"max"`
	Huge   uint64  `json:"huge"`
	Ratio  float64 `json:"ratio"`
	Nested struct {
		ID    int64   `json:"id"`
		Ratio float64 `json:"ratio"`
	} `json:"nested"`
}

// value is one number the plugin received.
type value struct {
	// Name is the param; "nested.id" for one inside the nested object.
	Name string
	// Type is the Go type the number was read as.
	Type string
	// Text is the number as that type prints it.
	Text string
}

// The Go types the plugin reports a number as.
const (
	typeLiteral = "json.Number"
	typeInt64   = "int64"
	typeUint64  = "uint64"
	typeFloat64 = "float64"
)

// decode reads the params of in the two ways a plugin can: id straight from
// Input.Params, where a number is a json.Number with the digits as they
// arrived, and every field through DecodeParams.
func decode(in *sdk.Input) ([]value, error) {
	literal, ok := in.Params["id"].(json.Number)
	if !ok {
		return nil, fmt.Errorf("params.id: want a number, got %v", in.Params["id"])
	}
	var p params
	if err := in.DecodeParams(&p); err != nil {
		return nil, err
	}
	return []value{
		{Name: "id", Type: typeLiteral, Text: string(literal)},
		{Name: "id", Type: typeInt64, Text: strconv.FormatInt(p.ID, 10)},
		{Name: "max", Type: typeInt64, Text: strconv.FormatInt(p.Max, 10)},
		{Name: "huge", Type: typeUint64, Text: strconv.FormatUint(p.Huge, 10)},
		{Name: "ratio", Type: typeFloat64, Text: strconv.FormatFloat(p.Ratio, 'g', -1, 64)},
		{Name: "nested.id", Type: typeInt64, Text: strconv.FormatInt(p.Nested.ID, 10)},
		{Name: "nested.ratio", Type: typeFloat64, Text: strconv.FormatFloat(p.Nested.Ratio, 'g', -1, 64)},
	}, nil
}

func main() {
	sdk.Main(check)
}

// check reports every value and nothing else. A value that does not fit its
// field is an error, as in any plugin.
func check(ctx context.Context, in *sdk.Input) (*sdk.Result, error) {
	values, err := decode(in)
	if err != nil {
		// A failed run keeps the end of its log: say what came in, so that a
		// rounded number can be told from a missing one.
		sdk.Logf("Params as received: %v", in.Params)
		return nil, err
	}
	parts := make([]string, 0, len(values))
	details := make([]sdk.Detail, 0, len(values))
	for _, v := range values {
		parts = append(parts, v.Name+"="+v.Type+":"+v.Text)
		details = append(details, sdk.Detail{Name: v.Name, Value: v.Text, Message: v.Type})
	}
	return sdk.Passf("%s", strings.Join(parts, " ")).WithDetails(details), nil
}
