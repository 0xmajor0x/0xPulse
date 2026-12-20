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
	"flag"
	"fmt"
	"io"
	"os"
	"reflect"
	"strings"
	"time"
)

const maxParamsFileSize = 4 << 20

// APIVersion is the version of the plugin contract carried by every Input.
const APIVersion = "nodehealth.io/v1alpha1"

// Environment variables the engine sets for every plugin Pod.
const (
	// EnvInput holds the JSON encoded Input.
	EnvInput = "NHE_INPUT"
	// EnvNode is the name of the node under test.
	EnvNode = "NHE_NODE"
	// EnvRun is the name of the CheckRun that triggered the execution.
	EnvRun = "NHE_RUN"
	// EnvTest is the name of the NodeTest that triggered the execution.
	EnvTest = "NHE_TEST"
	// EnvPlugin is the name of the Plugin being executed.
	EnvPlugin = "NHE_PLUGIN"
	// EnvTrigger is the CheckRun trigger: Schedule, Trigger or Manual.
	EnvTrigger = "NHE_TRIGGER"
)

// Trigger tells how a CheckRun was created.
type Trigger string

// List of CheckRun triggers.
const (
	// TriggerSchedule marks runs created by the cron schedule.
	TriggerSchedule Trigger = "Schedule"
	// TriggerByEvent marks runs created by the nodehealth.io/trigger annotation.
	TriggerByEvent Trigger = "Trigger"
	// TriggerManual marks runs created by hand.
	TriggerManual Trigger = "Manual"
)

// Status is the verdict reported by a plugin.
type Status string

// List of plugin verdicts.
const (
	// Pass means the check found nothing wrong.
	Pass Status = "Pass"
	// Fail means the check found a problem.
	Fail Status = "Fail"
)

// Valid reports whether s is a verdict the engine accepts.
func (s Status) Valid() bool {
	return s == Pass || s == Fail
}

// Result is what a plugin prints on stdout.
type Result struct {
	// Status is the verdict; it is mandatory.
	Status Status `json:"status"`
	// Summary is a one line human readable explanation. The engine keeps at
	// most 512 bytes of it.
	Summary string `json:"summary,omitempty"`
	// Metrics are numeric values that NodeTest expectations can compare and
	// that the engine exports to Prometheus.
	Metrics map[string]float64 `json:"metrics,omitempty"`
	// Details are per finding records, e.g. one entry per taint. The engine
	// keeps the first 32 and cuts every text field at 256 bytes.
	Details []Detail `json:"details,omitempty"`
}

// Detail is a single finding of a check.
type Detail struct {
	// Name identifies the finding, e.g. a taint key.
	Name string `json:"name"`
	// Value is the observed value of the finding.
	Value string `json:"value,omitempty"`
	// Severity is info, warning or error; empty means info.
	Severity string `json:"severity,omitempty"`
	// Message is an optional explanation of the finding.
	Message string `json:"message,omitempty"`
}

// Passf builds a passing Result with a formatted summary.
func Passf(format string, args ...any) *Result {
	return &Result{Status: Pass, Summary: fmt.Sprintf(format, args...)}
}

// Failf builds a failing Result with a formatted summary.
func Failf(format string, args ...any) *Result {
	return &Result{Status: Fail, Summary: fmt.Sprintf(format, args...)}
}

// WithMetrics returns r with the given metrics attached.
func (r *Result) WithMetrics(metrics map[string]float64) *Result {
	r.Metrics = metrics
	return r
}

// WithDetails returns r with the given details attached.
func (r *Result) WithDetails(details []Detail) *Result {
	r.Details = details
	return r
}

// Run identifies the CheckRun the plugin is executed for.
type Run struct {
	Name      string  `json:"name"`
	Namespace string  `json:"namespace"`
	UID       string  `json:"uid,omitempty"`
	Test      string  `json:"test"`
	Plugin    string  `json:"plugin"`
	Trigger   Trigger `json:"trigger,omitempty"`
}

// Input is everything the engine passes to a plugin.
type Input struct {
	// APIVersion is the contract version, see the APIVersion constant.
	APIVersion string `json:"apiVersion"`
	// Run identifies the CheckRun.
	Run Run `json:"run"`
	// Node is the name of the node under test.
	Node string `json:"node"`
	// Deadline is when the engine kills the Pod; nil for local runs.
	Deadline *time.Time `json:"deadline,omitempty"`
	// Params are the NodeTest params, decoded as a generic JSON object. A
	// number is a json.Number that keeps the digits it was written with;
	// DecodeParams hands it to the fields of a struct.
	Params map[string]any `json:"params,omitempty"`
}

// DecodeParams decodes the NodeTest params into out, which must be a pointer.
// Missing params leave out untouched, so initialize it with defaults first.
//
// Keys are matched exactly: an unknown key, in any nested object, is an
// error. encoding/json alone is not enough for that, because it accepts
// case-insensitive matches and thus turns "maxtaints" into "maxTaints".
//
// Numbers are exact: an integer goes into an int, int64 or uint64 field with
// the digits it was written with, a fraction into a float64 field, and a value
// that does not fit the field is an error, never a rounded one.
func (in *Input) DecodeParams(out any) error {
	if len(in.Params) == 0 {
		return nil
	}
	raw, err := json.Marshal(in.Params)
	if err != nil {
		return fmt.Errorf("encoding params: %w", err)
	}
	var keys map[string]json.RawMessage
	if err := json.Unmarshal(raw, &keys); err != nil {
		return fmt.Errorf("decoding params: params must be a JSON object: %w", err)
	}
	target := reflect.TypeOf(out)
	if target == nil || target.Kind() != reflect.Pointer || target.Elem().Kind() != reflect.Struct {
		return fmt.Errorf("decoding params: out must be a pointer to a struct, got %T", out)
	}
	if keys != nil {
		if err := checkKeys(keys, fieldSet(target.Elem()), ""); err != nil {
			return fmt.Errorf("decoding params: %w", err)
		}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("decoding params: %w", err)
	}
	return nil
}

// fieldSet returns the JSON keys a struct type accepts and the type behind
// each key. Fields of embedded structs are promoted like encoding/json does.
func fieldSet(t reflect.Type) map[string]reflect.Type {
	fields := map[string]reflect.Type{}
	for field := range t.Fields() {
		name, _, _ := strings.Cut(field.Tag.Get("json"), ",")
		if name == "-" {
			continue
		}
		if field.Anonymous && name == "" {
			inner := field.Type
			if inner.Kind() == reflect.Pointer {
				inner = inner.Elem()
			}
			if inner.Kind() == reflect.Struct {
				for key, keyType := range fieldSet(inner) {
					if _, taken := fields[key]; !taken {
						fields[key] = keyType
					}
				}
				continue
			}
		}
		if field.PkgPath != "" {
			// Unexported fields are ignored by encoding/json.
			continue
		}
		if name == "" {
			name = field.Name
		}
		if _, taken := fields[name]; !taken {
			fields[name] = field.Type
		}
	}
	return fields
}

// checkKeys reports the first key of a JSON object that the struct fields do
// not declare, recursing into nested structs, slices/arrays of structs and
// the struct values of maps.
func checkKeys(object map[string]json.RawMessage, fields map[string]reflect.Type, prefix string) error {
	for key, value := range object {
		keyType, known := fields[key]
		if !known {
			return fmt.Errorf("unknown field %q", prefix+key)
		}
		if err := checkValue(value, keyType, prefix+key); err != nil {
			return err
		}
	}
	return nil
}

// checkValue walks one JSON value against the type it is decoded into and
// reports the first unknown key it meets, wherever structs can hide: in a
// nested object, in a slice or an array, and in the values of a map. The keys
// of a map are data and are never checked; a JSON value that does not have the
// shape of its type (null included) is left to the decoding below.
func checkValue(raw json.RawMessage, targetType reflect.Type, path string) error {
	for targetType.Kind() == reflect.Pointer {
		targetType = targetType.Elem()
	}
	trimmed := strings.TrimSpace(string(raw))
	switch targetType.Kind() {
	case reflect.Struct:
		if !strings.HasPrefix(trimmed, "{") {
			return nil
		}
		var nested map[string]json.RawMessage
		if err := json.Unmarshal(raw, &nested); err != nil {
			return fmt.Errorf("field %q: %w", path, err)
		}
		if err := checkKeys(nested, fieldSet(targetType), path+"."); err != nil {
			return err
		}
	case reflect.Slice, reflect.Array:
		if !strings.HasPrefix(trimmed, "[") {
			return nil
		}
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return fmt.Errorf("field %q: %w", path, err)
		}
		elemType := targetType.Elem()
		for i, item := range items {
			if err := checkValue(item, elemType, fmt.Sprintf("%s[%d]", path, i)); err != nil {
				return err
			}
		}
	case reflect.Map:
		if !strings.HasPrefix(trimmed, "{") {
			return nil
		}
		elemType := targetType.Elem()
		for elemType.Kind() == reflect.Pointer {
			elemType = elemType.Elem()
		}
		switch elemType.Kind() {
		case reflect.Struct, reflect.Slice, reflect.Array, reflect.Map:
		default:
			// A scalar or an interface element carries no keys to check.
			return nil
		}
		var nested map[string]json.RawMessage
		if err := json.Unmarshal(raw, &nested); err != nil {
			return fmt.Errorf("field %q: %w", path, err)
		}
		for key, value := range nested {
			if err := checkValue(value, targetType.Elem(), path+"["+key+"]"); err != nil {
				return err
			}
		}
	}
	return nil
}

// JSON returns the Input encoded as it travels in NHE_INPUT.
func (in *Input) JSON() ([]byte, error) {
	return json.Marshal(in)
}

// decodeJSON decodes raw into v, a pointer, with every number kept as it is
// written, a json.Number: json.Unmarshal would make a float64 of it and lose
// an integer above 2^53. json.Unmarshal still validates the input first, into
// a throwaway of the same type, because a json.Decoder on its own accepts what
// must stay an error: anything but whitespace after the value, and a number
// outside the range of a float64.
func decodeJSON(raw []byte, v any) error {
	probe := reflect.New(reflect.TypeOf(v).Elem()).Interface()
	if err := json.Unmarshal(raw, probe); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	return dec.Decode(v)
}

// ReadInput returns the Input the plugin must work on. It parses the
// command line flags unless that already happened, then reads the Input from
// the NHE_INPUT environment variable. The --node and --params (or
// --params-file) flags override it, which is how plugins are run by hand.
// A number in params keeps the digits it was written with, see Input.Params.
func ReadInput() (*Input, error) {
	if !flag.Parsed() {
		flag.Parse()
	}
	in := &Input{}
	if raw := os.Getenv(EnvInput); raw != "" {
		if err := decodeJSON([]byte(raw), in); err != nil {
			return nil, fmt.Errorf("parsing %s: %w", EnvInput, err)
		}
	}
	if flagNode != "" {
		in.Node = flagNode
	}
	if flagParamsFile != "" {
		f, err := os.Open(flagParamsFile)
		if err != nil {
			return nil, fmt.Errorf("reading --params-file: %w", err)
		}
		raw, readErr := io.ReadAll(io.LimitReader(f, maxParamsFileSize+1))
		_ = f.Close()
		if readErr != nil {
			return nil, fmt.Errorf("reading --params-file: %w", readErr)
		}
		if len(raw) > maxParamsFileSize {
			return nil, fmt.Errorf("reading --params-file: exceeds %d bytes", maxParamsFileSize)
		}
		flagParams = string(raw)
	}
	if flagParams != "" {
		in.Params = nil
		if err := decodeJSON([]byte(flagParams), &in.Params); err != nil {
			return nil, fmt.Errorf("parsing --params: %w", err)
		}
	}
	if in.Node == "" {
		return nil, fmt.Errorf("no input: %s is not set, pass --node (and optionally --params) for a local run", EnvInput)
	}
	if in.APIVersion == "" {
		in.APIVersion = APIVersion
	}
	if in.APIVersion != APIVersion {
		// An input the plugin was not written for must fail loudly, not be
		// read with the wrong assumptions.
		return nil, fmt.Errorf("unsupported apiVersion %q, want %q", in.APIVersion, APIVersion)
	}
	return in, nil
}
