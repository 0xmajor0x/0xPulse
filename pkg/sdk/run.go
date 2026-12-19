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
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"
)

// Flags the SDK registers on flag.CommandLine. They exist for local runs and
// ad-hoc debugging; in a Pod the engine supplies everything through NHE_INPUT.
var (
	flagNode       string
	flagParams     string
	flagParamsFile string
	flagKubeconfig string
)

func init() {
	flag.StringVar(&flagNode, "node", "", "Name of the node to check (local runs; overrides NHE_INPUT)")
	flag.StringVar(&flagParams, "params", "", "Plugin params as JSON (local runs)")
	flag.StringVar(&flagParamsFile, "params-file", "", "File with plugin params as JSON (local runs)")
	flag.StringVar(&flagKubeconfig, "kubeconfig", "",
		"Path to a kubeconfig (default: in-cluster config, then ~/.kube/config)")
}

// CheckFunc is the plugin body. It returns the Result to report; a non-nil
// error means the plugin could not finish and the engine records an Error.
type CheckFunc func(ctx context.Context, in *Input) (*Result, error)

// deadlineGrace is how long a check that ignored its context gets to finish
// before Main gives up and reports the deadline as an error.
const deadlineGrace = 5 * time.Second

// Main runs a plugin end to end: parse flags, read the Input, run check and
// print the Result on stdout. It never returns.
//
//	check(ctx, in) returns a Result  -> printed on stdout, exit 0
//	check(ctx, in) returns an error  -> printed on stderr, exit 2
//	no Input could be read          -> message on stderr, exit 2
func Main(check CheckFunc) {
	in, err := ReadInput()
	if err != nil {
		Fatalf("%v", err)
	}
	ctx := context.Background()
	if in.Deadline != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, *in.Deadline)
		defer cancel()
	}

	type outcome struct {
		res *Result
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := check(ctx, in)
		done <- outcome{res: res, err: err}
	}()

	var out outcome
	select {
	case out = <-done:
	case <-ctx.Done():
		// Give a well behaved check a moment to notice the cancelled context.
		select {
		case out = <-done:
		case <-time.After(deadlineGrace):
			out = outcome{err: fmt.Errorf("check did not finish before the deadline: %w", ctx.Err())}
		}
	}
	if out.err != nil {
		Fatalf("check failed: %v", out.err)
	}
	if out.res == nil || !out.res.Status.Valid() {
		Fatalf("check returned an invalid result: %+v", out.res)
	}
	if err := Emit(out.res); err != nil {
		Fatalf("writing result: %v", err)
	}
	os.Exit(0)
}

// Encode returns the Result as the single JSON line the engine expects.
func Encode(res *Result) ([]byte, error) {
	return json.Marshal(res)
}

// Emit writes the Result to w as a single JSON line followed by a newline.
// Plugins should keep stdout for the Result only and log to stderr.
func EmitTo(w io.Writer, res *Result) error {
	line, err := Encode(res)
	if err != nil {
		return err
	}
	_, err = w.Write(append(line, '\n'))
	return err
}

// Emit writes the Result to stdout as a single JSON line.
func Emit(res *Result) error {
	return EmitTo(os.Stdout, res)
}
