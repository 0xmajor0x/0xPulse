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
	"strings"
	"testing"
)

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
