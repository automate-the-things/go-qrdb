// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package transport

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// printVerbs is every fmt verb the redaction must cover, with each flag, a
// width and a precision (#1809).
var printVerbs = func() []string {
	verbs := []string{"v", "s", "q", "x", "X", "d", "c", "U", "b", "o", "e", "g", "t"}
	out := []string{"%+v", "%#v"}
	for _, v := range verbs {
		out = append(out, "%"+v)
		for _, flag := range []string{"+", "-", "#", "0", " "} {
			out = append(out, "%"+flag+v)
		}
		out = append(out, "%12"+v, "%.3"+v, "%-20.5"+v)
	}
	return out
}()

// leakForms returns the forms of canary that must never appear in output.
func leakForms(canary []byte) []string {
	dec := make([]string, len(canary))
	for i, b := range canary {
		dec[i] = fmt.Sprint(b)
	}
	return []string{
		string(canary),
		hex.EncodeToString(canary),
		strings.ToUpper(hex.EncodeToString(canary)),
		strings.Join(dec, " "),
		base64.StdEncoding.EncodeToString(canary),
	}
}

func assertRedacted(t *testing.T, label, out string, canary []byte) {
	t.Helper()
	if !strings.Contains(out, secretRedacted) {
		t.Errorf("%s: output %q lacks the marker %q", label, out, secretRedacted)
	}
	for _, leak := range leakForms(canary) {
		if strings.Contains(out, leak) {
			t.Errorf("%s: output %q holds the PIN form %q", label, out, leak)
		}
	}
}

func TestSecret_PrintsRedacted(t *testing.T) {
	canary := []byte("Canary-PIN-7319")
	wiped := Secret(append([]byte(nil), canary...))
	wiped.Wipe()
	cases := map[string]Secret{
		"live":  Secret(append([]byte(nil), canary...)),
		"empty": Secret{},
		"nil":   nil,
		"wiped": wiped,
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			if got := s.String(); got != secretRedacted {
				t.Errorf("String() = %q, want %q", got, secretRedacted)
			}
			if got := s.GoString(); got != secretRedacted {
				t.Errorf("GoString() = %q, want %q", got, secretRedacted)
			}
			assertRedacted(t, "Sprint", fmt.Sprint(s), canary)
			assertRedacted(t, "Sprintln", fmt.Sprintln(s), canary)
			for _, verb := range printVerbs {
				out := fmt.Sprintf(verb, s)
				if out != secretRedacted {
					t.Errorf("Sprintf(%q) = %q, want exactly %q", verb, out, secretRedacted)
				}
				assertRedacted(t, "pointer "+verb, fmt.Sprintf(verb, &s), canary)
			}
			req := BarrierGenerateRecoveryKeysRequest{Threshold: 2, SOPin: s}
			for _, verb := range []string{"%v", "%+v", "%#v"} {
				assertRedacted(t, "struct "+verb, fmt.Sprintf(verb, req), canary)
				assertRedacted(t, "struct pointer "+verb, fmt.Sprintf(verb, &req), canary)
			}
		})
	}
}

func TestSecret_PrintRedactionKeepsJSON(t *testing.T) {
	req := BarrierGenerateRecoveryKeysRequest{Threshold: 2, SOPin: Secret("Canary-PIN-7319")}
	data, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if want := `{"threshold":2,"so_pin":"Canary-PIN-7319"}`; string(data) != want {
		t.Fatalf("json.Marshal = %s, want %s", data, want)
	}
}
