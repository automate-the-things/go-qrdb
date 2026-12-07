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

package secure

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"strings"
	"testing"
)

// secretPrintVerbs is every fmt verb the redaction must cover, with each
// flag, a width and a precision (#1809).
func secretPrintVerbs() []string {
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
}

func assertSecretRedacted(t *testing.T, label, out string, canary []byte) {
	t.Helper()
	if !strings.Contains(out, secretRedacted) {
		t.Errorf("%s: output %q lacks the marker %q", label, out, secretRedacted)
	}
	dec := make([]string, len(canary))
	for i, b := range canary {
		dec[i] = fmt.Sprint(b)
	}
	for _, leak := range []string{
		string(canary),
		hex.EncodeToString(canary),
		strings.ToUpper(hex.EncodeToString(canary)),
		strings.Join(dec, " "),
		base64.StdEncoding.EncodeToString(canary),
	} {
		if strings.Contains(out, leak) {
			t.Errorf("%s: output %q holds the secret form %q", label, out, leak)
		}
	}
}

func TestSecret_PrintsRedacted(t *testing.T) {
	canary := []byte("Canary-Secret-4127")
	sealed, err := NewSecret(context.Background(), append([]byte(nil), canary...))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	defer sealed.Destroy()
	destroyed, err := NewSecret(context.Background(), append([]byte(nil), canary...))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	destroyed.Destroy()
	cases := map[string]*Secret{
		"sealed":    sealed,
		"empty":     NewEmptySecret(),
		"destroyed": destroyed,
		"nil":       nil,
	}
	for name, s := range cases {
		t.Run(name, func(t *testing.T) {
			if got := s.String(); got != secretRedacted {
				t.Errorf("String() = %q, want %q", got, secretRedacted)
			}
			if got := s.GoString(); got != secretRedacted {
				t.Errorf("GoString() = %q, want %q", got, secretRedacted)
			}
			assertSecretRedacted(t, "Sprint", fmt.Sprint(s), canary)
			assertSecretRedacted(t, "Sprintln", fmt.Sprintln(s), canary)
			for _, verb := range secretPrintVerbs() {
				if out := fmt.Sprintf(verb, s); out != secretRedacted {
					t.Errorf("Sprintf(%q) = %q, want exactly %q", verb, out, secretRedacted)
				}
			}
			holder := struct{ Key *Secret }{Key: s}
			for _, verb := range []string{"%v", "%+v", "%#v"} {
				assertSecretRedacted(t, "struct "+verb, fmt.Sprintf(verb, holder), canary)
				assertSecretRedacted(t, "struct pointer "+verb, fmt.Sprintf(verb, &holder), canary)
			}
			if name == "sealed" && !s.IsAlive() {
				t.Error("printing destroyed the secret")
			}
		})
	}
}
