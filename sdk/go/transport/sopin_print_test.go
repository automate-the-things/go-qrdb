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
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// TestSecret_PrintsRedacted: a Secret, alone or inside a request, prints only
// the redaction marker under every fmt verb, never the PIN's text, hex or
// decimal bytes, and never its length; its JSON wire form is unchanged.
func TestSecret_PrintsRedacted(t *testing.T) {
	const soPIN, userPIN = "482913", "735064"
	verbs := []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%c", "%U", "%10.3s", "%-8x", "% x", "%#x"}

	// leaks lists every form of pin that must never appear in printed output.
	leaks := func(pin string) []string {
		dec := make([]string, len(pin))
		uni := make([]string, len(pin))
		for i := 0; i < len(pin); i++ {
			dec[i] = strconv.Itoa(int(pin[i]))
			uni[i] = fmt.Sprintf("U+%04X", pin[i])
		}
		h := hex.EncodeToString([]byte(pin))
		return []string{pin, h, strings.ToUpper(h), strings.Join(dec, " "), strings.Join(uni, " ")}
	}
	forbidden := append(leaks(soPIN), leaks(userPIN)...)

	check := func(t *testing.T, what, out string) {
		t.Helper()
		if !strings.Contains(out, secretRedacted) {
			t.Fatalf("%s = %q, want the marker %q", what, out, secretRedacted)
		}
		for _, leak := range forbidden {
			if strings.Contains(out, leak) {
				t.Fatalf("%s = %q, leaks %q", what, out, leak)
			}
		}
	}
	checkAllVerbs := func(t *testing.T, name string, v any) {
		t.Helper()
		for _, verb := range verbs {
			check(t, name+" "+verb, fmt.Sprintf(verb, v))
		}
		check(t, name+" Sprint", fmt.Sprint(v))
		check(t, name+" Sprintln", fmt.Sprintln(v))
	}

	pin := Secret(soPIN)
	empty := Secret{}
	var nilSecret Secret
	for _, tc := range []struct {
		name string
		s    Secret
	}{{"non-empty", pin}, {"empty", empty}, {"nil", nilSecret}} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.s
			checkAllVerbs(t, "value", s)
			checkAllVerbs(t, "pointer", &s)
			// Length is not disclosed: every Secret prints exactly the marker.
			for _, verb := range verbs {
				if got := fmt.Sprintf(verb, s); got != secretRedacted {
					t.Fatalf("Sprintf(%s) = %q, want exactly %q", verb, got, secretRedacted)
				}
			}
			if s.String() != secretRedacted || s.GoString() != secretRedacted {
				t.Fatalf("String/GoString = %q/%q", s.String(), s.GoString())
			}
		})
	}

	t.Run("request", func(t *testing.T) {
		req := CeremonyInitializeRequest{
			SOPin:      Secret(soPIN),
			UserPin:    Secret(userPIN),
			Threshold:  1,
			SOUsername: "so",
		}
		checkAllVerbs(t, "value", req)
		checkAllVerbs(t, "pointer", &req)

		// The wire form is unchanged: JSON still carries both PINs.
		body, err := json.Marshal(req)
		if err != nil {
			t.Fatalf("json.Marshal: %v", err)
		}
		for _, want := range []string{`"so_pin":"` + soPIN + `"`, `"user_pin":"` + userPIN + `"`} {
			if !strings.Contains(string(body), want) {
				t.Fatalf("json = %s, want %s", body, want)
			}
		}
		var back CeremonyInitializeRequest
		if err := json.Unmarshal(body, &back); err != nil {
			t.Fatalf("json.Unmarshal: %v", err)
		}
		if string(back.SOPin) != soPIN || string(back.UserPin) != userPIN {
			t.Fatal("the PINs did not round-trip through JSON")
		}
	})
}
