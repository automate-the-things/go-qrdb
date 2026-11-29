// Copyright (c) 2026 Jeremy Hahn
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
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// TestSecret_RedactsOutsideTheWire proves no fmt verb, flag or width, no slog
// handler and no text encoding of a Secret carries its bytes, while the JSON
// encoding stays the PIN's wire form.
func TestSecret_RedactsOutsideTheWire(t *testing.T) {
	const plain = "s3cr3t-PIN-0042"
	sec := Secret(plain)

	leaks := []string{
		plain,
		hex.EncodeToString([]byte(plain)),
		strings.ToUpper(hex.EncodeToString([]byte(plain))),
		fmt.Sprint([]byte(plain)), // %d of a []byte: "[115 51 ...]"
		"115 51 99",               // the leading decimal bytes
	}
	check := func(t *testing.T, got string) {
		t.Helper()
		if !strings.Contains(got, redacted) {
			t.Fatalf("rendering %q does not contain %q", got, redacted)
		}
		for _, l := range leaks {
			if strings.Contains(got, l) {
				t.Fatalf("rendering %q leaks the secret", got)
			}
		}
	}

	type request struct {
		Name  string
		SOPin Secret
	}
	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "% x", "%-20s", "%30v", "%#x", "%08d", "%c", "%U"} {
		t.Run("fmt "+format, func(t *testing.T) {
			check(t, fmt.Sprintf(format, sec))
			check(t, fmt.Sprintf(format, &sec))
			check(t, fmt.Sprintf(format, request{Name: "n", SOPin: sec}))
			check(t, fmt.Sprintf(format, &request{Name: "n", SOPin: sec}))
		})
	}
	t.Run("String", func(t *testing.T) { check(t, sec.String()) })
	t.Run("GoString", func(t *testing.T) { check(t, sec.GoString()) })
	t.Run("error wrap", func(t *testing.T) {
		check(t, fmt.Errorf("bad pin %v: %w", sec, errors.New("x")).Error())
	})
	t.Run("slog", func(t *testing.T) {
		for name, mk := range map[string]func(*bytes.Buffer) slog.Handler{
			"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
			"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
		} {
			var buf bytes.Buffer
			slog.New(mk(&buf)).Info("msg", "pin", sec, slog.Any("any", sec))
			t.Run(name, func(t *testing.T) { check(t, buf.String()) })
		}
	})
	t.Run("MarshalText", func(t *testing.T) {
		b, err := sec.MarshalText()
		if err != nil {
			t.Fatal(err)
		}
		check(t, string(b))
	})
	t.Run("json is the wire form", func(t *testing.T) {
		b, err := json.Marshal(request{SOPin: sec})
		if err != nil {
			t.Fatal(err)
		}
		if want := `{"Name":"","SOPin":"` + plain + `"}`; string(b) != want {
			t.Fatalf("json = %s, want %s", b, want)
		}
		var back request
		if err := json.Unmarshal(b, &back); err != nil {
			t.Fatal(err)
		}
		if string(back.SOPin) != plain {
			t.Fatalf("round trip = %q, want %q", back.SOPin, plain)
		}
	})
	t.Run("bytes intact", func(t *testing.T) {
		if string(sec) != plain {
			t.Fatalf("bytes changed: %q", []byte(sec))
		}
	})
}
