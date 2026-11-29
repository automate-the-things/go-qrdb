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

package secure

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"
)

// TestSecret_RedactsInEveryRendering proves no fmt verb, flag or width, no
// slog handler and no text or JSON encoding of a Secret carries its plaintext.
func TestSecret_RedactsInEveryRendering(t *testing.T) {
	const plain = "s3cr3t-PIN-0042"
	sec, err := NewSecret(context.Background(), []byte(plain))
	if err != nil {
		t.Fatalf("NewSecret: %v", err)
	}
	defer sec.Destroy()

	leaks := []string{plain, hex.EncodeToString([]byte(plain)), strings.ToUpper(hex.EncodeToString([]byte(plain)))}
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

	for _, format := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "% x", "%-20s", "%30v", "%#x", "%08d"} {
		t.Run("fmt "+format, func(t *testing.T) {
			check(t, fmt.Sprintf(format, sec))
			check(t, fmt.Sprintf(format, struct{ PIN *Secret }{sec}))
		})
	}
	t.Run("String", func(t *testing.T) { check(t, sec.String()) })
	t.Run("GoString", func(t *testing.T) { check(t, sec.GoString()) })
	t.Run("nil receiver", func(t *testing.T) {
		var nilSec *Secret
		check(t, fmt.Sprintf("%v", nilSec))
		check(t, nilSec.String())
	})
	t.Run("slog", func(t *testing.T) {
		for name, mk := range map[string]func(*bytes.Buffer) slog.Handler{
			"text": func(b *bytes.Buffer) slog.Handler { return slog.NewTextHandler(b, nil) },
			"json": func(b *bytes.Buffer) slog.Handler { return slog.NewJSONHandler(b, nil) },
		} {
			var buf bytes.Buffer
			slog.New(mk(&buf)).Info("msg", "pin", sec)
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
	t.Run("json", func(t *testing.T) {
		b, err := json.Marshal(struct{ PIN *Secret }{sec})
		if err != nil {
			t.Fatal(err)
		}
		check(t, string(b))
		if want := `{"PIN":"[REDACTED]"}`; string(b) != want {
			t.Fatalf("json = %s, want %s", b, want)
		}
	})
	t.Run("plaintext intact", func(t *testing.T) {
		if err := sec.WithBytes(context.Background(), func(b []byte) error {
			if string(b) != plain {
				t.Fatalf("plaintext changed: %q", b)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	})
}
