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
	"bytes"
	"encoding/json"
	"testing"
)

// TestSecret_JSONMatchesTheStringForm: a Secret field encodes exactly as the
// string field it replaced, so the wire format is unchanged.
func TestSecret_JSONMatchesTheStringForm(t *testing.T) {
	type stringForm struct {
		SOPin   string `json:"so_pin,omitempty"`
		UserPin string `json:"user_pin"`
	}
	type secretForm struct {
		SOPin   Secret `json:"so_pin,omitempty"`
		UserPin Secret `json:"user_pin"`
	}
	for _, pin := range []string{"", "1234", "p\"in\\<&>é\n", "\xff"} {
		want, err := json.Marshal(stringForm{SOPin: pin, UserPin: pin})
		if err != nil {
			t.Fatalf("marshal string form: %v", err)
		}
		got, err := json.Marshal(secretForm{SOPin: Secret(pin), UserPin: Secret(pin)})
		if err != nil {
			t.Fatalf("marshal secret form: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("pin %q: secret form %s, string form %s", pin, got, want)
		}

		var back secretForm
		if err := json.Unmarshal(want, &back); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		var backString stringForm
		if err := json.Unmarshal(want, &backString); err != nil {
			t.Fatalf("unmarshal string form: %v", err)
		}
		if string(back.SOPin) != backString.SOPin || string(back.UserPin) != backString.UserPin {
			t.Fatalf("pin %q: decoded %q/%q, string form %q/%q", pin, back.SOPin, back.UserPin, backString.SOPin, backString.UserPin)
		}
	}
}

// TestSecret_NilEncodesAsEmptyString: a nil Secret on a field without
// omitempty encodes as "", as the empty string did.
func TestSecret_NilEncodesAsEmptyString(t *testing.T) {
	got, err := json.Marshal(struct {
		Pin Secret `json:"so_pin"`
	}{})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if string(got) != `{"so_pin":""}` {
		t.Fatalf("nil secret = %s", got)
	}
}

func TestSecret_UnmarshalNullAndNonString(t *testing.T) {
	var s Secret
	if err := json.Unmarshal([]byte(`null`), &s); err != nil || s != nil {
		t.Fatalf("null: %q, %v", s, err)
	}
	if err := json.Unmarshal([]byte(`1234`), &s); err == nil {
		t.Fatal("a JSON number decoded as a secret")
	}
}

// TestSecret_RepeatedFieldWipesTheReplacedBuffer pins #1809: a JSON object
// that repeats a PIN field decodes the field once per occurrence, and every
// decode but the last replaces a buffer the handler's deferred wipe never
// sees. UnmarshalJSON must zero the buffer it replaces.
func TestSecret_RepeatedFieldWipesTheReplacedBuffer(t *testing.T) {
	type form struct {
		SOPin Secret `json:"so_pin"`
	}
	var f form
	if err := json.Unmarshal([]byte(`{"so_pin":"1111"}`), &f); err != nil {
		t.Fatalf("first decode: %v", err)
	}
	first := f.SOPin
	if string(first) != "1111" {
		t.Fatalf("first decode = %q", first)
	}
	if err := json.Unmarshal([]byte(`{"so_pin":"2222","so_pin":"3333"}`), &f); err != nil {
		t.Fatalf("repeated decode: %v", err)
	}
	if string(f.SOPin) != "3333" {
		t.Fatalf("last occurrence = %q, want 3333", f.SOPin)
	}
	if !bytes.Equal(first, make([]byte, len(first))) {
		t.Fatal("the replaced PIN buffer is not zero")
	}

	var s Secret
	if err := s.UnmarshalJSON([]byte(`"4444"`)); err != nil {
		t.Fatalf("direct decode: %v", err)
	}
	held := s
	if err := s.UnmarshalJSON([]byte(`"5555"`)); err != nil {
		t.Fatalf("direct second decode: %v", err)
	}
	if !bytes.Equal(held, make([]byte, len(held))) || string(s) != "5555" {
		t.Fatalf("direct replace: held %v, now %q", []byte(held), s)
	}
}

// TestSecret_NullWipesTheHeldBuffer: a JSON null after a value clears the
// secret, and the bytes it held are zeroed rather than dropped.
func TestSecret_NullWipesTheHeldBuffer(t *testing.T) {
	type form struct {
		SOPin Secret `json:"so_pin"`
	}
	var f form
	if err := json.Unmarshal([]byte(`{"so_pin":"1111"}`), &f); err != nil {
		t.Fatalf("decode: %v", err)
	}
	held := f.SOPin
	if err := json.Unmarshal([]byte(`{"so_pin":null}`), &f); err != nil {
		t.Fatalf("null decode: %v", err)
	}
	if f.SOPin != nil {
		t.Fatalf("null left %q", f.SOPin)
	}
	if !bytes.Equal(held, make([]byte, len(held))) {
		t.Fatal("null left the held PIN buffer unwiped")
	}
}

// TestSecret_DecodeMatchesEncodingJSON: the byte-level decoder agrees with
// encoding/json's string decoding on every escape form, and refuses what
// encoding/json refuses, without touching the held value.
func TestSecret_DecodeMatchesEncodingJSON(t *testing.T) {
	for _, raw := range []string{
		`""`, `"1234"`, `"\"\\\/"`, `"\b\f\n\r\t"`, `"é€"`,
		`"😀"`, `"\ud83d"`, `"\ud83dx"`, `"\ud83dA"`, `"\ude00"`,
		"\"\xff\"", "\"a\xc3\"", `"é😀"`,
	} {
		var want string
		if err := json.Unmarshal([]byte(raw), &want); err != nil {
			t.Fatalf("%s: encoding/json: %v", raw, err)
		}
		var s Secret
		if err := s.UnmarshalJSON([]byte(raw)); err != nil {
			t.Fatalf("%s: %v", raw, err)
		}
		if string(s) != want {
			t.Fatalf("%s: decoded %q, encoding/json %q", raw, s, want)
		}
	}
	for _, raw := range []string{`"\x"`, `"\u12"`, `"\u12g4"`, `"a`, "\"a\x01\"", `"a"b"`, `"\"`, `1234`, `{}`} {
		s := Secret("keep")
		if err := s.UnmarshalJSON([]byte(raw)); err == nil {
			t.Fatalf("%s: decoded as %q", raw, s)
		}
		if string(s) != "keep" {
			t.Fatalf("%s: a refused decode changed the held value to %q", raw, s)
		}
	}
}

func TestSecret_WipeZeroesInPlace(t *testing.T) {
	s := Secret("1234")
	alias := []byte(s)
	s.Wipe()
	if !bytes.Equal(alias, make([]byte, 4)) {
		t.Fatalf("Wipe left %q", alias)
	}
	Secret(nil).Wipe() // a nil secret wipes without panicking
}
