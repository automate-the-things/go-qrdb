package transport

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// A Secret decodes every JSON string exactly as encoding/json decodes it
// into a string, escapes, surrogates and invalid UTF-8 included.
func TestSecretUnmarshalJSON_MatchesEncodingJSON(t *testing.T) {
	for _, raw := range []string{
		`"plain-pin-1234"`,
		`""`,
		`"q\"b\\s\/n\nt\tr\rb\bf\f"`,
		`"Aé€"`,
		`"😀"`,
		`"\ud83d"`,
		`"\ude00x"`,
		`"\ud83dA"`,
		`"\u0000\u0000"`,
		"\"caf\xc3\xa9\"",
		"\"bad\xffbyte\"",
		"\"cut\xe2\x82\"",
	} {
		var want string
		if err := json.Unmarshal([]byte(raw), &want); err != nil {
			t.Fatalf("case of %d bytes: encoding/json refused it: %v", len(raw), err)
		}
		var got Secret
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatalf("case of %d bytes: %v", len(raw), err)
		}
		if !bytes.Equal(got, []byte(want)) {
			t.Errorf("case of %d bytes decodes differently from encoding/json", len(raw))
		}
	}
}

// null leaves the Secret unchanged, as encoding/json leaves a string.
func TestSecretUnmarshalJSON_NullLeavesTheValue(t *testing.T) {
	var req struct {
		SOPin Secret `json:"so_pin"`
	}
	if err := json.Unmarshal([]byte(`{"so_pin":"first-pin-1234","so_pin":null}`), &req); err != nil {
		t.Fatal(err)
	}
	if string(req.SOPin) != "first-pin-1234" {
		t.Error("a trailing null changed the decoded PIN")
	}
	var empty Secret
	if err := json.Unmarshal([]byte(`null`), &empty); err != nil || empty != nil {
		t.Errorf("null into an empty Secret = %d bytes, %v; want nil, nil", len(empty), err)
	}
}

// A repeated PIN member wipes the value it replaces: the earlier PIN leaves
// no copy behind in the buffer the decoder allocated for it.
func TestSecretUnmarshalJSON_RepeatedMemberWipesThePrevious(t *testing.T) {
	for _, field := range []string{"so_pin", "user_pin"} {
		t.Run(field, func(t *testing.T) {
			var req struct {
				SOPin   Secret `json:"so_pin"`
				UserPin Secret `json:"user_pin"`
			}
			if err := json.Unmarshal([]byte(`{"`+field+`":"first-pin-1234"}`), &req); err != nil {
				t.Fatal(err)
			}
			first := req.SOPin
			if field == "user_pin" {
				first = req.UserPin
			}
			if err := json.Unmarshal([]byte(`{"`+field+`":"second-pin-5678"}`), &req); err != nil {
				t.Fatal(err)
			}
			if !Secret(first).consumed() {
				t.Error("the replaced PIN's buffer still holds its bytes")
			}
			got := req.SOPin
			if field == "user_pin" {
				got = req.UserPin
			}
			if string(got) != "second-pin-5678" {
				t.Error("the repeated member did not win")
			}
		})
	}

	var s Secret
	if err := s.UnmarshalJSON([]byte(`"first-pin-1234"`)); err != nil {
		t.Fatal(err)
	}
	first := s
	if err := s.UnmarshalJSON([]byte(`"second-pin-5678"`)); err != nil {
		t.Fatal(err)
	}
	if !first.consumed() || string(s) != "second-pin-5678" {
		t.Error("a second UnmarshalJSON did not wipe the first value")
	}
}

// A non-string value is a type error that never quotes the value.
func TestSecretUnmarshalJSON_NonStringRefusedWithoutTheValue(t *testing.T) {
	for _, raw := range []string{`123456`, `true`, `{"a":"b"}`, `["123456"]`} {
		var req struct {
			SOPin Secret `json:"so_pin"`
		}
		err := json.Unmarshal([]byte(`{"so_pin":`+raw+`}`), &req)
		var typeErr *json.UnmarshalTypeError
		if err == nil || !errors.As(err, &typeErr) {
			t.Fatalf("non-string so_pin = %v, want *json.UnmarshalTypeError", err)
		}
		if strings.Contains(err.Error(), "123456") {
			t.Error("the type error quotes the refused value")
		}
	}
}
