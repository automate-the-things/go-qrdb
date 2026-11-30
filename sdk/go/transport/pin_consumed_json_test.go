package transport

import (
	"encoding/base64"
	"errors"
	"testing"
)

// TestRefuseConsumedPINsJSON pins the JSON-body guard: an encoded request
// object whose so_pin/user_pin (plain or _b64) is all zero bytes is refused
// with *ConsumedPINError naming the field; a live PIN, a missing PIN, a
// non-object body and an undecodable body are not refused.
func TestRefuseConsumedPINsJSON(t *testing.T) {
	zeroB64 := base64.StdEncoding.EncodeToString(make([]byte, 6))
	liveB64 := base64.StdEncoding.EncodeToString([]byte("123456"))
	cases := []struct {
		name      string
		body      string
		wantField string
	}{
		{"so_pin plain", `{"so_pin":"\u0000\u0000\u0000\u0000\u0000\u0000"}`, "SO PIN"},
		{"user_pin plain", `{"user_pin":"\u0000\u0000\u0000\u0000"}`, "user PIN"},
		{"so_pin_b64", `{"so_pin_b64":"` + zeroB64 + `"}`, "SO PIN"},
		{"user_pin_b64", `{"user_pin_b64":"` + zeroB64 + `"}`, "user PIN"},
		{"live so_pin", `{"so_pin":"123456"}`, ""},
		{"live so_pin_b64", `{"so_pin_b64":"` + liveB64 + `"}`, ""},
		{"empty so_pin", `{"so_pin":""}`, ""},
		{"no pin", `{"key":"a"}`, ""},
		{"array body", `["\u0000\u0000"]`, ""},
		{"string body", `"\u0000\u0000"`, ""},
		{"null body", `null`, ""},
		{"undecodable", `{"so_pin":`, ""},
		{"empty", ``, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := RefuseConsumedPINsJSON("M", []byte(tc.body))
			if tc.wantField == "" {
				if err != nil {
					t.Fatalf("RefuseConsumedPINsJSON = %v, want nil", err)
				}
				return
			}
			var cErr *ConsumedPINError
			if !errors.As(err, &cErr) || cErr.Method != "M" || cErr.Field != tc.wantField {
				t.Fatalf("RefuseConsumedPINsJSON = %v, want *ConsumedPINError{M, %s}", err, tc.wantField)
			}
		})
	}
}
