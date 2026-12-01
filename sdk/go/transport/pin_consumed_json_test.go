package transport

import (
	"encoding/base64"
	"encoding/json"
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
		{"SO_PIN plain", `{"SO_PIN":"\u0000\u0000\u0000\u0000"}`, "SO PIN"},
		{"So_Pin plain", `{"So_Pin":"\u0000\u0000\u0000\u0000"}`, "SO PIN"},
		{"USER_PIN plain", `{"USER_PIN":"\u0000\u0000\u0000\u0000"}`, "user PIN"},
		{"SO_PIN_B64", `{"SO_PIN_B64":"` + zeroB64 + `"}`, "SO PIN"},
		{"User_Pin_B64", `{"User_Pin_B64":"` + zeroB64 + `"}`, "user PIN"},
		{"long-s so_pin plain", `{"ſo_pin":"\u0000\u0000\u0000\u0000"}`, "SO PIN"},
		{"live SO_PIN", `{"SO_PIN":"123456"}`, ""},
		{"live USER_PIN", `{"USER_PIN":"1234"}`, ""},
		{"live SO_PIN_B64", `{"SO_PIN_B64":"` + liveB64 + `"}`, ""},
		{"duplicate case-variant keys", `{"so_pin":"123456","SO_PIN":"\u0000\u0000\u0000\u0000"}`, "SO PIN"},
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

// TestRefuseConsumedPINsJSON_DecoderFoldsCase pins the assumption the guard's
// case-insensitive key match rests on: encoding/json fills a field tagged
// so_pin from an SO_PIN or ſo_pin key, as the REST server's request decode
// does. If the decoder ever stops folding case, this fails loudly.
func TestRefuseConsumedPINsJSON_DecoderFoldsCase(t *testing.T) {
	for _, key := range []string{"SO_PIN", "So_Pin", "ſo_pin"} {
		var req struct {
			SOPIN string `json:"so_pin"`
		}
		if err := json.Unmarshal([]byte(`{"`+key+`":"1234"}`), &req); err != nil {
			t.Fatalf("Unmarshal(%s) = %v", key, err)
		}
		if req.SOPIN != "1234" {
			t.Fatalf("encoding/json did not match key %q to tag so_pin", key)
		}
	}
}
