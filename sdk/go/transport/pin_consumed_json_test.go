// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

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
		{"consumed so_pin then null", `{"so_pin":"\u0000\u0000\u0000\u0000","so_pin":null}`, "SO PIN"},
		{"consumed SO_PIN then null so_pin", `{"SO_PIN":"\u0000\u0000\u0000\u0000","so_pin":null}`, "SO PIN"},
		{"consumed so_pin_b64 then null", `{"so_pin_b64":"` + zeroB64 + `","so_pin_b64":null}`, "SO PIN"},
		{"consumed user_pin then live", `{"user_pin":"\u0000\u0000","user_pin":"1234"}`, "user PIN"},
		{"consumed so_pin then number", `{"so_pin":"\u0000\u0000","so_pin":1}`, "SO PIN"},
		{"null so_pin", `{"so_pin":null}`, ""},
		{"live so_pin then null", `{"so_pin":"1234","so_pin":null}`, ""},
		{"truncated after consumed so_pin", `{"so_pin":"\u0000\u0000","x":`, "SO PIN"},
		{"user then so consumed label order", `{"user_pin":"\u0000\u0000","so_pin":"\u0000\u0000"}`, "SO PIN"},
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

// TestRekeyStartRequest_TrailingNullKeepsPIN pins the server-decoder
// behaviour RefuseConsumedPINsJSON guards against: a trailing duplicate null
// leaves the earlier PIN in the Secret field, so the server would verify it.
func TestRekeyStartRequest_TrailingNullKeepsPIN(t *testing.T) {
	var req RekeyStartRequest
	if err := json.Unmarshal([]byte(`{"so_pin":"\u0000\u0000","so_pin":null}`), &req); err != nil {
		t.Fatalf("Unmarshal = %v", err)
	}
	if string(req.SOPin) != "\x00\x00" {
		t.Fatalf("SOPin = %q, want the earlier zero PIN kept", string(req.SOPin))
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
