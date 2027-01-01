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
	"errors"
	"strings"
	"testing"
)

// consumedPINCase builds one PIN-carrying request with the given SO and user
// PIN; hasUser is false for a type with no user PIN field.
type consumedPINCase struct {
	name    string
	hasUser bool
	build   func(so, user Secret) any
}

func consumedPINCases() []consumedPINCase {
	return []consumedPINCase{
		{"BarrierInitialize", true, func(so, user Secret) any {
			return &BarrierInitializeRequest{SOPin: so, UserPin: user}
		}},
		{"BarrierSeal", false, func(so, _ Secret) any { return &BarrierSealRequest{SOPin: so} }},
		{"BarrierInitializeShamir", true, func(so, user Secret) any {
			return &BarrierInitializeShamirRequest{SOPin: so, UserPin: user}
		}},
		{"BarrierGenerateRecoveryKeys", false, func(so, _ Secret) any {
			return &BarrierGenerateRecoveryKeysRequest{SOPin: so}
		}},
		{"BarrierRekeyStart", false, func(so, _ Secret) any { return &RekeyStartRequest{SOPin: so} }},
		{"BarrierOfficerRevoke", false, func(so, _ Secret) any { return &OfficerRevokeRequest{SOPin: so} }},
		{"CeremonyInitialize", true, func(so, user Secret) any {
			return &CeremonyInitializeRequest{SOPin: so, UserPin: user}
		}},
		{"CeremonySignCSR", false, func(so, _ Secret) any { return &SignCSRInitRequest{SOPin: so} }},
		{"CreateTenant", false, func(so, _ Secret) any { return &CreateTenantRequest{SOPin: so} }},
	}
}

func TestRefuseConsumedPINs(t *testing.T) {
	const real = "so-pin-4821"
	zero := func() Secret { return make(Secret, len(real)) }
	for _, tc := range consumedPINCases() {
		t.Run(tc.name, func(t *testing.T) {
			type variant struct {
				name      string
				so, user  Secret
				wantField string
			}
			variants := []variant{
				{"empty", nil, nil, ""},
				{"real SO PIN", Secret(real), nil, ""},
				{"consumed SO PIN", zero(), nil, "SO PIN"},
				{"real PIN with a zero byte", Secret("12\x0034"), nil, ""},
			}
			if tc.hasUser {
				variants = append(variants,
					variant{"real user PIN", nil, Secret("user-77"), ""},
					variant{"consumed user PIN", Secret(real), zero(), "user PIN"},
					variant{"both consumed", zero(), zero(), "SO PIN"},
				)
			}
			for _, v := range variants {
				t.Run(v.name, func(t *testing.T) {
					err := RefuseConsumedPINs(tc.name, tc.build(v.so, v.user))
					if v.wantField == "" {
						if err != nil {
							t.Fatalf("RefuseConsumedPINs = %v, want nil", err)
						}
						return
					}
					var cErr *ConsumedPINError
					if !errors.As(err, &cErr) {
						t.Fatalf("RefuseConsumedPINs = %v, want *ConsumedPINError", err)
					}
					if cErr.Method != tc.name || cErr.Field != v.wantField {
						t.Fatalf("ConsumedPINError = %+v, want Method %q Field %q", cErr, tc.name, v.wantField)
					}
					msg := err.Error()
					if !strings.Contains(msg, tc.name) || !strings.Contains(msg, v.wantField) {
						t.Fatalf("message %q does not name the method and field", msg)
					}
					if strings.Contains(msg, real) || strings.Contains(msg, "\x00") {
						t.Fatalf("message %q carries PIN bytes", msg)
					}
				})
			}
		})
	}
}

// A request resent after a call consumed it is refused: WipePINs is what
// every transport defers, so the second send sees the zeroed PINs.
func TestRefuseConsumedPINs_AfterWipe(t *testing.T) {
	req := &CeremonyInitializeRequest{SOPin: Secret("so-1234"), UserPin: Secret("u-5678")}
	if err := RefuseConsumedPINs("CeremonyInitialize", req); err != nil {
		t.Fatalf("first send: %v", err)
	}
	req.WipePINs()
	var cErr *ConsumedPINError
	if err := RefuseConsumedPINs("CeremonyInitialize", req); !errors.As(err, &cErr) {
		t.Fatalf("resend = %v, want *ConsumedPINError", err)
	}
}

// An unseal request whose backend PIN an earlier call consumed is refused and
// names that PIN; the unseal secret beside it is not one.
func TestRefuseConsumedPINs_BackendPIN(t *testing.T) {
	req := &BarrierUnsealRequest{Secret: []byte("unseal"), BackendPin: Secret("backend-4821")}
	if err := RefuseConsumedPINs("BarrierUnseal", req); err != nil {
		t.Fatalf("first send: %v", err)
	}
	req.WipePINs()
	for name, resent := range map[string]any{"pointer": req, "value": *req} {
		var cErr *ConsumedPINError
		if err := RefuseConsumedPINs("BarrierUnseal", resent); !errors.As(err, &cErr) || cErr.Field != "backend PIN" {
			t.Fatalf("%s resent = %v, want *ConsumedPINError on the backend PIN", name, err)
		}
	}
}

func TestRefuseConsumedPINs_NoPINsOrNil(t *testing.T) {
	for name, req := range map[string]any{
		"nil":                  nil,
		"typed nil":            (*BarrierInitializeRequest)(nil),
		"request without PINs": &BarrierUnsealRequest{Secret: make([]byte, 8)},
		"value without PINs":   BarrierUnsealRequest{Secret: make([]byte, 8)},
		"live value":           BarrierSealRequest{SOPin: Secret("1234")},
		"non-struct value":     42,
	} {
		if err := RefuseConsumedPINs("Request", req); err != nil {
			t.Fatalf("%s: RefuseConsumedPINs = %v, want nil", name, err)
		}
	}
}

// TestRefuseConsumedPINs_Value pins that a request passed by value -- REST
// marshals any value, so *req may be resent after its PIN was wiped -- is
// refused exactly like the pointer.
func TestRefuseConsumedPINs_Value(t *testing.T) {
	for name, req := range map[string]any{
		"seal":     BarrierSealRequest{SOPin: make(Secret, 4)},
		"ceremony": CeremonyInitializeRequest{SOPin: Secret("1234"), UserPin: make(Secret, 4)},
	} {
		var cErr *ConsumedPINError
		if err := RefuseConsumedPINs("Request", req); !errors.As(err, &cErr) {
			t.Fatalf("%s: RefuseConsumedPINs = %v, want *ConsumedPINError", name, err)
		}
	}
}
