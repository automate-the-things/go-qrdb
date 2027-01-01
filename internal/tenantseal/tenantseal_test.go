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

package tenantseal

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

var errSealed = errors.New("tenant is sealed")

// Only the caller whose certificate names the refused tenant gets a marked
// refusal; every other caller gets the refusal itself.
func TestForCaller_OnlyTheTenantsOwnCertificate(t *testing.T) {
	bg := context.Background()
	for _, tc := range []struct {
		name   string
		ctx    context.Context
		tenant string
		told   bool
	}{
		{"certificate of the tenant", WithCertificateTenant(bg, "vault"), "vault", true},
		{"certificate of another tenant", WithCertificateTenant(bg, "acme"), "vault", false},
		{"no certificate bound", bg, "vault", false},
		{"certificate naming no tenant", WithCertificateTenant(bg, ""), "vault", false},
		{"neither names a tenant", WithCertificateTenant(bg, ""), "", false},
		{"a later caller without one", WithCertificateTenant(WithCertificateTenant(bg, "vault"), ""), "vault", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := ForCaller(tc.ctx, tc.tenant, errSealed)
			if got := Told(fmt.Errorf("read users: %w", err)); got != tc.told {
				t.Fatalf("Told() = %v, want %v", got, tc.told)
			}
			if !tc.told && err != errSealed {
				t.Fatalf("ForCaller() = %#v, want the refusal unchanged", err)
			}
			if !errors.Is(err, errSealed) || err.Error() != errSealed.Error() {
				t.Fatalf("ForCaller() = %v, want the text and the match of %v", err, errSealed)
			}
		})
	}
}

// Resolve marks a refusal made by Sealed for the caller whose certificate names
// the sealed tenant, and for no other caller.
func TestResolve_MarksOnlyASealedRefusal(t *testing.T) {
	bg := context.Background()
	own := WithCertificateTenant(bg, "vault")
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		told bool
	}{
		{"certificate of the tenant", own, Sealed("vault", errSealed), true},
		{"certificate of another tenant", WithCertificateTenant(bg, "acme"), Sealed("vault", errSealed), false},
		{"no certificate", bg, Sealed("vault", errSealed), false},
		{"a refusal Sealed did not make", own, errSealed, false},
		{"no error", own, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			svc, err := Resolve(tc.ctx, func(tenantID, db string) (string, error) {
				return tenantID + "/" + db, tc.err
			}, "vault", "app")
			if svc != "vault/app" {
				t.Fatalf("Resolve() = %q, want the service of vault/app", svc)
			}
			if !errors.Is(err, tc.err) || Told(err) != tc.told {
				t.Fatalf("Resolve() = %v, told %v; want %v, told %v", err, Told(err), tc.err, tc.told)
			}
		})
	}
}

// Sealed by itself tells nobody and keeps the refusal it holds. Without an
// error or a tenant it has nothing to add.
func TestSealed_TellsNobody(t *testing.T) {
	err := Sealed("vault", errSealed)
	if Told(err) || !errors.Is(err, errSealed) || err.Error() != errSealed.Error() {
		t.Fatalf("Sealed() = %v, told %v", err, Told(err))
	}
	if Sealed("vault", nil) != nil || Sealed("", errSealed) != errSealed {
		t.Fatal("Sealed() changed an outcome that names no sealed tenant")
	}
}

func TestForCaller_NoErrorStaysNone(t *testing.T) {
	if err := ForCaller(WithCertificateTenant(context.Background(), "vault"), "vault", nil); err != nil {
		t.Fatalf("ForCaller(nil) = %v, want nil", err)
	}
	if Told(nil) {
		t.Fatal("Told(nil) = true, want false")
	}
}
