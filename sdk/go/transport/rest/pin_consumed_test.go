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

package rest

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Every PIN method refuses a consumed (all-zero) PIN with
// *transport.ConsumedPINError before the TLS guard and before any I/O: the
// transport here is open but unconnected, so reaching the wire would fail
// some other way. A real PIN is not refused as consumed.
func TestConsumedPIN_RefusedBeforeIO(t *testing.T) {
	ctx := context.Background()
	zero := func() transport.Secret { return make(transport.Secret, 6) }
	calls := map[string]func(tr *Transport, so, user transport.Secret) error{
		"BarrierInitialize": func(tr *Transport, so, user transport.Secret) error {
			return tr.BarrierInitialize(ctx, &transport.BarrierInitializeRequest{SOPin: so, UserPin: user})
		},
		"BarrierInitializeShamir": func(tr *Transport, so, user transport.Secret) error {
			_, err := tr.BarrierInitializeShamir(ctx, &transport.BarrierInitializeShamirRequest{SOPin: so, UserPin: user})
			return err
		},
		"BarrierGenerateRecoveryKeys": func(tr *Transport, so, _ transport.Secret) error {
			_, err := tr.BarrierGenerateRecoveryKeys(ctx, &transport.BarrierGenerateRecoveryKeysRequest{SOPin: so})
			return err
		},
		"BarrierRekeyStart": func(tr *Transport, so, _ transport.Secret) error {
			_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{SOPin: so})
			return err
		},
		"BarrierOfficerRevoke": func(tr *Transport, so, _ transport.Secret) error {
			_, err := tr.BarrierOfficerRevoke(ctx, &transport.OfficerRevokeRequest{SOPin: so})
			return err
		},
		"CeremonyInitialize": func(tr *Transport, so, user transport.Secret) error {
			_, err := tr.CeremonyInitialize(ctx, &transport.CeremonyInitializeRequest{SOPin: so, UserPin: user})
			return err
		},
		"CeremonySignCSR": func(tr *Transport, so, _ transport.Secret) error {
			_, err := tr.CeremonySignCSR(ctx, &transport.SignCSRInitRequest{SOPin: so})
			return err
		},
		"CreateTenant": func(tr *Transport, so, _ transport.Secret) error {
			_, err := tr.CreateTenant(ctx, &transport.CreateTenantRequest{ID: "acme", SOPin: so})
			return err
		},
		"BarrierSeal": func(tr *Transport, so, _ transport.Secret) error {
			return tr.Request(ctx, "BarrierSeal", &transport.BarrierSealRequest{SOPin: so}, nil)
		},
		// Request marshals any value, so *req resent after a wipe is refused too.
		"BarrierSealValue": func(tr *Transport, so, _ transport.Secret) error {
			return tr.Request(ctx, "BarrierSealValue", transport.BarrierSealRequest{SOPin: so}, nil)
		},
		"CeremonyInitializeValue": func(tr *Transport, so, user transport.Secret) error {
			return tr.Request(ctx, "CeremonyInitializeValue", transport.CeremonyInitializeRequest{SOPin: so, UserPin: user}, nil)
		},
	}
	userPIN := map[string]bool{"BarrierInitialize": true, "BarrierInitializeShamir": true, "CeremonyInitialize": true, "CeremonyInitializeValue": true}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			open := &Transport{config: &transport.Config{}}
			var cErr *transport.ConsumedPINError
			if err := call(open, zero(), nil); !errors.As(err, &cErr) || cErr.Method != name || cErr.Field != "SO PIN" {
				t.Fatalf("consumed SO PIN = %v, want *ConsumedPINError{%s, SO PIN}", err, name)
			}
			if userPIN[name] {
				if err := call(open, transport.Secret("so-1234"), zero()); !errors.As(err, &cErr) || cErr.Field != "user PIN" {
					t.Fatalf("consumed user PIN = %v, want *ConsumedPINError for the user PIN", err)
				}
			}
			closed := &Transport{config: &transport.Config{}}
			closed.closed.Store(true)
			if err := call(closed, transport.Secret("so-1234"), nil); err == nil || errors.As(err, &cErr) {
				t.Fatalf("real PIN on a closed transport = %v, want a refusal other than consumed", err)
			}
		})
	}
}
