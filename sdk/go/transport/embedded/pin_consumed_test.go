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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// countingPINs counts the SO PIN verifications the server side makes, so a
// test can show a refused request never reached it.
type countingPINs struct {
	pin.PINBackend
	verifies int
}

func (c *countingPINs) VerifySOPIN(ctx context.Context, p *secure.Secret) error {
	c.verifies++
	return c.PINBackend.VerifySOPIN(ctx, p)
}

// A request resent after a call consumed its SO PIN is refused with
// *ConsumedPINError before the server verifies anything: the wrong-PIN
// attempt is counted once, never twice.
func TestEmbedded_ResentConsumedPIN_RefusedBeforeTheServer(t *testing.T) {
	inner := pintest.NewBackend(t)
	if err := inner.SetSOPIN(context.Background(), nil, pintest.Seal(t, rekeySOPIN)); err != nil {
		t.Fatal(err)
	}
	pins := &countingPINs{PINBackend: inner}
	tr := newRekeyTransport(t, pins)
	ctx := context.Background()

	revoke := &transport.OfficerRevokeRequest{Domain: transport.DomainUnseal, Username: "bob", SOPin: transport.Secret("wrong-pin-0000")}
	if _, err := tr.BarrierOfficerRevoke(ctx, revoke); !errors.Is(err, pin.ErrPINInvalid) {
		t.Fatalf("first send = %v, want pin.ErrPINInvalid", err)
	}
	if pins.verifies != 1 {
		t.Fatalf("server verified the SO PIN %d times, want 1", pins.verifies)
	}
	var cErr *transport.ConsumedPINError
	if _, err := tr.BarrierOfficerRevoke(ctx, revoke); !errors.As(err, &cErr) || cErr.Field != "SO PIN" {
		t.Fatalf("resend = %v, want *ConsumedPINError for the SO PIN", err)
	}
	if err := tr.Request(ctx, "BarrierOfficerRevoke", revoke, nil); !errors.As(err, &cErr) {
		t.Fatalf("resend through Request = %v, want *ConsumedPINError", err)
	}
	if pins.verifies != 1 {
		t.Fatalf("a refused resend reached the server: %d SO PIN verifications, want 1", pins.verifies)
	}

	// The right PIN still opens the round: the refusals spent no attempt.
	if _, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2, SOPin: transport.Secret(rekeySOPIN)}); err != nil {
		t.Fatalf("BarrierRekeyStart with the right PIN: %v", err)
	}
}

// Every typed PIN method of the embedded transport refuses a consumed PIN
// before it looks for its service: the transport here has none, so any
// other error would mean the check did not run first. An empty PIN is not
// consumed and reaches the service check.
func TestEmbedded_ConsumedPIN_EveryMethod(t *testing.T) {
	tr, err := New(newMockKVService(), &mockAdminService{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	zero := func() transport.Secret { return make(transport.Secret, 6) }
	calls := map[string]func(so, user transport.Secret) error{
		"BarrierInitialize": func(so, user transport.Secret) error {
			return tr.BarrierInitialize(ctx, &transport.BarrierInitializeRequest{Secret: []byte("s"), SOPin: so, UserPin: user})
		},
		"BarrierInitializeShamir": func(so, user transport.Secret) error {
			_, err := tr.BarrierInitializeShamir(ctx, &transport.BarrierInitializeShamirRequest{Threshold: 2, TotalShares: 2, SOPin: so, UserPin: user})
			return err
		},
		"BarrierGenerateRecoveryKeys": func(so, _ transport.Secret) error {
			_, err := tr.BarrierGenerateRecoveryKeys(ctx, &transport.BarrierGenerateRecoveryKeysRequest{Threshold: 2, SOPin: so})
			return err
		},
		"BarrierRekeyStart": func(so, _ transport.Secret) error {
			_, err := tr.BarrierRekeyStart(ctx, &transport.RekeyStartRequest{Domain: transport.DomainUnseal, Threshold: 2, SOPin: so})
			return err
		},
		"BarrierOfficerRevoke": func(so, _ transport.Secret) error {
			_, err := tr.BarrierOfficerRevoke(ctx, &transport.OfficerRevokeRequest{Domain: transport.DomainUnseal, Username: "bob", SOPin: so})
			return err
		},
		"CeremonyInitialize": func(so, user transport.Secret) error {
			_, err := tr.CeremonyInitialize(ctx, &transport.CeremonyInitializeRequest{SOPin: so, UserPin: user})
			return err
		},
		"CeremonySignCSR": func(so, _ transport.Secret) error {
			_, err := tr.CeremonySignCSR(ctx, &transport.SignCSRInitRequest{Username: "u", SOPin: so})
			return err
		},
		"CreateTenant": func(so, _ transport.Secret) error {
			_, err := tr.CreateTenant(ctx, &transport.CreateTenantRequest{ID: "acme", Name: "acme", SOPin: so})
			return err
		},
		"Request(BarrierSeal)": func(so, _ transport.Secret) error {
			return tr.Request(ctx, "BarrierSeal", &transport.BarrierSealRequest{SOPin: so}, nil)
		},
	}
	userPIN := map[string]bool{"BarrierInitialize": true, "BarrierInitializeShamir": true, "CeremonyInitialize": true}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			var cErr *transport.ConsumedPINError
			so := zero()
			if err := call(so, nil); !errors.As(err, &cErr) || cErr.Field != "SO PIN" {
				t.Fatalf("consumed SO PIN = %v, want *ConsumedPINError for the SO PIN", err)
			}
			if userPIN[name] {
				if err := call(transport.Secret("so-1234"), zero()); !errors.As(err, &cErr) || cErr.Field != "user PIN" {
					t.Fatalf("consumed user PIN = %v, want *ConsumedPINError for the user PIN", err)
				}
			}
			if err := call(nil, nil); errors.As(err, &cErr) {
				t.Fatalf("empty PIN refused as consumed: %v", err)
			}
			if err := call(transport.Secret("so-1234"), nil); errors.As(err, &cErr) {
				t.Fatalf("real PIN refused as consumed: %v", err)
			}
		})
	}
}
