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

package tenant

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

func TestUpdateTenant_RegistrationModeSetInheritAndRefusals(t *testing.T) {
	for _, fx := range descriptiveFixtures {
		t.Run(fx.name, func(t *testing.T) {
			svc, _ := fx.new(t)
			ctx := context.Background()
			if _, err := svc.CreateTenant(ctx, "t-reg", "Reg", "", testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			got, err := svc.GetTenant(ctx, "t-reg")
			if err != nil || got.RegistrationMode != "" {
				t.Fatalf("new tenant: mode=%q err=%v, want inherit (empty)", got.RegistrationMode, err)
			}

			got, err = svc.UpdateTenant(ctx, "t-reg", TenantPatch{RegistrationMode: RegistrationModeOpen})
			if err != nil || got.RegistrationMode != RegistrationModeOpen {
				t.Fatalf("set open: mode=%q err=%v", got.RegistrationMode, err)
			}
			// A patch that does not name the mode leaves it unchanged.
			got, err = svc.UpdateTenant(ctx, "t-reg", TenantPatch{Name: "Renamed"})
			if err != nil || got.RegistrationMode != RegistrationModeOpen {
				t.Fatalf("rename: mode=%q err=%v", got.RegistrationMode, err)
			}
			got, err = svc.GetTenant(ctx, "t-reg")
			if err != nil || got.RegistrationMode != RegistrationModeOpen {
				t.Fatalf("read back: mode=%q err=%v", got.RegistrationMode, err)
			}

			got, err = svc.UpdateTenant(ctx, "t-reg", TenantPatch{RegistrationMode: RegistrationModeInviteOnly})
			if err != nil || got.RegistrationMode != RegistrationModeInviteOnly {
				t.Fatalf("set invite_only: mode=%q err=%v", got.RegistrationMode, err)
			}
			got, err = svc.UpdateTenant(ctx, "t-reg", TenantPatch{RegistrationMode: RegistrationModeInherit})
			if err != nil || got.RegistrationMode != "" {
				t.Fatalf("inherit: mode=%q err=%v, want empty", got.RegistrationMode, err)
			}

			if _, err := svc.UpdateTenant(ctx, "t-reg", TenantPatch{RegistrationMode: "public"}); !errors.Is(err, ErrInvalidRegistrationMode) {
				t.Fatalf("bad mode: err=%v, want ErrInvalidRegistrationMode", err)
			}
			if _, err := svc.UpdateTenant(ctx, tenantid.System, TenantPatch{RegistrationMode: RegistrationModeOpen}); !errors.Is(err, ErrSystemTenantRegistrationOpen) {
				t.Fatalf("open on system tenant: err=%v, want ErrSystemTenantRegistrationOpen", err)
			}
		})
	}
}

func TestParseRegistrationMode(t *testing.T) {
	for _, in := range []string{"invite_only", "open", "inherit"} {
		if m, err := ParseRegistrationMode(in); err != nil || string(m) != in {
			t.Errorf("ParseRegistrationMode(%q) = %q, %v", in, m, err)
		}
	}
	for _, in := range []string{"", "OPEN", "closed"} {
		if _, err := ParseRegistrationMode(in); !errors.Is(err, ErrInvalidRegistrationMode) {
			t.Errorf("ParseRegistrationMode(%q): err=%v, want ErrInvalidRegistrationMode", in, err)
		}
	}
}

func TestEffectiveRegistrationMode(t *testing.T) {
	cases := []struct {
		tenant      string
		stored      RegistrationMode
		nodeDefault RegistrationMode
		want        RegistrationMode
	}{
		{"acme", "", "", RegistrationModeInviteOnly},
		{"acme", "", RegistrationModeInviteOnly, RegistrationModeInviteOnly},
		{"acme", "", RegistrationModeOpen, RegistrationModeOpen},
		{"acme", RegistrationModeOpen, RegistrationModeInviteOnly, RegistrationModeOpen},
		{"acme", RegistrationModeInviteOnly, RegistrationModeOpen, RegistrationModeInviteOnly},
		{"acme", "", "garbage", RegistrationModeInviteOnly},
		{"acme", "garbage", RegistrationModeOpen, RegistrationModeOpen},
		// The system tenant is always invite_only, whatever the default
		// or a stored value says.
		{tenantid.System, "", RegistrationModeOpen, RegistrationModeInviteOnly},
		{tenantid.System, RegistrationModeOpen, RegistrationModeOpen, RegistrationModeInviteOnly},
		{"", "", RegistrationModeOpen, RegistrationModeInviteOnly},
	}
	for _, c := range cases {
		if got := EffectiveRegistrationMode(c.tenant, c.stored, c.nodeDefault); got != c.want {
			t.Errorf("EffectiveRegistrationMode(%q, %q, %q) = %q, want %q", c.tenant, c.stored, c.nodeDefault, got, c.want)
		}
	}
}
