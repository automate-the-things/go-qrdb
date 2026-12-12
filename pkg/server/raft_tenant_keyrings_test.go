package server

import (
	"context"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// The raft keyring supplier carries the recovery keyring of each unsealed,
// system-managed tenant with recovery keys, and nothing for a system-managed
// tenant without them, a self-managed tenant or a sealed one (plan 1777 F18,
// option (b)).
func TestRaftTenantKeyrings_CarriesOnlyRecoveryKeyrings(t *testing.T) {
	ctx := context.Background()
	_, _, _, reg := selfManagedSource(t)
	if got, err := (RaftTenantKeyrings{Barriers: reg}).RaftTenantKeyrings(ctx); err != nil || len(got) != 0 {
		t.Fatalf("before recovery keys: %+v, %v; want none", got, err)
	}
	if got, err := (RaftTenantKeyrings{}).RaftTenantKeyrings(ctx); err != nil || got != nil {
		t.Fatalf("no registry: %+v, %v; want none", got, err)
	}

	tb, err := reg.GetTenant("auto")
	if err != nil {
		t.Fatalf("GetTenant: %v", err)
	}
	tb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := tb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys: %v", err)
	}
	for _, id := range []string{"plain", "sealed"} {
		if _, err := reg.RegisterBarrierTenant(ctx, id, true); err != nil {
			t.Fatalf("RegisterBarrierTenant %s: %v", id, err)
		}
		if err := reg.InitializeTenant(ctx, id, seal.Credentials{}); err != nil {
			t.Fatalf("InitializeTenant %s: %v", id, err)
		}
	}
	stb, err := reg.GetTenant("sealed")
	if err != nil {
		t.Fatalf("GetTenant sealed: %v", err)
	}
	stb.Barrier().SetCeremonyDistributor(recoveryHolders{})
	if _, err := stb.Barrier().GenerateRecoveryKeys(ctx, 2, ""); err != nil {
		t.Fatalf("GenerateRecoveryKeys sealed: %v", err)
	}
	if err := reg.SealTenant("sealed"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}

	got, err := (RaftTenantKeyrings{Barriers: reg}).RaftTenantKeyrings(ctx)
	if err != nil || len(got) != 1 {
		t.Fatalf("RaftTenantKeyrings = %+v, %v; want auto's keyring only", got, err)
	}
	if got[0].TenantID != "auto" || !got[0].AutoUnseal || !seal.IsRecoveryKeyring(got[0].Keyring) {
		t.Fatalf("carried %+v; want auto's recovery keyring, system-managed", got[0])
	}
}
