package tenant

import (
	"context"
	"errors"
	"log/slog"
	"testing"
)

// grantsOperatorAccess is the operator-access decision the callers of the
// floor make (operator_identity_access.go, rest_registry.go): read the floor,
// and grant unless the effective policy is strict. A read error refuses.
func grantsOperatorAccess(ctx context.Context, read func(context.Context) (ClusterIsolationPolicy, error), info *TenantInfo) bool {
	floor, err := read(ctx)
	if err != nil {
		return false
	}
	return EffectiveIsolationPolicy(floor, info.IsolationPolicy) != ClusterIsolationPolicyStrict
}

// TestIsolationPolicy_UnknownStoredValueRefused: a floor record holding a
// value this package does not recognize is refused on every read, so the
// access decision built on it refuses; it is never read as operator-access.
func TestIsolationPolicy_UnknownStoredValueRefused(t *testing.T) {
	ctx := context.Background()
	for _, stored := range []string{"Strict", "strict ", "operator_access", "lockdown"} {
		t.Run("standalone/"+stored, func(t *testing.T) {
			svc, _ := newTestService(t)
			info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if err := svc.store.Put(ctx, clusterIsolationPolicyKey, []byte(stored)); err != nil {
				t.Fatalf("store the floor record: %v", err)
			}
			assertUnknownFloorRefused(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy, info, stored)
		})
		t.Run("raft/"+stored, func(t *testing.T) {
			svc := newRaftTenantForTightening(t, "acme")
			info, err := svc.GetTenant(ctx, "acme")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if err := svc.store.Put(ctx, clusterIsolationPolicyKey, []byte(stored)); err != nil {
				t.Fatalf("store the floor record: %v", err)
			}
			assertUnknownFloorRefused(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy, info, stored)
		})
		t.Run("kv/"+stored, func(t *testing.T) {
			svc := &kvTenantService{store: newMemKVStore(), logger: slog.Default()}
			info, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin())
			if err != nil {
				t.Fatalf("CreateTenant: %v", err)
			}
			if err := svc.store.Put(ctx, clusterIsolationPolicyKey, []byte(stored)); err != nil {
				t.Fatalf("store the floor record: %v", err)
			}
			assertUnknownFloorRefused(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy, info, stored)
		})
	}
}

func assertUnknownFloorRefused(t *testing.T, ctx context.Context,
	read func(context.Context) (ClusterIsolationPolicy, error),
	set func(context.Context, ClusterIsolationPolicy) error,
	info *TenantInfo, stored string,
) {
	t.Helper()
	if grantsOperatorAccess(ctx, read, info) {
		t.Fatalf("stored floor %q granted operator access to %s", stored, info.ID)
	}
	floor, err := read(ctx)
	var invalid *InvalidIsolationPolicyError
	if !errors.As(err, &invalid) || invalid.Value != stored {
		t.Fatalf("ClusterIsolationPolicy over stored %q = (%q, %v), want *InvalidIsolationPolicyError", stored, floor, err)
	}
	if err := set(ctx, ClusterIsolationPolicyOperatorAccess); !errors.As(err, &invalid) {
		t.Fatalf("SetClusterIsolationPolicy(operator-access) over stored %q = %v, want refused", stored, err)
	}
}

// TestEffectiveIsolationPolicy_UnknownValuesAreStrict: the effective policy
// fails closed on a value it does not recognize on either side.
func TestEffectiveIsolationPolicy_UnknownValuesAreStrict(t *testing.T) {
	cases := []struct {
		floor  ClusterIsolationPolicy
		tenant TenantIsolationPolicy
		want   ClusterIsolationPolicy
	}{
		{ClusterIsolationPolicyUnset, TenantIsolationPolicyInherit, ClusterIsolationPolicyOperatorAccess},
		{ClusterIsolationPolicyOperatorAccess, TenantIsolationPolicyInherit, ClusterIsolationPolicyOperatorAccess},
		{ClusterIsolationPolicyOperatorAccess, TenantIsolationPolicyStrict, ClusterIsolationPolicyStrict},
		{ClusterIsolationPolicyStrict, TenantIsolationPolicyInherit, ClusterIsolationPolicyStrict},
		{ClusterIsolationPolicy("lockdown"), TenantIsolationPolicyInherit, ClusterIsolationPolicyStrict},
		{ClusterIsolationPolicyOperatorAccess, TenantIsolationPolicy("Strict"), ClusterIsolationPolicyStrict},
		{ClusterIsolationPolicyUnset, TenantIsolationPolicy("inherit"), ClusterIsolationPolicyStrict},
	}
	for _, c := range cases {
		if got := EffectiveIsolationPolicy(c.floor, c.tenant); got != c.want {
			t.Errorf("EffectiveIsolationPolicy(%q, %q) = %q, want %q", c.floor, c.tenant, got, c.want)
		}
	}
}

// TestSetClusterIsolationPolicy_StrictRefusedOnAPartialTenantList: a tenant
// record the floor cannot read is a tenant it has not checked, so the floor
// refuses to go strict rather than skip it as ListTenants does.
func TestSetClusterIsolationPolicy_StrictRefusedOnAPartialTenantList(t *testing.T) {
	ctx := context.Background()
	t.Run("raft", func(t *testing.T) {
		svc := newRaftTenantForTightening(t, "acme")
		svc.SetNodeKeyLogProbe(&fixedProbe{})
		svc.SetAuditRouteProbe(noSystemAuditRoute{})
		if err := svc.store.Put(ctx, metadataPrefix+"ghost", []byte("{not a tenant record")); err != nil {
			t.Fatalf("store the unreadable record: %v", err)
		}
		assertPartialListRefusesStrict(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy)

		if err := svc.store.Delete(ctx, metadataPrefix+"ghost"); err != nil {
			t.Fatalf("remove the unreadable record: %v", err)
		}
		if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
			t.Fatalf("SetClusterIsolationPolicy(strict) over a complete list = %v, want nil", err)
		}
	})
	t.Run("standalone", func(t *testing.T) {
		svc, _ := newTestService(t)
		if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant: %v", err)
		}
		if err := svc.store.Put(ctx, metadataPrefix+"ghost", []byte("{not a tenant record")); err != nil {
			t.Fatalf("store the unreadable record: %v", err)
		}
		assertPartialListRefusesStrict(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy)
	})
	t.Run("kv", func(t *testing.T) {
		svc := &kvTenantService{store: newMemKVStore(), logger: slog.Default()}
		if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
			t.Fatalf("CreateTenant: %v", err)
		}
		if err := svc.store.Put(ctx, metadataPrefix+"ghost", []byte("{not a tenant record")); err != nil {
			t.Fatalf("store the unreadable record: %v", err)
		}
		assertPartialListRefusesStrict(t, ctx, svc.ClusterIsolationPolicy, svc.SetClusterIsolationPolicy)
	})
}

func assertPartialListRefusesStrict(t *testing.T, ctx context.Context,
	read func(context.Context) (ClusterIsolationPolicy, error),
	set func(context.Context, ClusterIsolationPolicy) error,
) {
	t.Helper()
	err := set(ctx, ClusterIsolationPolicyStrict)
	var se *StoreError
	if !errors.As(err, &se) || se.Op != "isolation-floor-get" {
		t.Fatalf("SetClusterIsolationPolicy(strict) with an unreadable tenant record = %v, want the floor refused", err)
	}
	if got, err := read(ctx); err != nil || got == ClusterIsolationPolicyStrict {
		t.Fatalf("floor after the refusal = (%q, %v), want it left below strict", got, err)
	}
}
