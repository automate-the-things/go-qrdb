package tenant

import (
	"context"
	"errors"
	"testing"
)

// TestTenantTypeChange_StrictRunsTightening: a type change that brings a
// strict tenant into a kind strict enforcement governs makes it strict as
// surely as a policy change does, so it runs the same tightening checks and
// is refused while the tenant still has node-keyed logs. It is strict either
// by its own policy or by a strict cluster floor.
func TestTenantTypeChange_StrictRunsTightening(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name  string
		setup func(t *testing.T, svc *TenantService)
	}{
		{"tenant-policy-strict", func(t *testing.T, svc *TenantService) {
			if _, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationPolicy: TenantIsolationPolicyStrict}); err != nil {
				t.Fatalf("UpdateTenant(policy strict) on a prefix tenant: %v", err)
			}
		}},
		{"cluster-floor-strict", func(t *testing.T, svc *TenantService) {
			if err := svc.SetClusterIsolationPolicy(ctx, ClusterIsolationPolicyStrict); err != nil {
				t.Fatalf("SetClusterIsolationPolicy(strict) with no raft tenant: %v", err)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			svc, _ := newPlatformService(t, &bookDouble{}, nil)
			if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
				t.Fatalf("CreateTenant(prefix): %v", err)
			}
			c.setup(t, svc)
			svc.SetTenantDataProbe(&fakeDataProbe{})
			probe := &fixedProbe{dbs: map[string][]string{"acme": {"orders"}}}
			svc.SetNodeKeyLogProbe(probe)
			svc.SetAuditRouteProbe(noSystemAuditRoute{})

			_, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationType: IsolationRaft})
			var nk *NodeKeyLogsError
			if !errors.As(err, &nk) || nk.TenantID != "acme" {
				t.Fatalf("UpdateTenant(prefix -> raft) on a strict tenant with node-keyed logs = %v, want *NodeKeyLogsError", err)
			}
			info, err := svc.GetTenant(ctx, "acme")
			if err != nil {
				t.Fatalf("GetTenant: %v", err)
			}
			if info.EffectiveIsolationType() != IsolationPrefix {
				t.Fatalf("refused type change committed: isolation type = %q, want prefix", info.EffectiveIsolationType())
			}

			probe.dbs = nil
			if _, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationType: IsolationRaft}); err != nil {
				t.Fatalf("UpdateTenant(prefix -> raft) once the logs are gone: %v", err)
			}
			if len(probe.probed) != 2 {
				t.Fatalf("node-key log probe ran %d times over two type changes, want 2", len(probe.probed))
			}
		})
	}
}

// TestTenantTypeChange_InheritUnderOpenFloorNotTightened: with an open floor
// and the tenant's own policy inherit, a type change makes nothing strict,
// so it runs no tightening check.
func TestTenantTypeChange_InheritUnderOpenFloorNotTightened(t *testing.T) {
	ctx := context.Background()
	svc, _ := newPlatformService(t, &bookDouble{}, nil)
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant(prefix): %v", err)
	}
	svc.SetTenantDataProbe(&fakeDataProbe{})
	probe := &fixedProbe{dbs: map[string][]string{"acme": {"orders"}}}
	svc.SetNodeKeyLogProbe(probe)
	svc.SetAuditRouteProbe(noSystemAuditRoute{})
	if _, err := svc.UpdateTenant(ctx, "acme", TenantPatch{IsolationType: IsolationRaft}); err != nil {
		t.Fatalf("UpdateTenant(prefix -> raft) on an inherit tenant under an open floor: %v", err)
	}
	if len(probe.probed) != 0 {
		t.Fatalf("node-key log probe ran for a change that tightens nothing: %v", probe.probed)
	}
}
