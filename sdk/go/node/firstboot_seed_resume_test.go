package node

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// crashSeedTenant leaves what a process that died inside a seed's create of
// acme leaves: the claim applying with acme journalled intended, and acme's
// record provisioning, created an hour ago. bind runs where the first admin
// is bound, before the crash.
// A nil bind crashes later: the admin is bound to its certificate and only
// the activation is missing.
func crashSeedTenant(ctx context.Context, t *testing.T, n *Node, st seed.Tenant, digest, holder string, bind func(ctx context.Context) error) {
	t.Helper()
	svc := n.Services()
	ledger := newSeedLedger(svc.KV)
	claim, err := json.Marshal(map[string]any{
		"digest": digest, "state": "applying", "holder": holder,
		"journal": []map[string]any{{"item": seed.Item{Kind: seed.KindTenant, Tenant: "acme"}, "status": "intended"}},
	})
	require.NoError(t, err)
	stored, err := ledger.PutIfAbsent(ctx, seed.LedgerKey, claim)
	require.NoError(t, err)
	require.True(t, stored)

	owner := "firstboot-seed/" + digest
	if bind == nil {
		_, err := svc.TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
			CreateOwner: owner, ID: st.ID, Name: st.DisplayName, AdminUsername: st.FirstAdmin.Username,
			AdminCertPEM: []byte(st.FirstAdmin.CertPEM), TrustAnchorsPEM: []byte(st.FirstAdmin.TrustAnchorsPEM),
		})
		require.NoError(t, err)
		rewriteTenantRecord(ctx, t, n, st.ID)
		return
	}
	crash := tenant.FirstAdminBinderFunc(func(ctx context.Context, _ *tenant.TenantInfo) error {
		if err := bind(ctx); err != nil {
			return err
		}
		panic("crash")
	})
	require.PanicsWithValue(t, "crash", func() {
		_, err := svc.Tenant.CreateTenant(ctx, "acme", "Acme", tenant.IsolationPrefix,
			tenant.WithFirstAdmin(crash), tenant.WithCreateOwner(owner))
		require.NoError(t, err, "the create ended before the crash")
	})
	info, err := svc.Tenant.GetTenant(ctx, "acme")
	require.NoError(t, err)
	require.Equal(t, tenant.StatusProvisioning, info.Status)
	rewriteTenantRecord(ctx, t, n, "acme")
}

// rewriteTenantRecord makes id's stored record provisioning and an hour old.
func rewriteTenantRecord(ctx context.Context, t *testing.T, n *Node, id string) {
	t.Helper()
	svc := n.Services()
	key := "__sys:tenants/" + id
	old, err := svc.KV.Get(ctx, key)
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, json.Unmarshal(old, &record))
	record["status"] = tenant.StatusProvisioning
	record["created_at"] = time.Now().UTC().Add(-time.Hour)
	aged, err := json.Marshal(record)
	require.NoError(t, err)
	swapped, err := svc.KV.CompareAndSwap(ctx, key, old, aged)
	require.NoError(t, err)
	require.True(t, swapped)
}

// A seed resumed after a crash inside a tenant's create ends fully applied:
// the tenant is active, its first admin is bound to the seed's certificate,
// and a later provisioning reconcile removes nothing (#2920).
func TestNode_ApplyFirstBootSeed_ResumesAHalfMadeTenant(t *testing.T) {
	noAccount := func(*Node) func(context.Context) error {
		return func(context.Context) error { return nil }
	}
	unboundAccount := func(n *Node) func(context.Context) error {
		return func(ctx context.Context) error {
			_, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
				Username: "alice", TenantID: "acme", WithoutEmailLoginKey: true,
			})
			return err
		}
	}
	for _, mode := range seedTestNodes() {
		for name, bind := range map[string]func(*Node) func(context.Context) error{
			"before the account": noAccount,
			"after the account":  unboundAccount,
			"after the bind":     func(*Node) func(context.Context) error { return nil },
		} {
			t.Run(mode.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				n := mode.boot(ctx, t)
				t.Cleanup(func() { _ = n.Close() })
				s := newSeedSigner(t)
				doc := nodeSeedDoc(t)
				raw := s.seal(t, doc)
				opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "node-1"}
				opened, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
				require.NoError(t, err)
				crashSeedTenant(ctx, t, n, doc.Tenants[0], opened.Digest, opts.Holder, bind(n))

				res, err := n.ApplyFirstBootSeed(ctx, raw, opts)
				require.NoError(t, err)
				require.False(t, res.Unchanged)

				svc := n.Services()
				reconciler, ok := svc.Tenant.(interface {
					ReconcileProvisioning(ctx context.Context) ([]string, error)
				})
				require.True(t, ok, "%T has no ReconcileProvisioning", svc.Tenant)
				undone, err := reconciler.ReconcileProvisioning(ctx)
				require.NoError(t, err)
				require.Empty(t, undone)

				for _, id := range []string{"acme", "globex"} {
					info, err := svc.Tenant.GetTenant(ctx, id)
					require.NoError(t, err)
					require.Equal(t, tenant.StatusActive, info.Status, "tenant %s", id)
				}
				acmeCtx := tenant.WithTenantID(ctx, "acme")
				alice, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
				require.NoError(t, err)
				require.NotEmpty(t, alice.CertBindings, "the first admin has no certificate to authenticate with")
				byCert, ok := svc.User.(interface {
					UserByCertThumbprint(ctx context.Context, thumbprint string) (*user.User, error)
				})
				require.True(t, ok, "%T has no UserByCertThumbprint", svc.User)
				got, err := byCert.UserByCertThumbprint(acmeCtx, alice.CertBindings[0].Thumbprint)
				require.NoError(t, err)
				require.Equal(t, alice.ID, got.ID)

				res, err = n.ApplyFirstBootSeed(ctx, raw, opts)
				require.NoError(t, err)
				require.True(t, res.Unchanged)
			})
		}
	}
}

// putSeedClaim leaves a claim a crashed run holds, with items journalled
// intended.
func putSeedClaim(ctx context.Context, t *testing.T, n *Node, digest, holder string, items ...seed.Item) {
	t.Helper()
	journal := make([]map[string]any, 0, len(items))
	for _, item := range items {
		journal = append(journal, map[string]any{"item": item, "status": "intended"})
	}
	claim, err := json.Marshal(map[string]any{"digest": digest, "state": "applying", "holder": holder, "journal": journal})
	require.NoError(t, err)
	stored, err := newSeedLedger(n.Services().KV).PutIfAbsent(ctx, seed.LedgerKey, claim)
	require.NoError(t, err)
	require.True(t, stored)
}

// acmeSeedItems is every item nodeSeedDoc declares for acme.
func acmeSeedItems() []seed.Item {
	return []seed.Item{
		{Kind: seed.KindTenant, Tenant: "acme"},
		{Kind: seed.KindRole, Tenant: "acme", Name: "reporting"},
		{Kind: seed.KindAssignment, Tenant: "acme", Name: "alice", Role: "reporting"},
		{Kind: seed.KindDatabase, Tenant: "acme", Name: "orders"},
	}
}

// createAcme creates everything acmeSeedItems names, acme under owner.
func createAcme(ctx context.Context, t *testing.T, n *Node, owner string, admin seed.FirstAdmin) {
	t.Helper()
	svc := n.Services()
	_, err := svc.TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
		CreateOwner: owner, ID: "acme", Name: "Other", AdminUsername: "alice",
		AdminCertPEM: []byte(admin.CertPEM), TrustAnchorsPEM: []byte(admin.TrustAnchorsPEM),
	})
	require.NoError(t, err)
	acmeCtx := tenant.WithTenantID(ctx, "acme")
	reporting, err := svc.Role.CreateRole(acmeCtx, &role.CreateRoleRequest{
		Name: "reporting", TenantID: "acme", Permissions: []permission.Permission{"databases:read", "audit:read"},
	})
	require.NoError(t, err)
	alice, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
	require.NoError(t, err)
	_, err = svc.User.UpdateUser(acmeCtx, &user.UpdateUserRequest{ID: alice.ID, RoleIDs: append(slices.Clone(alice.RoleIDs), reporting.ID)})
	require.NoError(t, err)
	_, err = svc.Database.CreateForTenant(acmeCtx, database.DatabaseConfig{TenantID: "acme", Name: "orders"})
	require.NoError(t, err)
}

// A resumed claim whose journal names a role, an assignment and a database of
// a tenant the seed does not own removes none of them: another caller's
// tenant and one an earlier release created without a mark stay as they were.
func TestNode_ApplyFirstBootSeed_RollbackLeavesAnotherTenantsItems(t *testing.T) {
	for _, mode := range seedTestNodes() {
		for name, owner := range map[string]string{
			"another caller's": "firstboot-seed/other",
			"without a mark":   "",
		} {
			t.Run(mode.name+"/"+name, func(t *testing.T) {
				t.Parallel()
				ctx := context.Background()
				n := mode.boot(ctx, t)
				t.Cleanup(func() { _ = n.Close() })
				s := newSeedSigner(t)
				doc := nodeSeedDoc(t)
				raw := s.seal(t, doc)
				opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "node-1"}
				opened, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
				require.NoError(t, err)
				putSeedClaim(ctx, t, n, opened.Digest, opts.Holder, acmeSeedItems()...)
				createAcme(ctx, t, n, owner, doc.Tenants[0].FirstAdmin)

				svc := n.Services()
				acmeCtx := tenant.WithTenantID(ctx, "acme")
				recordBefore, err := svc.KV.Get(ctx, "__sys:tenants/acme")
				require.NoError(t, err)
				roleBefore, err := svc.Role.GetRoleByName(acmeCtx, "acme", "reporting")
				require.NoError(t, err)
				adminBefore, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
				require.NoError(t, err)
				require.Contains(t, adminBefore.RoleIDs, roleBefore.ID)

				_, err = n.ApplyFirstBootSeed(ctx, raw, opts)
				var applyErr *seed.ApplyError
				require.ErrorAs(t, err, &applyErr)
				require.True(t, applyErr.RolledBack, "rollback incomplete: %v", applyErr)

				recordAfter, err := svc.KV.Get(ctx, "__sys:tenants/acme")
				require.NoError(t, err)
				require.Equal(t, string(recordBefore), string(recordAfter))
				roleAfter, err := svc.Role.GetRoleByName(acmeCtx, "acme", "reporting")
				require.NoError(t, err)
				require.Equal(t, roleBefore, roleAfter)
				adminAfter, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
				require.NoError(t, err)
				require.Equal(t, adminBefore, adminAfter)
				_, err = svc.Database.GetForTenant(acmeCtx, "orders")
				require.NoError(t, err)
				requireNoSeedWrite(ctx, t, n, "globex")
			})
		}
	}
}

// The seed's own half-made tenant, with the same items in the journal, is
// still rolled back completely when the resume fails.
func TestNode_ApplyFirstBootSeed_RollbackRemovesItsOwnHalfMadeTenant(t *testing.T) {
	for _, mode := range seedTestNodes() {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			n := mode.boot(ctx, t)
			t.Cleanup(func() { _ = n.Close() })
			s := newSeedSigner(t)
			doc := nodeSeedDoc(t)
			doc.Tenants[1].Databases = []seed.Database{{Name: "bad/name"}}
			raw := s.seal(t, doc)
			opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "node-1"}
			opened, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
			require.NoError(t, err)
			putSeedClaim(ctx, t, n, opened.Digest, opts.Holder, acmeSeedItems()...)
			createAcme(ctx, t, n, "firstboot-seed/"+opened.Digest, doc.Tenants[0].FirstAdmin)
			rewriteTenantRecord(ctx, t, n, "acme")

			_, err = n.ApplyFirstBootSeed(ctx, raw, opts)
			var applyErr *seed.ApplyError
			require.ErrorAs(t, err, &applyErr)
			require.True(t, applyErr.RolledBack, "rollback incomplete: %v", applyErr)
			require.Contains(t, applyErr.Step, "globex", "the resume failed before it finished acme: %v", applyErr)

			requireNoSeedWrite(ctx, t, n, "acme", "globex")
			svc := n.Services()
			acmeCtx := tenant.WithTenantID(ctx, "acme")
			// Without the tenant-undo feature the undo retires the id, and
			// every read under it is refused as a deleted tenant's.
			var deleted *tenant.TenantDeletedError
			_, err = svc.Role.GetRoleByName(acmeCtx, "acme", "reporting")
			require.ErrorAs(t, err, &deleted)
			_, err = svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
			require.Error(t, err)
			_, err = svc.Database.GetForTenant(acmeCtx, "orders")
			require.Error(t, err)
		})
	}
}

// A tenant another caller created after the seed journalled its own as
// intended is refused and left exactly as it was, even when its admin has the
// seed's name.
func TestNode_ApplyFirstBootSeed_ResumeLeavesAnotherCallersTenant(t *testing.T) {
	for _, mode := range seedTestNodes() {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			n := mode.boot(ctx, t)
			t.Cleanup(func() { _ = n.Close() })
			s := newSeedSigner(t)
			raw := s.seal(t, nodeSeedDoc(t))
			opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "node-1"}
			opened, err := seed.Open(ctx, raw, opts.Verifier, opts.Policy)
			require.NoError(t, err)
			svc := n.Services()
			claim, err := json.Marshal(map[string]any{
				"digest": opened.Digest, "state": "applying", "holder": opts.Holder,
				"journal": []map[string]any{{"item": seed.Item{Kind: seed.KindTenant, Tenant: "acme"}, "status": "intended"}},
			})
			require.NoError(t, err)
			stored, err := newSeedLedger(svc.KV).PutIfAbsent(ctx, seed.LedgerKey, claim)
			require.NoError(t, err)
			require.True(t, stored)
			_, csrPEM, err := certtest.NewCSR("alice")
			require.NoError(t, err)
			_, err = svc.TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
				ID: "acme", Name: "Other", AdminUsername: "alice", AdminCSRPEM: csrPEM,
			})
			require.NoError(t, err)
			acmeCtx := tenant.WithTenantID(ctx, "acme")
			tenantBefore, err := svc.Tenant.GetTenant(ctx, "acme")
			require.NoError(t, err)
			adminBefore, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
			require.NoError(t, err)

			_, err = n.ApplyFirstBootSeed(ctx, raw, opts)
			var applyErr *seed.ApplyError
			require.ErrorAs(t, err, &applyErr)
			require.True(t, applyErr.RolledBack, "rollback incomplete: %v", applyErr)

			tenantAfter, err := svc.Tenant.GetTenant(ctx, "acme")
			require.NoError(t, err)
			require.Equal(t, tenantBefore, tenantAfter)
			adminAfter, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
			require.NoError(t, err)
			require.Equal(t, adminBefore, adminAfter)
			requireNoSeedWrite(ctx, t, n, "globex")
		})
	}
}
