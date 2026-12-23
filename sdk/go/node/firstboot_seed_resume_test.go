package node

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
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
