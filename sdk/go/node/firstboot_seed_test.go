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

package node

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot/seed"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const seedTestScheme = "ed25519"

var seedTestPolicy = seed.Policy{Schemes: []string{seedTestScheme}}

// seedSigner signs seeds with an ed25519 key generated at runtime and
// verifies them through the injected seam, as go-xkms does (seed-signing).
type seedSigner struct {
	priv ed25519.PrivateKey
	pub  ed25519.PublicKey
}

func newSeedSigner(t *testing.T) *seedSigner {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return &seedSigner{priv: priv, pub: pub}
}

func (s *seedSigner) verifier() seed.Verifier {
	return seed.VerifierFunc(func(_ context.Context, scheme string, pae []byte, sigs []seed.Signature) error {
		if scheme != seedTestScheme {
			return errors.New("unsupported scheme " + scheme)
		}
		for _, sig := range sigs {
			if ed25519.Verify(s.pub, pae, sig.Sig) {
				return nil
			}
		}
		return errors.New("no valid signature")
	})
}

func (s *seedSigner) seal(t *testing.T, doc seed.Document) []byte {
	t.Helper()
	payload, err := json.Marshal(doc)
	require.NoError(t, err)
	raw, err := seed.Seal(payload, seed.Signature{KeyID: "seed-key", Sig: ed25519.Sign(s.priv, seed.PAE(seed.PayloadType, payload))})
	require.NoError(t, err)
	return raw
}

// nodeSeedDoc is a seed of two tenants: acme, whose first Admin presents a
// certificate under acme's own CA, with a role, its assignment and a
// database; and globex, whose first Admin presents a CSR, with a database.
func nodeSeedDoc(t *testing.T) seed.Document {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir(), qrdbdharness.WithCACommonName("acme-ca"))
	require.NoError(t, err)
	alice, err := ca.Issue(t.TempDir(), qrdbdharness.WithSubject("alice", "acme"))
	require.NoError(t, err)
	_, csrPEM, err := certtest.NewCSR("bob")
	require.NoError(t, err)
	return seed.Document{
		Version:         seed.DocumentVersion,
		SignatureScheme: seedTestScheme,
		Tenants: []seed.Tenant{
			{
				ID:          "acme",
				DisplayName: "Acme",
				FirstAdmin:  seed.FirstAdmin{Username: "alice", CertPEM: string(alice.CertPEM), TrustAnchorsPEM: string(ca.CertPEM)},
				Roles:       []seed.Role{{Name: "reporting", Permissions: []string{"databases:read", "audit:read"}}},
				Assignments: []seed.Assignment{{Username: "alice", Role: "reporting"}},
				Databases:   []seed.Database{{Name: "orders"}},
			},
			{
				ID:         "globex",
				FirstAdmin: seed.FirstAdmin{Username: "bob", CSRPEM: string(csrPEM)},
				Databases:  []seed.Database{{Name: "ledger"}},
			},
		},
	}
}

func seedTestNodes() []struct {
	name string
	boot func(ctx context.Context, t *testing.T) *Node
} {
	return []struct {
		name string
		boot func(ctx context.Context, t *testing.T) *Node
	}{
		{"standalone", func(ctx context.Context, t *testing.T) *Node {
			// Auth stays on, as on the raft node: a FIPS-140 build sets the
			// strict isolation floor at boot, and an auth-disabled node then
			// serves no tenant but the system tenant
			// (tenant.StrictIsolationAuthDisabledError).
			cfg := newTenantIsolationConfig(t)
			cfg.Auth.Enabled = qrdbconfig.BoolPtr(true)
			n, err := NewStandaloneNode(ctx, cfg, nil,
				WithTenantIsolation(),
				WithDefaultTenantEntitlements(volumeEntitlements()),
			)
			require.NoError(t, err)
			return n
		}},
		{"raft", func(ctx context.Context, t *testing.T) *Node {
			n, err := NewClusteredNode(ctx, newRaftIsolationConfig(t), raftMembers(), nil,
				WithTenantIsolation(),
				WithDefaultTenantEntitlements(raftEntitlements()),
				WithNoSyncWrites(),
			)
			require.NoError(t, err)
			return n
		}},
	}
}

func requireNoSeedWrite(ctx context.Context, t *testing.T, n *Node, tenants ...string) {
	t.Helper()
	svc := n.Services()
	_, err := PendingAdminCertStore(svc.KV).Get(ctx, seed.LedgerKey)
	require.Error(t, err, "the seed claim was written")
	for _, id := range tenants {
		_, err := svc.Tenant.GetTenant(ctx, id)
		require.ErrorIs(t, err, tenant.ErrTenantNotFound, "tenant %s was written", id)
	}
}

// A node applies a signed first-boot seed exactly once, all or nothing, and
// refuses an unverifiable, unverified or different seed with a typed error
// and no write, on a standalone node and on a raft node alike.
func TestNode_ApplyFirstBootSeed(t *testing.T) {
	for _, mode := range seedTestNodes() {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			n := mode.boot(ctx, t)
			t.Cleanup(func() { _ = n.Close() })
			s := newSeedSigner(t)
			doc := nodeSeedDoc(t)
			raw := s.seal(t, doc)
			opts := SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "seed-test-" + mode.name}

			// Refusals before anything is written.
			_, err := n.ApplyFirstBootSeed(ctx, raw, SeedOptions{Policy: seedTestPolicy})
			var noVerifier *seed.NoVerifierError
			require.ErrorAs(t, err, &noVerifier)

			_, err = n.ApplyFirstBootSeed(ctx, newSeedSigner(t).seal(t, doc), opts)
			var verification *seed.VerificationError
			require.ErrorAs(t, err, &verification)

			_, err = n.ApplyFirstBootSeed(ctx, raw, SeedOptions{Verifier: s.verifier(), Policy: seed.Policy{Schemes: []string{"ml-dsa-65"}}})
			var refused *seed.SchemeRefusedError
			require.ErrorAs(t, err, &refused)
			requireNoSeedWrite(ctx, t, n, "acme", "globex")

			// A raft node has no default holder: every replica would claim
			// under the same name, so the caller must name a unique one.
			if mode.name == "raft" {
				_, err = n.ApplyFirstBootSeed(ctx, raw, SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy})
				require.ErrorIs(t, err, errSeedHolderRequired)
				requireNoSeedWrite(ctx, t, n, "acme", "globex")
			}

			// All or nothing: a seed whose last database the node refuses
			// leaves neither tenant nor the claim behind.
			bad := nodeSeedDoc(t)
			bad.Tenants[1].Databases = []seed.Database{{Name: "bad/name"}}
			_, err = n.ApplyFirstBootSeed(ctx, s.seal(t, bad), opts)
			var applyErr *seed.ApplyError
			require.ErrorAs(t, err, &applyErr)
			require.True(t, applyErr.RolledBack, "rollback incomplete: %v", applyErr)
			requireNoSeedWrite(ctx, t, n, "acme", "globex")

			// The seed applies.
			res, err := n.ApplyFirstBootSeed(ctx, raw, opts)
			require.NoError(t, err)
			require.False(t, res.Unchanged)
			require.NotEmpty(t, res.IssuedCertPEM["globex"], "no certificate issued for globex's CSR")
			require.Empty(t, res.IssuedCertPEM["acme"])

			svc := n.Services()
			for _, id := range []string{"acme", "globex"} {
				_, err := svc.Tenant.GetTenant(ctx, id)
				require.NoError(t, err, "tenant %s", id)
			}
			acmeCtx := tenant.WithTenantID(ctx, "acme")
			reporting, err := svc.Role.GetRoleByName(acmeCtx, "acme", "reporting")
			require.NoError(t, err)
			alice, err := svc.User.GetUserByUsername(acmeCtx, "acme", "alice")
			require.NoError(t, err)
			require.Contains(t, alice.RoleIDs, reporting.ID)
			_, err = svc.Database.GetForTenant(tenant.WithTenantID(ctx, "acme"), "orders")
			require.NoError(t, err)
			_, err = svc.Database.GetForTenant(tenant.WithTenantID(ctx, "globex"), "ledger")
			require.NoError(t, err)

			// A restart with the same seed changes nothing.
			ledger := PendingAdminCertStore(svc.KV)
			before, err := ledger.Get(ctx, seed.LedgerKey)
			require.NoError(t, err)
			res, err = n.ApplyFirstBootSeed(ctx, raw, opts)
			require.NoError(t, err)
			require.True(t, res.Unchanged)
			after, err := ledger.Get(ctx, seed.LedgerKey)
			require.NoError(t, err)
			require.Equal(t, before, after)

			// A different seed presented to the initialised cluster is
			// refused with no write.
			other := nodeSeedDoc(t)
			other.Tenants = append(other.Tenants, seed.Tenant{ID: "initech", FirstAdmin: other.Tenants[1].FirstAdmin})
			_, err = n.ApplyFirstBootSeed(ctx, s.seal(t, other), opts)
			var mismatch *seed.SeedMismatchError
			require.ErrorAs(t, err, &mismatch)
			_, err = svc.Tenant.GetTenant(ctx, "initech")
			require.ErrorIs(t, err, tenant.ErrTenantNotFound)
			after, err = ledger.Get(ctx, seed.LedgerKey)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

// A cluster initialised without a seed, which already serves a tenant,
// refuses a seed with a typed error and no write, standalone and raft.
func TestNode_ApplyFirstBootSeed_RefusedOnClusterInitialisedWithoutOne(t *testing.T) {
	for _, mode := range seedTestNodes() {
		t.Run(mode.name, func(t *testing.T) {
			ctx := context.Background()
			n := mode.boot(ctx, t)
			t.Cleanup(func() { _ = n.Close() })
			_, csrPEM, err := certtest.NewCSR("carol")
			require.NoError(t, err)
			_, err = n.Services().TenantOnboarding.OnboardTenant(ctx, &service.OnboardTenantRequest{
				ID: "initech", Name: "Initech", AdminUsername: "carol", AdminCSRPEM: csrPEM,
			})
			require.NoError(t, err)

			s := newSeedSigner(t)
			_, err = n.ApplyFirstBootSeed(ctx, s.seal(t, nodeSeedDoc(t)), SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy, Holder: "seed-test-" + mode.name})
			var initialised *seed.ClusterInitialisedError
			require.ErrorAs(t, err, &initialised)
			require.Equal(t, []string{"initech"}, initialised.Tenants)
			requireNoSeedWrite(ctx, t, n, "acme", "globex")
		})
	}
}

// A sealed node refuses a seed with *SeedNotReadyError before any write.
func TestNode_ApplyFirstBootSeed_RefusedOnASealedNode(t *testing.T) {
	ctx := context.Background()
	cfg := sealedStandaloneConfig(t, t.TempDir())
	first, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("seed-sealed")))
	require.NoError(t, err)
	require.NoError(t, first.Close())
	n, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.True(t, n.IsSealed(), "second boot must return a sealed node")

	s := newSeedSigner(t)
	_, err = n.ApplyFirstBootSeed(ctx, s.seal(t, nodeSeedDoc(t)), SeedOptions{Verifier: s.verifier(), Policy: seedTestPolicy})
	var notReady *SeedNotReadyError
	require.ErrorAs(t, err, &notReady)
	require.Contains(t, notReady.Reason, "sealed")
}
