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

package protection_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/protection"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

const (
	nodeID      = "node-a"
	acme        = "acme"
	passphrase  = "correct horse battery staple"
	kmsStrategy = seal.StrategyID("test-kms")
	kmsKeyRef   = "kms://owner-key"
)

// memKV is an in-memory barrierinit.KV. err, when set, fails every read.
type memKV struct {
	mu  sync.Mutex
	m   map[string][]byte
	err error
}

func (k *memKV) Get(_ context.Context, key string) ([]byte, bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return nil, false, k.err
	}
	v, ok := k.m[key]
	return bytes.Clone(v), ok, nil
}

func (k *memKV) PutIf(_ context.Context, key string, expected, value []byte) (bool, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if !bytes.Equal(k.m[key], expected) {
		return false, nil
	}
	k.m[key] = bytes.Clone(value)
	return true, nil
}

func (k *memKV) Scan(_ context.Context, prefix string) (map[string][]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.err != nil {
		return nil, k.err
	}
	out := map[string][]byte{}
	for key, v := range k.m {
		if strings.HasPrefix(key, prefix) {
			out[key] = bytes.Clone(v)
		}
	}
	return out, nil
}

func (k *memKV) fail(err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.err = err
}

func (k *memKV) clear() {
	k.mu.Lock()
	defer k.mu.Unlock()
	clear(k.m)
}

// initBook is a real barrierinit.Claimer as the tenant service sees it, the
// adapter the server wires.
type initBook struct{ *barrierinit.Claimer }

var _ tenant.BarrierInitBook = initBook{}

func (b initBook) TenantInit(ctx context.Context, tenantID string) (tenant.BarrierInitTerms, bool, error) {
	s, err := b.Claimer.TenantInit(ctx, tenantID)
	var none *barrierinit.NoInitStatementError
	switch {
	case errors.As(err, &none):
		return tenant.BarrierInitTerms{}, false, nil
	case err != nil:
		return tenant.BarrierInitTerms{}, false, err
	}
	return tenant.BarrierInitTerms{StrategyID: s.StrategyID, KeyRef: s.KeyRef, Epoch: s.Epoch}, true, nil
}

// fixture is a node: real barriers, the tenant service over them, and the
// book of signed init statements.
type fixture struct {
	node     *seal.StorageBarrier
	store    seal.StorageBackend
	registry *seal.BarrierRegistry
	tenants  *tenant.TenantService
	provider *sealtest.KeyProvider
	kv       *memKV
	pins     *barrierinit.Pins
	book     initBook
	reporter *protection.Reporter
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		node:     sealtest.UnsealedBarrier(t),
		store:    seal.NewMemoryBackend(),
		provider: sealtest.NewKeyProvider(),
		kv:       &memKV{m: map[string][]byte{}},
	}
	f.registry, _, _ = sealtest.PooledRegistry(t, f.node)
	f.pins = barrierinit.NewPins(f.kv)
	f.book = initBook{barrierinit.NewClaimer(barrierinit.NewBook(f.kv, func() error { return nil }), f.pins.Anchors)}
	f.start(t)
	return f
}

// start gives the node a new tenant service over what it has stored, as a
// process start does, and a reporter over that service.
func (f *fixture) start(t *testing.T) {
	t.Helper()
	var err error
	f.tenants, err = tenant.NewTenantService(f.store, f.registry, slog.New(slog.DiscardHandler),
		tenant.WithNodeID(nodeID), tenant.WithBarrierKeyProvider(f.provider), tenant.WithBarrierInitBook(f.book))
	require.NoError(t, err)
	f.reporter = &protection.Reporter{NodeID: nodeID, Tenants: f.tenants, InitBook: f.book, NodeBarrier: f.node}
}

func (f *fixture) create(t *testing.T, isolation tenant.IsolationType) context.Context {
	t.Helper()
	_, err := f.tenants.CreateTenant(t.Context(), acme, acme, isolation, tenanttest.FirstAdmin())
	require.NoError(t, err)
	return tenant.WithTenantID(t.Context(), acme)
}

// createKeyed creates tenant acme and initializes its barrier under strategy
// and keyRef, with a statement its pinned first admin signs.
func (f *fixture) createKeyed(t *testing.T, strategy seal.StrategyID, creds []byte, keyRef string) context.Context {
	t.Helper()
	ctx := f.create(t, tenant.IsolationBarrier)
	_, err := f.tenants.UpdateEntitlements(t.Context(), acme, &quota.Entitlements{
		AllowedBarrierModes: []string{string(kmsStrategy), string(seal.StrategyNone), string(seal.StrategyPassphrase)},
	})
	require.NoError(t, err)

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	thumbprint, err := user.PublicKeySPKIThumbprint(key.Public())
	require.NoError(t, err)
	require.NoError(t, f.pins.PinFirstAdmin(ctx, clusterseal.TenantBarrier(acme), thumbprint))
	statement, err := barrierinit.Sign(key, barrierinit.NewTenantInit(acme, string(strategy), keyRef, time.Now()))
	require.NoError(t, err)
	raw, err := statement.Marshal()
	require.NoError(t, err)

	_, err = f.tenants.TenantBarrierInitWithStrategy(ctx, acme, creds, 0, 0, strategy, nil,
		tenant.WithInitStatement(raw), tenant.WithBarrierKeyRef(keyRef))
	require.NoError(t, err)
	return ctx
}

// report is acme's report, whose subject and node are always the same.
func (f *fixture) report(ctx context.Context, t *testing.T) protection.BarrierProtection {
	t.Helper()
	got, err := f.reporter.TenantStore(ctx, acme)
	require.NoError(t, err)
	require.Equal(t, &protection.Report{
		Subject: protection.Subject{Tenant: acme}, NodeID: nodeID, Barrier: got.Barrier,
	}, got, "the report states only the subject, the node and the barrier")
	return got.Barrier
}

// TestReporter_TenantStore_DedicatedReportsTenantBarrier: a tenant with a
// barrier of its own is reported under that barrier, for every isolation type
// that has one, and with the barrier's strategy and custody once it has a key.
func TestReporter_TenantStore_DedicatedReportsTenantBarrier(t *testing.T) {
	for _, isolation := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(isolation)+" before init", func(t *testing.T) {
			f := newFixture(t)
			f.reporter.Tenants = isolated{f.tenants, isolation}
			ctx := f.create(t, tenant.IsolationBarrier)
			require.Equal(t, protection.BarrierProtection{Scope: "tenant/acme"}, f.report(ctx, t),
				"a barrier with no key has no strategy and no custody")
		})
	}
	t.Run("passphrase", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, seal.StrategyPassphrase, []byte(passphrase), "")
		require.Equal(t, protection.BarrierProtection{
			Scope: "tenant/acme", Strategy: seal.StrategyPassphrase, Custody: "owner",
		}, f.report(ctx, t))
	})
	t.Run("none", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, seal.StrategyNone, nil, "")
		require.Equal(t, protection.BarrierProtection{
			Scope: "tenant/acme", Strategy: seal.StrategyNone, Custody: "none",
		}, f.report(ctx, t))
	})
}

// isolated is a tenant service whose tenants all have one isolation type: the
// volume and raft types need a volume pool the barrier fixture has no use for.
type isolated struct {
	*tenant.TenantService
	isolation tenant.IsolationType
}

func (s isolated) GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error) {
	info, err := s.TenantService.GetTenant(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	out := *info
	out.IsolationType = s.isolation
	return &out, nil
}

// TestReporter_TenantStore_PrefixReportsNodeBarrier: a tenant without a
// barrier of its own is guarded by the node barrier, and the report says so.
// The fixture's node barrier is sealed under a passphrase: its owner, the
// node's operator, holds the key.
func TestReporter_TenantStore_PrefixReportsNodeBarrier(t *testing.T) {
	f := newFixture(t)
	ctx := f.create(t, tenant.IsolationPrefix)
	require.Equal(t, protection.BarrierProtection{
		Scope: "node", Strategy: seal.StrategyPassphrase, Custody: "owner",
	}, f.report(ctx, t))
}

// unreadableBarrier is a node barrier whose status cannot be read.
type unreadableBarrier struct{ err error }

func (b unreadableBarrier) Status() (*seal.BarrierStatus, error) { return nil, b.err }

// TestReporter_TenantStore_NodeBarrierStatusUnread: a node barrier whose
// status cannot be read gives the caller that error and no report.
func TestReporter_TenantStore_NodeBarrierStatusUnread(t *testing.T) {
	f := newFixture(t)
	ctx := f.create(t, tenant.IsolationPrefix)
	down := errors.New("node store down")
	f.reporter.NodeBarrier = unreadableBarrier{err: down}
	got, err := f.reporter.TenantStore(ctx, acme)
	require.Nil(t, got)
	require.ErrorIs(t, err, down)
}

// TestReporter_TenantStore_KeyRefFromInitBook: the key reference is the one
// the owner signed in the init statement, with the custody the provider that
// released the key declared. When the book cannot confirm it, the report is
// an error, never a report without the reference.
func TestReporter_TenantStore_KeyRefFromInitBook(t *testing.T) {
	want := protection.BarrierProtection{Scope: "tenant/acme", Strategy: kmsStrategy, KeyRef: kmsKeyRef, Custody: "owner"}

	t.Run("released", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		require.Equal(t, want, f.report(ctx, t))
	})
	t.Run("custody is the provider's", func(t *testing.T) {
		f := newFixture(t)
		f.provider.SetCustody(seal.CustodyPlatform)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		require.Equal(t, "platform", f.report(ctx, t).Custody)
	})
	t.Run("statement gone", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		f.kv.clear()
		got, err := f.reporter.TenantStore(ctx, acme)
		require.Nil(t, got)
		var barrierErr *tenant.BarrierError
		require.ErrorAs(t, err, &barrierErr)
		require.Equal(t, acme, barrierErr.TenantID)
		require.ErrorContains(t, err, "does not confirm the key reference")
	})
	t.Run("book unreadable", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		down := errors.New("system store down")
		f.kv.fail(down)
		got, err := f.reporter.TenantStore(ctx, acme)
		require.Nil(t, got)
		require.ErrorIs(t, err, down)
		var barrierErr *tenant.BarrierError
		require.ErrorAs(t, err, &barrierErr)
		require.Equal(t, "init statement", barrierErr.Op)
	})
}

// TestReporter_TenantStore_SealedBarrierStillReports: sealing a barrier does
// not change how it is protected, so the report stays the same; after a
// restart, before a provider released the key, only the custody is unknown.
func TestReporter_TenantStore_SealedBarrierStillReports(t *testing.T) {
	t.Run("tenant barrier", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		open := f.report(ctx, t)
		require.NoError(t, f.tenants.TenantBarrierSeal(ctx, acme))
		st, err := f.tenants.TenantBarrierStatus(ctx, acme)
		require.NoError(t, err)
		require.True(t, st.Sealed)
		require.Equal(t, open, f.report(ctx, t))
	})
	t.Run("node barrier", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.create(t, tenant.IsolationPrefix)
		open := f.report(ctx, t)
		require.NoError(t, f.node.Seal())
		st, err := f.node.Status()
		require.NoError(t, err)
		require.True(t, st.Sealed)
		got, err := f.reporter.TenantStore(ctx, acme)
		require.NoError(t, err)
		require.Equal(t, open, got.Barrier)
	})
	t.Run("not opened since the restart", func(t *testing.T) {
		f := newFixture(t)
		ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
		require.NoError(t, f.registry.ReleaseTenant(ctx, acme))
		f.start(t)
		require.Equal(t, protection.BarrierProtection{Scope: "tenant/acme", Strategy: kmsStrategy, KeyRef: kmsKeyRef}, f.report(ctx, t))
	})
	for _, tc := range []struct {
		name     string
		withhold func(*sealtest.KeyProvider)
		want     error
	}{
		{"refused since the restart", func(p *sealtest.KeyProvider) { p.Refuse("revoked") }, seal.ErrBarrierKeyRefused},
		{"unavailable since the restart", (*sealtest.KeyProvider).TakeDown, seal.ErrBarrierKeyUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			ctx := f.createKeyed(t, kmsStrategy, nil, kmsKeyRef)
			require.NoError(t, f.registry.ReleaseTenant(ctx, acme))
			var system []seal.SealingStrategy
			for _, s := range f.node.Strategies() {
				system = append(system, s)
			}
			_, err := f.registry.RegisterTenantPooledWithStrategy(ctx, acme, system...)
			require.NoError(t, err)
			f.start(t)
			tc.withhold(f.provider)
			require.ErrorIs(t, f.tenants.TenantBarrierUnseal(ctx, acme, []byte("unused")), tc.want)
			st, err := f.tenants.TenantBarrierStatus(ctx, acme)
			require.NoError(t, err)
			require.NotNil(t, st.KeyProvider, "the provider was asked")
			require.Equal(t, protection.BarrierProtection{Scope: "tenant/acme", Strategy: kmsStrategy, KeyRef: kmsKeyRef}, f.report(ctx, t))
		})
	}
}

// TestReporter_TenantStore_Refusals: a tenant that does not exist has no
// report, and neither has a tenant whose barrier the caller's scope excludes.
func TestReporter_TenantStore_Refusals(t *testing.T) {
	f := newFixture(t)
	ctx := f.create(t, tenant.IsolationBarrier)

	got, err := f.reporter.TenantStore(ctx, "nobody")
	require.Nil(t, got)
	require.ErrorIs(t, err, tenant.ErrTenantNotFound)

	got, err = f.reporter.TenantStore(tenant.WithTenantID(t.Context(), "other"), acme)
	require.Nil(t, got)
	var scopeErr *tenant.TenantScopeError
	require.ErrorAs(t, err, &scopeErr)
	require.Equal(t, "other", scopeErr.CallerTenantID)
	require.Equal(t, acme, scopeErr.TargetTenantID)
}
