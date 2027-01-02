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

package service

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal/clustersealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// testLogger returns a quiet logger for unit tests.
func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
}

// ---------------------------------------------------------------------------
// Barrier construction helpers
// ---------------------------------------------------------------------------

// newTestSoftwareBarrier creates a StorageBarrier backed by in-memory storage
// with a SoftwareStrategy. Suitable for testing credential-based init/unseal.
func newTestSoftwareBarrier(t *testing.T) (*seal.StorageBarrier, seal.SealingStrategy) {
	t.Helper()
	backend := seal.NewMemoryBackend()
	sw := cheapSoftwareStrategy(t, "test-master-key-32bytes!abcdefgh")
	config := seal.BarrierConfig{
		RootKeyPath:     "root-key",
		PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase},
	}
	barrier, err := seal.NewStorageBarrier(testLogger(), backend, config, sw)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = barrier.Close() })
	return barrier, sw
}

// initAndUnsealSoftwareBarrier initializes and returns an unsealed
// software-backed barrier service with its secret.
// initAndUnsealSoftwareBarrier returns a BarrierServicer over an already
// initialized, unsealed software barrier. BarrierInitialize itself is
// refused now (go-qrdb#548: the system barrier is brought up by `qrdb
// init`, not this service), so this initializes the underlying
// seal.StorageBarrier directly -- the same thing ceremony.Initialize does
// server-side -- rather than through the service method under test.
func initAndUnsealSoftwareBarrier(t *testing.T) BarrierServicer {
	t.Helper()
	barrier, _ := newTestSoftwareBarrier(t)
	ctx := context.Background()
	if err := barrier.Initialize(ctx, seal.MustCredentials(context.Background(), []byte("my-secret"))); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}
	return NewBarrierService(barrier)
}

// ---------------------------------------------------------------------------
// INV-1: ShamirInitInfo and RecoveryKeysInfo must not carry raw share fields
// ---------------------------------------------------------------------------

// TestShamirInitInfo_NoSharesField asserts that ShamirInitInfo has no field
// named "Shares". If it does, raw share material could escape in wire responses
// violating the per-SO claim-only distribution invariant.
func TestShamirInitInfo_NoSharesField(t *testing.T) {
	rt := reflect.TypeOf(ShamirInitInfo{})
	if _, ok := rt.FieldByName("Shares"); ok {
		t.Errorf("ShamirInitInfo must not have a Shares field (INV-1: shares must only reach SOs via ClaimShare)")
	}
}

// TestRecoveryKeysInfo_NoKeysField asserts that RecoveryKeysInfo has no field
// named "Keys". If it does, raw recovery share material could escape in wire
// responses violating the per-SO claim-only distribution invariant.
func TestRecoveryKeysInfo_NoKeysField(t *testing.T) {
	rt := reflect.TypeOf(RecoveryKeysInfo{})
	if _, ok := rt.FieldByName("Keys"); ok {
		t.Errorf("RecoveryKeysInfo must not have a Keys field (INV-1: recovery shares must only reach SOs via ClaimShare)")
	}
}

// ---------------------------------------------------------------------------
// Lifecycle Tests
// ---------------------------------------------------------------------------

// TestBarrierService_BarrierInitialize_Refused covers the go-qrdb#548
// refusal: the system barrier is brought up by `qrdb init`, not this
// service method, so it always refuses with *SystemBarrierInitRefusedError
// and never touches the barrier.
// TestBarrierService_BarrierInitialize_RefusedWithCeremony pins the
// go-qrdb#548 refusal to the shape that actually has a ceremony to merge
// into: a BarrierService built via NewBarrierServiceWithCeremony, exactly
// as qrdbd's own system barrier always is.
func TestBarrierService_BarrierInitialize_RefusedWithCeremony(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, testLogger())
	if err != nil {
		t.Fatalf("ceremony.NewCeremonyService: %v", err)
	}
	core.SetTrustDomain(ceremonyTrustDomain)
	svc := NewBarrierServiceWithCeremony(barrier, core)
	ctx := context.Background()

	initErr := svc.BarrierInitialize(ctx, []byte("my-secret"))
	var refused *SystemBarrierInitRefusedError
	if !errors.As(initErr, &refused) {
		t.Fatalf("BarrierInitialize = %v, want *SystemBarrierInitRefusedError", initErr)
	}
	if !barrier.IsSealed() {
		t.Error("a refused BarrierInitialize must not have touched the barrier")
	}
}

// TestBarrierService_BarrierInitialize_DelegatesWithoutCeremony covers the
// other half: a BarrierService built via the plain NewBarrierService (no
// ceremony -- the shape the embedded SDK's library-level barrier uses, with
// no multi-tenant RBAC or first-boot admin binding to merge qrdb init's
// bring-up into) still initializes the barrier directly, exactly as before
// go-qrdb#548.
func TestBarrierService_BarrierInitialize_DelegatesWithoutCeremony(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	svc := NewBarrierService(barrier)
	ctx := context.Background()

	if err := svc.BarrierInitialize(ctx, []byte("my-secret")); err != nil {
		t.Fatalf("BarrierInitialize: %v", err)
	}
	if barrier.IsSealed() {
		t.Error("BarrierInitialize without a ceremony must unseal the barrier")
	}
}

// TestBarrierService_BarrierInitializeShamir_RefusedWithCeremony is
// BarrierInitialize's refusal (go-qrdb#548), extended to the Shamir path
// (go-qrdb#560 review item 8): BarrierInitializeShamir had no ceremony
// check at all, so an operator could call `barrier init-shamir` directly
// against qrdbd's own system barrier -- always ceremony-backed -- bringing
// it up OUTSIDE the sealed window `qrdb init` runs in, with no admin
// credential ever issued. It must refuse the same way BarrierInitialize
// does, naming the same replacement.
func TestBarrierService_BarrierInitializeShamir_RefusedWithCeremony(t *testing.T) {
	barrier := shamirTestBarrier(t, seal.NewMemoryBackend(), 2, 3)
	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, testLogger())
	if err != nil {
		t.Fatalf("ceremony.NewCeremonyService: %v", err)
	}
	core.SetTrustDomain(ceremonyTrustDomain)
	svc := NewBarrierServiceWithCeremony(barrier, core)
	ctx := context.Background()

	_, initErr := svc.BarrierInitializeShamir(ctx, 2, 3, seal.FactorPolicyDesignated)
	var refused *SystemBarrierInitRefusedError
	if !errors.As(initErr, &refused) {
		t.Fatalf("BarrierInitializeShamir = %v, want *SystemBarrierInitRefusedError", initErr)
	}
	if !barrier.IsSealed() {
		t.Error("a refused BarrierInitializeShamir must not have touched the barrier")
	}
}

// TestBarrierService_BarrierInitializeShamir_DelegatesWithoutCeremony is
// BarrierInitialize's other half (go-qrdb#548) extended to the Shamir
// path: a BarrierService with no ceremony to merge into is NEVER refused
// by the ceremony check this fix adds -- it reaches the underlying
// barrier unchanged, exactly as before this fix, and fails (if it does)
// only for a reason unrelated to it, such as Shamir custody's own
// distributor wiring, which is this path's existing, separate
// responsibility and out of scope here.
func TestBarrierService_BarrierInitializeShamir_DelegatesWithoutCeremony(t *testing.T) {
	barrier := shamirTestBarrier(t, seal.NewMemoryBackend(), 2, 3)
	svc := NewBarrierService(barrier)
	ctx := context.Background()

	_, err := svc.BarrierInitializeShamir(ctx, 2, 3, seal.FactorPolicyDesignated)
	var refused *SystemBarrierInitRefusedError
	if errors.As(err, &refused) {
		t.Fatalf("BarrierInitializeShamir without a ceremony = %v, must never be the ceremony refusal", err)
	}
}

func TestBarrierService_BarrierUnseal(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	if err := barrier.Initialize(context.Background(), seal.MustCredentials(context.Background(), []byte("my-secret"))); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}
	svc := NewBarrierService(barrier)
	ctx := context.Background()

	// Seal first so we can unseal.
	if err := svc.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}

	err := svc.BarrierUnseal(ctx, []byte("my-secret"))
	if err != nil {
		t.Fatalf("BarrierUnseal returned unexpected error: %v", err)
	}

	status, err := svc.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if status.Sealed {
		t.Error("expected barrier to be unsealed after BarrierUnseal")
	}
}

func TestBarrierService_BarrierUnseal_NotInitialized(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	svc := NewBarrierService(barrier)
	ctx := context.Background()

	// Attempt to unseal a barrier that was never initialized.
	err := svc.BarrierUnseal(ctx, []byte("my-secret"))
	if !errors.Is(err, seal.ErrNotInitialized) {
		t.Errorf("BarrierUnseal on uninitialized = %v, want %v", err, seal.ErrNotInitialized)
	}
}

func TestBarrierService_BarrierUnseal_AlreadyUnsealed(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	ctx := context.Background()
	if err := barrier.Initialize(ctx, seal.MustCredentials(context.Background(), []byte("my-secret"))); err != nil {
		t.Fatalf("barrier.Initialize: %v", err)
	}
	svc := NewBarrierService(barrier)

	// Barrier is already unsealed after initialization.
	err := svc.BarrierUnseal(ctx, []byte("my-secret"))
	if !errors.Is(err, seal.ErrAlreadyUnsealed) {
		t.Errorf("BarrierUnseal on already unsealed = %v, want %v", err, seal.ErrAlreadyUnsealed)
	}
}

func newPassphraseServiceBarrier(t *testing.T, strategy *seal.SoftwareStrategy, passphrase string) *seal.StorageBarrier {
	t.Helper()
	barrier, err := seal.NewStorageBarrier(testLogger(), seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = barrier.Close() })
	if err := NewBarrierService(barrier).BarrierInitialize(context.Background(), []byte(passphrase)); err != nil {
		t.Fatalf("BarrierInitialize: %v", err)
	}
	return barrier
}

func TestBarrierService_BarrierChangePassphrase_ReunsealsUnderNext(t *testing.T) {
	ctx := context.Background()
	// This test derives at the production cost of the mode; the package's
	// other barrier fixtures derive at a cheap one.
	strategy := seal.NewDeferredSoftwareStrategy()
	wantKDF, wantParams := productionKDF()
	if got := strategy.KDFVersion(); got != wantKDF {
		t.Fatalf("passphrase KDF = %v, want %v", got, wantKDF)
	}
	if got := strategy.KDFParams(); got != wantParams {
		t.Fatalf("passphrase KDF work factor = %+v, want the production %+v", got, wantParams)
	}
	barrier := newPassphraseServiceBarrier(t, strategy, "first-passphrase")
	svc := NewBarrierService(barrier)

	if err := svc.BarrierChangePassphrase(ctx, []byte("first-passphrase"), []byte("second-passphrase")); err != nil {
		t.Fatalf("BarrierChangePassphrase: %v", err)
	}
	if err := svc.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	if err := svc.BarrierUnseal(ctx, []byte("first-passphrase")); err == nil {
		t.Fatal("the replaced passphrase still unseals the barrier")
	}
	if err := svc.BarrierUnseal(ctx, []byte("second-passphrase")); err != nil {
		t.Fatalf("BarrierUnseal under the new passphrase: %v", err)
	}
}

func TestBarrierService_BarrierChangePassphrase_Refusals(t *testing.T) {
	ctx := context.Background()
	tests := map[string]struct {
		current, next []byte
		sealed        bool
		want          error
	}{
		"wrong current": {current: []byte("not-it"), next: []byte("second"), want: seal.ErrCredentialMismatch},
		"empty next":    {current: []byte("first-passphrase"), want: seal.ErrInvalidPassphrase},
		"empty current": {next: []byte("second"), want: seal.ErrInvalidPassphrase},
		"sealed":        {current: []byte("first-passphrase"), next: []byte("second"), sealed: true, want: seal.ErrSealed},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			svc := NewBarrierService(newPassphraseServiceBarrier(t, cheapDeferredStrategy(t), "first-passphrase"))
			if tc.sealed {
				if err := svc.BarrierSeal(ctx); err != nil {
					t.Fatalf("BarrierSeal: %v", err)
				}
			}
			if err := svc.BarrierChangePassphrase(ctx, tc.current, tc.next); !errors.Is(err, tc.want) {
				t.Fatalf("BarrierChangePassphrase = %v, want %v", err, tc.want)
			}
		})
	}
}

func TestBarrierService_BarrierSeal(t *testing.T) {
	svc := initAndUnsealSoftwareBarrier(t)
	ctx := context.Background()

	err := svc.BarrierSeal(ctx)
	if err != nil {
		t.Fatalf("BarrierSeal returned unexpected error: %v", err)
	}

	status, err := svc.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if !status.Sealed {
		t.Error("expected barrier to be sealed after BarrierSeal")
	}
}

func TestBarrierService_BarrierSeal_Idempotent(t *testing.T) {
	svc := initAndUnsealSoftwareBarrier(t)
	ctx := context.Background()

	// Seal the barrier.
	if err := svc.BarrierSeal(ctx); err != nil {
		t.Fatalf("first BarrierSeal: %v", err)
	}

	// Seal again should be idempotent (no error).
	err := svc.BarrierSeal(ctx)
	if err != nil {
		t.Errorf("second BarrierSeal = %v, want nil (idempotent)", err)
	}
}

func TestBarrierService_BarrierStatus(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	svc := NewBarrierService(barrier)
	ctx := context.Background()

	// Before initialization, barrier should be sealed.
	status, err := svc.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if !status.Sealed {
		t.Error("expected barrier to be sealed before initialization")
	}
	if status.Strategy != "" {
		t.Errorf("strategy before init = %q, want empty", status.Strategy)
	}
}

func TestBarrierService_BarrierStatus_AfterInitialize(t *testing.T) {
	svc := initAndUnsealSoftwareBarrier(t)
	ctx := context.Background()

	status, err := svc.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if status.Sealed {
		t.Error("expected barrier to be unsealed after init")
	}
	if status.Strategy != string(seal.StrategyPassphrase) {
		t.Errorf("strategy = %q, want %q", status.Strategy, seal.StrategyPassphrase)
	}
	if status.HardwareBacked {
		t.Error("expected HardwareBacked = false for software strategy")
	}
}

// ---------------------------------------------------------------------------
// Fix 2: BarrierStatus reports active Shamir threshold/total
// ---------------------------------------------------------------------------

// TestBarrierService_BarrierStatus_NonShamir_ZeroFields verifies that for
// a non-Shamir barrier, ShamirThreshold and ShamirTotal are zero.
func TestBarrierService_BarrierStatus_NonShamir_ZeroFields(t *testing.T) {
	svc := initAndUnsealSoftwareBarrier(t)
	ctx := context.Background()

	status, err := svc.BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus: %v", err)
	}
	if status.ShamirThreshold != 0 {
		t.Errorf("ShamirThreshold = %d, want 0 for non-shamir barrier", status.ShamirThreshold)
	}
	if status.ShamirTotal != 0 {
		t.Errorf("ShamirTotal = %d, want 0 for non-shamir barrier", status.ShamirTotal)
	}
}

// countingGetBackend counts the reads a barrier makes of its store.
type countingGetBackend struct {
	seal.StorageBackend
	gets atomic.Int64
}

func (c *countingGetBackend) Get(ctx context.Context, key string) ([]byte, error) {
	c.gets.Add(1)
	return c.StorageBackend.Get(ctx, key)
}

// TestBarrierService_BarrierStatus_SealedAnswersOnlyTheFlag: a sealed
// barrier's status is the sealed flag and whether it is initialized, read from
// memory with no store read once the barrier has read its metadata at boot. No
// strategy, share counts, timestamp or cluster seal state goes with it, before
// the first boot or after it; unsealed, the full status says initialized too.
func TestBarrierService_BarrierStatus_SealedAnswersOnlyTheFlag(t *testing.T) {
	ctx := context.Background()
	base := seal.NewMemoryBackend()
	sw := cheapSoftwareStrategy(t, "test-master-key-32bytes!abcdefgh")
	config := seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyPassphrase}}
	boot := func(t *testing.T) (*seal.StorageBarrier, *countingGetBackend) {
		t.Helper()
		counted := &countingGetBackend{StorageBackend: base}
		b, err := seal.NewStorageBarrier(testLogger(), counted, config, sw)
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		t.Cleanup(func() { _ = b.Close() })
		if _, err := b.Initialized(ctx); err != nil {
			t.Fatalf("Initialized: %v", err)
		}
		counted.gets.Store(0)
		return b, counted
	}
	sealedOnly := func(t *testing.T, b *seal.StorageBarrier, counted *countingGetBackend, wantInitialized bool) {
		t.Helper()
		got, err := NewBarrierService(b).BarrierStatus(ctx)
		if err != nil {
			t.Fatalf("BarrierStatus: %v", err)
		}
		want := BarrierStatusInfo{Sealed: true, Initialized: wantInitialized, ClusterSeal: &clusterseal.Report{}}
		if got.ClusterSeal == nil || *got.ClusterSeal != *want.ClusterSeal {
			t.Errorf("ClusterSeal = %+v, want an empty report", got.ClusterSeal)
		}
		got.ClusterSeal, want.ClusterSeal = nil, nil
		if *got != want {
			t.Errorf("BarrierStatus = %+v, want %+v", *got, want)
		}
		if n := counted.gets.Load(); n != 0 {
			t.Errorf("BarrierStatus read the store %d times, want 0", n)
		}
	}

	t.Run("awaiting first boot", func(t *testing.T) {
		b, counted := boot(t)
		sealedOnly(t, b, counted, false)
	})

	b, _ := boot(t)
	if err := b.Initialize(ctx, seal.MustCredentials(ctx, []byte("my-secret"))); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	unsealed, err := NewBarrierService(b).BarrierStatus(ctx)
	if err != nil {
		t.Fatalf("BarrierStatus unsealed: %v", err)
	}
	if unsealed.Sealed || !unsealed.Initialized || unsealed.Strategy != string(seal.StrategyPassphrase) {
		t.Errorf("unsealed BarrierStatus = %+v, want unsealed, initialized, passphrase", *unsealed)
	}

	t.Run("initialized and restarted sealed", func(t *testing.T) {
		restarted, counted := boot(t)
		sealedOnly(t, restarted, counted, true)
	})

	t.Run("never read its metadata", func(t *testing.T) {
		counted := &countingGetBackend{StorageBackend: base}
		cold, err := seal.NewStorageBarrier(testLogger(), counted, config, sw)
		if err != nil {
			t.Fatalf("NewStorageBarrier: %v", err)
		}
		t.Cleanup(func() { _ = cold.Close() })
		got, err := NewBarrierService(cold).BarrierStatus(ctx)
		if err != nil || !got.Sealed || !got.Initialized {
			t.Fatalf("BarrierStatus on a barrier that has not read its metadata = (%+v, %v), want sealed and initialized", got, err)
		}
		if _, known := cold.InitializedCached(); !known {
			t.Error("the barrier did not remember the read")
		}
	})
}

// ---------------------------------------------------------------------------
// NewBarrierService Construction Test
// ---------------------------------------------------------------------------

func TestNewBarrierService(t *testing.T) {
	barrier, _ := newTestSoftwareBarrier(t)
	svc := NewBarrierService(barrier)
	if svc == nil {
		t.Fatal("NewBarrierService returned nil")
	}
	// Verify the returned value satisfies the interface.
	_ = BarrierServicer(svc)
}

// isolationLookup answers GetTenant from a fixed isolation map; an unknown
// tenant is tenant.NotFoundError-shaped, as the tenant service answers.
type isolationLookup map[string]tenant.IsolationType

func (l isolationLookup) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	iso, ok := l[id]
	if !ok {
		return nil, &TenantNotFoundError{TenantID: id}
	}
	return &tenant.TenantInfo{ID: id, IsolationType: iso}, nil
}

// A barrier-enabled database of a volume- or raft-isolated tenant is served
// from the tenant's own store, never the per-database store its barrier
// wraps. Manager.Open cannot see tenant isolation, so it warned only for
// backend: raft records; such a record written before creation refused it
// opened silently. The boot audit warns for it, and only for it.
func TestWarnBarriersOffDataPath_WarnsForIsolatedTenantBarriers(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	barrier := &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase}
	dbs := []database.DatabaseInfo{
		{TenantID: "vol", Name: "vault", Barrier: barrier},
		{TenantID: "raftt", Name: "ledger", Barrier: barrier},
		{TenantID: "prefix", Name: "ondisk", Barrier: barrier},
		{TenantID: "vol", Name: "plain"},
		{TenantID: "", Name: "sysdb", Barrier: barrier},
		{TenantID: "ghost", Name: "orphan", Barrier: barrier},
	}
	tenants := isolationLookup{
		"vol":    tenant.IsolationVolume,
		"raftt":  tenant.IsolationRaft,
		"prefix": tenant.IsolationPrefix,
	}

	WarnBarriersOffDataPath(context.Background(), dbs, tenants, logger)

	out := logs.String()
	for _, want := range []string{"name=vault", "name=ledger"} {
		if !strings.Contains(out, want) {
			t.Errorf("no warning for %s in %q", want, out)
		}
	}
	for _, not := range []string{"name=ondisk", "name=plain", "name=sysdb", "name=orphan"} {
		if strings.Contains(out, not) {
			t.Errorf("warned for %s: %q", not, out)
		}
	}
	if got := strings.Count(out, database.BarrierOffDataPathWarning); got != 2 {
		t.Fatalf("%d warnings, want 2: %q", got, out)
	}
}

// Without a tenant lookup nothing can be classified, and nothing is logged.
func TestWarnBarriersOffDataPath_NoLookup(t *testing.T) {
	var logs bytes.Buffer
	WarnBarriersOffDataPath(context.Background(),
		[]database.DatabaseInfo{{TenantID: "vol", Name: "vault", Barrier: &database.DatabaseBarrierConfig{Enabled: true}}},
		nil, slog.New(slog.NewTextHandler(&logs, nil)))
	if logs.Len() != 0 {
		t.Fatalf("logged %q without a tenant lookup", logs.String())
	}
}

// quorumSealNode is a Shamir node barrier with two claimed holders (2-of-3),
// a barrier registry holding one system-managed tenant ("auto") and one
// self-managed tenant ("self"), and a service wired to sealer, the way a
// composer wires them. sealer's enforcement seals the whole node, as
// SealEnforcer.SealNode does.
type quorumSealNode struct {
	env     *holderSvcEnv
	reg     *seal.BarrierRegistry
	dbs     *database.Manager
	holders []*svcHolder
}

func newQuorumSealNode(t *testing.T, sealer *clustersealtest.Sealer) *quorumSealNode {
	t.Helper()
	ctx := context.Background()
	e := newHolderSvcEnv(t, 2, 3)
	hs := []*svcHolder{newSvcHolder(t, "alice"), newSvcHolder(t, "bob"), newSvcHolder(t, "carol")}
	e.register(seal.DomainUnseal, hs...)
	// A plain, non-ceremony BarrierService over the same barrier: e.svc's
	// ceremony now refuses BarrierInitializeShamir (go-qrdb#560 review
	// item 8), the same way it already refused BarrierInitialize.
	_, err := NewBarrierService(e.barrier).BarrierInitializeShamir(ctx, 2, 3, seal.FactorPolicyDesignated)
	require.NoError(t, err)
	for _, h := range hs {
		e.claim(seal.DomainUnseal, h)
	}

	reg, err := seal.NewBarrierRegistry(testLogger(), e.barrier)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reg.Close() })
	_, err = reg.RegisterTenant(ctx, "auto", seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/auto/root"}, seal.NewSystemBarrierStrategy(e.barrier))
	require.NoError(t, err)
	require.NoError(t, reg.InitializeTenant(ctx, "auto", seal.Credentials{}))
	_, err = reg.RegisterTenant(ctx, "self", seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/self/root"}, cheapDeferredStrategy(t))
	require.NoError(t, err)
	require.NoError(t, reg.InitializeTenant(ctx, "self", seal.MustCredentials(context.Background(), []byte("self-pass"))))

	dbs := newPassphraseDatabases(t, e.barrier)

	sealer.OnSeal(func(clusterseal.Barrier) error { return SealWholeNode(context.Background(), nil, reg, nil, dbs) })
	e.svc = NewBarrierServiceWithCeremony(e.barrier, e.core, WithClusterSealer(sealer), WithBarrierRegistry(reg), WithBarrierDatabases(dbs))
	return &quorumSealNode{env: e, reg: reg, dbs: dbs, holders: hs}
}

// sealQuorum submits a seal share from the first two holders and returns the
// threshold submission's result.
func (n *quorumSealNode) sealQuorum(t *testing.T) (*QuorumOutcomeInfo, error) {
	t.Helper()
	out, err := n.env.submit(seal.DomainUnseal, seal.OpSeal, n.holders[0])
	require.NoError(t, err)
	require.False(t, out.Complete)
	return n.env.submit(seal.DomainUnseal, seal.OpSeal, n.holders[1])
}

func (n *quorumSealNode) tenant(t *testing.T, id string) *seal.TenantBarrier {
	t.Helper()
	tb, err := n.reg.GetTenant(id)
	require.NoError(t, err)
	return tb
}

// TestBarrierQuorumSeal_ActiveRecordsAndSealsTheWholeNode: a completed seal
// quorum writes the node's cluster seal record and, through its enforcement,
// seals the whole node -- every system-managed tenant's keys wiped, and
// recorded as the node seal's to bring back.
func TestBarrierQuorumSeal_ActiveRecordsAndSealsTheWholeNode(t *testing.T) {
	sealer := clustersealtest.New(true)
	n := newQuorumSealNode(t, sealer)

	out, err := n.sealQuorum(t)
	require.NoError(t, err)
	require.True(t, out.Complete)

	if got := sealer.Seals(); len(got) != 1 || got[0] != clusterseal.NodeBarrier() {
		t.Fatalf("seals = %v, want the node barrier once", got)
	}
	if rec := sealer.Record(clusterseal.NodeBarrier()); !rec.Sealed {
		t.Fatalf("node record = %+v, want sealed", rec)
	}
	if !n.env.barrier.IsSealed() || !n.env.barrier.EpochBarrier().IsSealed() {
		t.Fatal("the node barrier kept its key after the seal quorum")
	}
	for _, id := range []string{"auto", "self"} {
		tb := n.tenant(t, id)
		if !tb.IsSealed() || !tb.Barrier().EpochBarrier().IsSealed() {
			t.Fatalf("tenant %s kept its keys after the seal quorum", id)
		}
	}
	if _, pending := n.reg.PendingTenantUnseals()["auto"]; !pending {
		t.Fatal("the system-managed tenant is not recorded as the node seal's to bring back")
	}
	if !databaseKeyWiped(t, n.dbs, "secure") {
		t.Fatal("the database kept its key after the seal quorum")
	}
}

// TestBarrierQuorumSeal_RecordRefusedLeavesTheNodeUnsealed: when the record
// definitely was not written, the seal quorum reports the sealer's typed error
// and wipes no key -- the cluster is not sealed, so neither is this node.
func TestBarrierQuorumSeal_RecordRefusedLeavesTheNodeUnsealed(t *testing.T) {
	sealer := clustersealtest.New(true)
	sealer.SetSealRefusal(&clusterseal.SealEpochConflictError{Barrier: clusterseal.NodeBarrier()})
	n := newQuorumSealNode(t, sealer)

	_, err := n.sealQuorum(t)
	var conflict *clusterseal.SealEpochConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("err = %v, want *clusterseal.SealEpochConflictError", err)
	}
	if n.env.barrier.IsSealed() || n.env.barrier.EpochBarrier().IsSealed() {
		t.Fatal("the node barrier lost its key although the record was not written")
	}
	for _, id := range []string{"auto", "self"} {
		tb := n.tenant(t, id)
		if tb.IsSealed() || tb.Barrier().EpochBarrier().IsSealed() {
			t.Fatalf("tenant %s lost its keys although the record was not written", id)
		}
	}
	if rec := sealer.Record(clusterseal.NodeBarrier()); rec.Sealed {
		t.Fatalf("node record = %+v, want none", rec)
	}
	if databaseKeyWiped(t, n.dbs, "secure") {
		t.Fatal("the database lost its key although the record was not written")
	}
}

// TestBarrierQuorumSeal_InactiveSealsTheWholeNode: before activation a seal
// quorum seals this node whole, as the single-admin seal does, and records
// nothing.
func TestBarrierQuorumSeal_InactiveSealsTheWholeNode(t *testing.T) {
	sealer := clustersealtest.New(false)
	n := newQuorumSealNode(t, sealer)

	out, err := n.sealQuorum(t)
	require.NoError(t, err)
	require.True(t, out.Complete)
	if len(sealer.Seals()) != 0 {
		t.Fatal("an inactive cluster seal was recorded")
	}
	if !n.env.barrier.IsSealed() {
		t.Fatal("the node barrier is unsealed")
	}
	for _, id := range []string{"auto", "self"} {
		if !n.tenant(t, id).IsSealed() {
			t.Fatalf("tenant %s is unsealed after the seal quorum", id)
		}
	}
	if !databaseKeyWiped(t, n.dbs, "secure") {
		t.Fatal("the database kept its key after the seal quorum")
	}
	if db, _ := n.dbs.Get("secure"); db.Status() != database.StatusSealed {
		t.Fatalf("database status = %q, want sealed", db.Status())
	}
}

// newPassphraseDatabases is a database manager whose barrier manager shares
// system, holding one unsealed passphrase database "secure".
func newPassphraseDatabases(t *testing.T, system *seal.StorageBarrier) *database.Manager {
	t.Helper()
	bm, err := database.NewDatabaseBarrierManager(testLogger(), system, database.WithBarrierStrategyRegistry(cheapPassphraseRegistry(t)))
	require.NoError(t, err)
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithBarrierManager(bm))
	t.Cleanup(func() { _ = mgr.Close() })
	_, err = mgr.CreateWithCredentials(context.Background(), database.DatabaseConfig{
		TenantID: "acme", Name: "secure", Backend: database.BackendMemory,
		DataDir: t.TempDir(),
		Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
	}, seal.MustCredentials(context.Background(), []byte("db-pass")))
	require.NoError(t, err)
	return mgr
}

// databaseKeyWiped reports whether name's barrier holds no key.
func databaseKeyWiped(t *testing.T, mgr *database.Manager, name string) bool {
	t.Helper()
	bm := mgr.BarrierManager()
	db, err := mgr.Get(name)
	require.NoError(t, err)
	st, err := bm.BarrierStatus(name, db.TenantID())
	require.NoError(t, err)
	enc := bm.GetBarrier(name, db.TenantID())
	return st.Sealed && enc != nil && enc.IsSealed()
}

// wholeNodeFixture is an initialized node barrier with one system-managed
// (auto-unseal) tenant and one self-managed tenant, both unsealed, and the
// node's (inactive) cluster sealer with its stream registry.
type wholeNodeFixture struct {
	reg      *seal.BarrierRegistry
	dbs      *database.Manager
	deferred *clusterseal.Deferred
	svc      BarrierServicer
}

const wholeNodePass = "whole-node-pass"

func newWholeNodeFixture(t *testing.T) *wholeNodeFixture {
	t.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	strategy := cheapDeferredStrategy(t)
	sys, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "sys/root"}, strategy)
	if err != nil {
		t.Fatal(err)
	}
	if err := sys.Initialize(ctx, seal.MustCredentials(context.Background(), []byte(wholeNodePass))); err != nil {
		t.Fatal(err)
	}
	reg, err := seal.NewBarrierRegistry(logger, sys)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Close() })
	if _, err := reg.RegisterTenant(ctx, "auto", seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/auto/root"}, seal.NewSystemBarrierStrategy(sys)); err != nil {
		t.Fatal(err)
	}
	if err := reg.InitializeTenant(ctx, "auto", seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.RegisterTenantDefault("self"); err != nil {
		t.Fatal(err)
	}
	if err := reg.InitializeTenant(ctx, "self", seal.MustCredentials(context.Background(), []byte("self-pass"))); err != nil {
		t.Fatal(err)
	}
	dbs := newPassphraseDatabases(t, sys)
	deferred := clusterseal.NewDeferred()
	svc := NewBarrierService(sys, WithClusterSealer(deferred), WithBarrierRegistry(reg), WithBarrierDatabases(dbs))
	return &wholeNodeFixture{reg: reg, dbs: dbs, deferred: deferred, svc: svc}
}

// requireAllSealed fails unless the node barrier and every tenant barrier are
// sealed with their keys -- the epoch barrier's root key and DEKs -- wiped.
func (f *wholeNodeFixture) requireAllSealed(t *testing.T) {
	t.Helper()
	if !f.reg.SystemBarrier().IsSealed() {
		t.Fatal("the system barrier is unsealed")
	}
	ids := f.reg.ListTenants()
	if len(ids) != 2 {
		t.Fatalf("tenants = %v, want auto and self", ids)
	}
	for _, id := range ids {
		tb, err := f.reg.GetTenant(id)
		if err != nil {
			t.Fatal(err)
		}
		if !tb.IsSealed() {
			t.Fatalf("tenant %s is unsealed after the system seal", id)
		}
		if !tb.Barrier().EpochBarrier().IsSealed() {
			t.Fatalf("tenant %s still holds its keys in memory after the system seal", id)
		}
	}
	if !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the database still holds its key in memory after the system seal")
	}
}

// TestBarrierSeal_SealsTheWholeNode pins the owner's ruling: a system-barrier
// seal seals every tenant barrier on the node and wipes their keys, ends the
// tenants' open streams, and on unseal brings the system-managed tenants back
// while the self-managed one stays sealed for its own admin. The Shamir seal
// vote's commit seals through the same function (BarrierService.seal) as the
// single-admin seal exercised here.
func TestBarrierSeal_SealsTheWholeNode(t *testing.T) {
	f := newWholeNodeFixture(t)
	ctx := context.Background()
	streams := f.deferred.Streams()
	autoStream, err := streams.SubscribeTenantServing("auto", nil)
	if err != nil {
		t.Fatal(err)
	}
	selfStream, err := streams.SubscribeServing("self", "ledger", nil)
	if err != nil {
		t.Fatal(err)
	}

	if err := f.svc.BarrierSeal(ctx); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	f.requireAllSealed(t)
	for name, sub := range map[string]*clusterseal.Subscription{"auto": autoStream, "self": selfStream} {
		select {
		case <-sub.Done():
		default:
			t.Fatalf("tenant %s's open stream outlived the system seal", name)
		}
	}

	if err := f.svc.BarrierUnseal(ctx, []byte(wholeNodePass)); err != nil {
		t.Fatalf("BarrierUnseal: %v", err)
	}
	auto, _ := f.reg.GetTenant("auto")
	self, _ := f.reg.GetTenant("self")
	if auto.IsSealed() {
		t.Fatal("the system-managed tenant stayed sealed after the system unseal")
	}
	if !self.IsSealed() {
		t.Fatal("the self-managed tenant was unsealed by the system unseal")
	}
	if !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the passphrase database was unsealed by the system unseal")
	}
	if err := f.dbs.BarrierManager().UnsealDatabase(ctx, "secure", "acme", seal.MustCredentials(context.Background(), []byte("db-pass"))); err != nil {
		t.Fatalf("owner unseal of the database after the node unseal: %v", err)
	}
	if databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the database stayed sealed after its owner's unseal")
	}
}

// TestSealWholeNode_SealsEveryPartAndJoinsErrors: the one whole-node seal
// seals the databases and the system barrier when there is no registry, and
// runs every part when one fails.
func TestSealWholeNode_SealsEveryPartAndJoinsErrors(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	if err := SealWholeNode(context.Background(), nil, nil, sys, f.dbs); err != nil {
		t.Fatalf("SealWholeNode: %v", err)
	}
	if !sys.IsSealed() || !databaseKeyWiped(t, f.dbs, "secure") {
		t.Fatal("the system barrier or the database kept its key")
	}

	boom := errors.New("boom")
	g := newWholeNodeFixture(t)
	err := SealWholeNode(context.Background(), nil, g.reg, nil, failingDatabases{err: boom})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v, want the database half's error", err)
	}
	if !g.reg.SystemBarrier().IsSealed() {
		t.Fatal("a failing database half stopped the rest of the node seal")
	}
	if err := SealWholeNode(context.Background(), nil, nil, nil, nil); err != nil {
		t.Fatalf("SealWholeNode with nothing to seal: %v", err)
	}
}

// recordingPauser is a ShardPauser that records, at the moment it is asked to
// pause, whether the node still held its keys, and fails with err.
type recordingPauser struct {
	sys *seal.StorageBarrier
	dbs *database.Manager
	t   *testing.T

	calls           int
	aborts          int
	sysKeyHeld      bool
	databaseKeyHeld bool
	err             error
}

var _ ShardPauser = (*recordingPauser)(nil)

func (p *recordingPauser) AbortPause(context.Context, uint64) { p.aborts++ }

func (p *recordingPauser) PauseShards(context.Context) (uint64, error) {
	p.calls++
	p.sysKeyHeld = !p.sys.IsSealed()
	if p.dbs != nil {
		p.databaseKeyHeld = !databaseKeyWiped(p.t, p.dbs, "secure")
	}
	return uint64(p.calls), p.err
}

func TestSealWholeNode_PausesTheShardsBeforeAnyKeyGoes(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	p := &recordingPauser{sys: sys, dbs: f.dbs, t: t}
	if err := SealWholeNode(context.Background(), p, f.reg, nil, f.dbs); err != nil {
		t.Fatalf("SealWholeNode: %v", err)
	}
	if p.calls != 1 {
		t.Fatalf("PauseShards ran %d times, want 1", p.calls)
	}
	if !p.sysKeyHeld || !p.databaseKeyHeld {
		t.Fatalf("a key was gone before the shards paused: system held %v, database held %v",
			p.sysKeyHeld, p.databaseKeyHeld)
	}
	f.requireAllSealed(t)
}

func TestSealWholeNode_AFailedPauseStillWipesTheKeys(t *testing.T) {
	f := newWholeNodeFixture(t)
	refused := errors.New("pause refused")
	p := &recordingPauser{sys: f.reg.SystemBarrier(), err: refused}
	if err := SealWholeNode(context.Background(), p, f.reg, nil, f.dbs); !errors.Is(err, refused) {
		t.Fatalf("SealWholeNode = %v, want the pause's error", err)
	}
	f.requireAllSealed(t)
}

func TestBarrierSeal_PausesThroughTheShardPauser(t *testing.T) {
	f := newWholeNodeFixture(t)
	sys := f.reg.SystemBarrier()
	p := &recordingPauser{sys: sys}
	svc := NewBarrierService(sys, WithBarrierRegistry(f.reg), WithBarrierDatabases(f.dbs), WithShardPauser(p))
	if err := svc.BarrierSeal(context.Background()); err != nil {
		t.Fatalf("BarrierSeal: %v", err)
	}
	if p.calls != 1 || !p.sysKeyHeld {
		t.Fatalf("BarrierSeal paused %d times, system key held %v; want once, before the wipe", p.calls, p.sysKeyHeld)
	}
	f.requireAllSealed(t)
}

// failingDatabases is a database half whose seal fails.
type failingDatabases struct{ err error }

func (f failingDatabases) SealBarrierDatabases() error { return f.err }

// secondReadHook is the system holder authority as the barrier's
// distributor, running hook just before the barrier's second read of the
// holder set: the read that splits the key, once the barrier already reads as
// initialized.
type secondReadHook struct {
	seal.CeremonyDistributor
	calls int
	hook  func()
}

func (d *secondReadHook) PrepareRoster(ctx context.Context, domain seal.QuorumDomain, threshold int, policy seal.FactorPolicy, exclude []string) (*seal.HolderRoster, error) {
	d.calls++
	if d.calls == 2 && d.hook != nil {
		d.hook()
	}
	return d.CeremonyDistributor.PrepareRoster(ctx, domain, threshold, policy, exclude)
}

// sealHook is the holder authority as the barrier's distributor, running
// hook just before it seals the shares (Distribute): after the roster was
// read, before the holders' records are read again.
type sealHook struct {
	seal.CeremonyDistributor
	calls int
	hook  func()
}

func (d *sealHook) Distribute(ctx context.Context, secret *secure.Buffer, roster *seal.HolderRoster, digest []byte) (int, error) {
	d.calls++
	if d.calls == 1 && d.hook != nil {
		d.hook()
	}
	return d.CeremonyDistributor.Distribute(ctx, secret, roster, digest)
}

// TestBarrierService_GenerateRecoveryKeysRefusesARacingRegistration pins
// that the barrier service generates the recovery key through the recovery
// holder authority: a recovery holder registered between the roster read and
// the sealing of the shares is refused with
// ceremony.ErrInitializationInProgress, and the generation completes with
// the holders its roster named.
func TestBarrierService_GenerateRecoveryKeysRefusesARacingRegistration(t *testing.T) {
	e := newHolderSvcEnv(t, 2, 2)
	e.register(seal.DomainUnseal, newSvcHolder(t, "alice"), newSvcHolder(t, "bob"))
	// See TestBarrierService_HolderCustodyEndToEnd (holder_service_test.go):
	// a plain, non-ceremony BarrierService over the same barrier, since
	// e.svc's ceremony now refuses BarrierInitializeShamir (go-qrdb#560
	// review item 8). This test exercises recovery-key generation, not
	// that bootstrap gate.
	_, err := NewBarrierService(e.barrier).BarrierInitializeShamir(adminCtx(), 2, 2, "")
	require.NoError(t, err)
	e.register(seal.DomainRecovery, newSvcHolder(t, "rita"), newSvcHolder(t, "rob"))
	dist := &sealHook{CeremonyDistributor: e.core}
	e.barrier.SetCeremonyDistributor(dist)
	var registerErr error
	dist.hook = func() {
		ruth := newSvcHolder(t, "ruth")
		_, registerErr = e.svc.BarrierOfficerRegister(adminCtx(), seal.DomainRecovery, &BarrierOfficerRegisterRequest{Username: ruth.name, CSRPEM: ruth.csr})
	}

	info, err := e.svc.BarrierGenerateRecoveryKeys(adminCtx(), 2, "")
	require.NoError(t, err, "the generation completes")
	assert.Equal(t, 2, info.ShareCount)
	require.Equal(t, 1, dist.calls, "the hook ran before the shares were sealed")
	require.ErrorIs(t, registerErr, ceremony.ErrInitializationInProgress)
	list, err := e.svc.BarrierOfficerList(context.Background(), seal.DomainRecovery)
	require.NoError(t, err)
	assert.Len(t, list, 2, "ruth was not enrolled")
}

// TestBarrierService_InitializeShamirRefusesARacingRegistration pins that
// the barrier service initializes the system barrier through its holder
// authority: an unseal-key holder registered just before the barrier's second
// read is refused with ceremony.ErrInitializationInProgress, and the
// initialization completes, rather than failing the split with more holders
// than shares and leaving the barrier to need a restart.
func TestBarrierService_InitializeShamirRefusesARacingRegistration(t *testing.T) {
	e := newHolderSvcEnv(t, 2, 2)
	e.register(seal.DomainUnseal, newSvcHolder(t, "alice"), newSvcHolder(t, "bob"))
	dist := &secondReadHook{CeremonyDistributor: e.core}
	e.barrier.SetCeremonyDistributor(dist)
	var registerErr error
	dist.hook = func() {
		carol := newSvcHolder(t, "carol")
		_, registerErr = e.svc.BarrierOfficerRegister(adminCtx(), seal.DomainUnseal, &BarrierOfficerRegisterRequest{Username: carol.name, CSRPEM: carol.csr})
	}

	// Unlike the other races in this file, this one IS exercising the
	// ceremony's holder-authority race guard around Shamir
	// initialization, so it must go through the ceremony's own
	// InitializeShamir (the path the system barrier's bring-up uses),
	// not e.svc.BarrierInitializeShamir: that method now unconditionally
	// refuses on any ceremony-backed service (go-qrdb#560 review item
	// 8) and never reaches the ceremony at all, so the race guard this
	// test pins would never arm.
	e.barrier.SetShamirConfig(&seal.ShamirConfig{Threshold: 2, TotalShares: 2})
	info, err := e.core.InitializeShamir(adminCtx(), "")
	require.NoError(t, err, "the initialization completes")
	assert.Equal(t, 2, info.ShareCount)
	require.Equal(t, 2, dist.calls, "the barrier read the holder set twice, the hook before the second")
	require.ErrorIs(t, registerErr, ceremony.ErrInitializationInProgress)
	list, err := e.svc.BarrierOfficerList(context.Background(), seal.DomainUnseal)
	require.NoError(t, err)
	assert.Len(t, list, 2, "carol was not enrolled")
}

// Deliberately weak KDF work factors for the barriers these tests build as
// fixtures. At the production cost their derivations took most of the
// package's CPU time (#2903). Production never reads these values.
const (
	cheapArgon2Time      uint32 = 1
	cheapArgon2MemoryKiB uint32 = 1024
	cheapArgon2Threads   uint8  = 1
	cheapPBKDF2Iters            = 1000
)

// productionKDF is the KDF of the mode the test binary runs in and its
// production work factor: Argon2id, or PBKDF2 under FIPS.
func productionKDF() (seal.KDFVersion, seal.KDFParams) {
	if seal.FIPSEnabled() {
		return seal.KDFPbkdf2SHA256, quicraftseal.DefaultFIPSKDFParams()
	}
	return seal.KDFArgon2id, quicraftseal.DefaultKDFParams()
}

// cheapSoftwareStrategy is seal.NewSoftwareStrategy at a cheap KDF work factor,
// for a test whose subject is not the key derivation. go-quicraft refuses such
// a factor unless its test-only bypass is on, which panics outside a test
// binary. The bypass is process-wide and lasts until t ends, so a test using a
// cheap strategy must not run in parallel. It lifts only the floor: a strategy
// built any other way still derives at the production cost, which
// TestBarrierService_BarrierChangePassphrase_ReunsealsUnderNext pins.
func cheapSoftwareStrategy(t *testing.T, passphrase string) *seal.SoftwareStrategy {
	t.Helper()
	t.Cleanup(quicraftseal.AllowWeakKDFParams())

	ctx := context.Background()
	if seal.FIPSEnabled() {
		s, err := seal.NewSoftwareStrategyFIPS(ctx, []byte(passphrase), cheapPBKDF2Iters)
		if err != nil {
			t.Fatalf("NewSoftwareStrategyFIPS: %v", err)
		}
		return s
	}
	s, err := seal.NewSoftwareStrategyWithParams(ctx, []byte(passphrase), cheapArgon2Time, cheapArgon2MemoryKiB, cheapArgon2Threads)
	if err != nil {
		t.Fatalf("NewSoftwareStrategyWithParams: %v", err)
	}
	return s
}

// cheapDeferredStrategy is seal.NewDeferredSoftwareStrategy at a cheap KDF work
// factor, under the same rules as cheapSoftwareStrategy.
func cheapDeferredStrategy(t *testing.T) *seal.SoftwareStrategy {
	t.Helper()
	t.Cleanup(quicraftseal.AllowWeakKDFParams())

	version, params := productionKDF()
	params.Time, params.Memory, params.Threads = cheapArgon2Time, cheapArgon2MemoryKiB, cheapArgon2Threads
	if version == seal.KDFPbkdf2SHA256 {
		params = quicraftseal.DefaultFIPSKDFParams()
		params.Iterations = cheapPBKDF2Iters
	}
	s, err := seal.NewDeferredSoftwareStrategyWithParams(version, params)
	if err != nil {
		t.Fatalf("NewDeferredSoftwareStrategyWithParams: %v", err)
	}
	return s
}

// cheapPassphraseRegistry resolves the passphrase mode to a
// cheapDeferredStrategy, for a database barrier manager in a test.
func cheapPassphraseRegistry(t *testing.T) seal.StrategyRegistry {
	t.Helper()
	strategy := cheapDeferredStrategy(t)
	version, params := strategy.KDFVersion(), strategy.KDFParams()
	reg := seal.NewStrategyRegistry()
	if err := reg.Register(seal.StrategyPassphrase, func() (seal.SealingStrategy, error) {
		return seal.NewDeferredSoftwareStrategyWithParams(version, params)
	}); err != nil {
		t.Fatalf("register the passphrase strategy: %v", err)
	}
	return reg
}

// testCeremonyCA is an in-memory CA that implements ceremony.CeremonyCA
// using a self-signed ECDSA certificate for unit testing.
type testCeremonyCA struct {
	caKey  *ecdsa.PrivateKey
	caCert *x509.Certificate
}

// newTestCeremonyCA creates a self-signed ECDSA P-256 CA certificate and
// returns a testCeremonyCA suitable for ceremony tests.
func newTestCeremonyCA(t *testing.T) *testCeremonyCA {
	t.Helper()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)

	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, template, &caKey.PublicKey, caKey)
	require.NoError(t, err)

	caCert, err := x509.ParseCertificate(certDER)
	require.NoError(t, err)

	return &testCeremonyCA{caKey: caKey, caCert: caCert}
}

// CACertificate returns the CA certificate.
func (ca *testCeremonyCA) CACertificate(context.Context) (*x509.Certificate, error) {
	return ca.caCert, nil
}

// CABundle returns the PEM-encoded CA certificate chain.
func (ca *testCeremonyCA) CABundle() ([]byte, error) {
	return pem.EncodeToMemory(&pem.Block{
		Type:  "CERTIFICATE",
		Bytes: ca.caCert.Raw,
	}), nil
}

// IssueCertificate issues a certificate for req.PublicKey signed by the test
// CA, refusing a request without one as the real CAs do.
func (ca *testCeremonyCA) IssueCertificate(_ context.Context, req *ceremony.IssueCertRequest) (*ceremony.IssuedCert, error) {
	if req.PublicKey == nil {
		return nil, &ceremony.IssueCertKeyError{Field: "PublicKey"}
	}

	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: req.CommonName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Duration(req.ValidityDays) * 24 * time.Hour),
		KeyUsage:     req.KeyUsage,
		ExtKeyUsage:  req.ExtKeyUsage,
		DNSNames:     req.SANs,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, ca.caCert, req.PublicKey, ca.caKey)
	if err != nil {
		return nil, err
	}

	cert, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, err
	}

	return &ceremony.IssuedCert{
		Certificate: cert,
		CertPEM:     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER}),
	}, nil
}

// SignCSR signs a PEM-encoded CSR with the test CA.
func (ca *testCeremonyCA) SignCSR(_ context.Context, csrPEM []byte, opts *ceremony.SignCSROptions) (*x509.Certificate, error) {
	// Faithful to the CeremonyCA contract: the subject and the SPIFFE ID SAN
	// come from opts (RawSubject and URIs, which refuse a missing tenant,
	// username or trust domain) and the CSR contributes only its public key.
	block, _ := pem.Decode(csrPEM)
	if block == nil {
		return nil, ceremony.ErrInvalidCSR
	}
	csr, err := x509.ParseCertificateRequest(block.Bytes)
	if err != nil {
		return nil, err
	}
	if err := csr.CheckSignature(); err != nil {
		return nil, err
	}

	rawSubject, err := opts.RawSubject()
	if err != nil {
		return nil, err
	}
	uris, err := opts.URIs()
	if err != nil {
		return nil, err
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		RawSubject:   rawSubject,
		URIs:         uris,
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Duration(opts.ValidityDays) * 24 * time.Hour),
		KeyUsage:     opts.KeyUsage,
		ExtKeyUsage:  opts.ExtKeyUsage,
	}

	certDER, err := x509.CreateCertificate(rand.Reader, template, ca.caCert, csr.PublicKey, ca.caKey)
	if err != nil {
		return nil, err
	}

	return x509.ParseCertificate(certDER)
}

// newTestOfficerCSR generates a valid PEM-encoded ECDSA P-256 CSR for the
// given common name, suitable for CeremonySignCSR tests.
func newTestOfficerCSR(t *testing.T, commonName string) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{
		Subject: pkix.Name{CommonName: commonName},
	}, key)
	require.NoError(t, err)
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})
}

// ceremonyTrustDomain is the SPIFFE trust domain the ceremony services in
// this package's tests issue certificates under. authtest.ClientTrustDomain
// cannot be imported here: authtest imports this package.
const ceremonyTrustDomain = "example.com"

// newTestCeremonyService builds a fresh, single-admin CeremonyServicer over
// an unsealed software barrier, with a testCeremonyCA wired in via SetCA, for
// tests that only need a working ceremony/CA pair to drive CeremonyInitialize
// through (the admin-rebind and leader-gate decorators).
func newTestCeremonyService(t *testing.T) (CeremonyServicer, ceremony.CeremonyCA) {
	t.Helper()
	barrier, _ := newTestSoftwareBarrier(t)
	core, err := ceremony.NewCeremonyService(&ceremony.CeremonyConfig{DataDir: t.TempDir()}, barrier, testLogger())
	require.NoError(t, err)
	core.SetPINBackend(pintest.NewBackend(t))
	core.SetTrustDomain(ceremonyTrustDomain)
	ca := newTestCeremonyCA(t)
	return NewCeremonyService(core), ca
}
