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
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/quota"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

var errBarrierMetadataRead = errors.New("tenant test: injected barrier metadata read failure")

// unreadableBarrierMetadata fails every read of a barrier's metadata record.
type unreadableBarrierMetadata struct{ seal.StorageBackend }

func (b unreadableBarrierMetadata) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "root-key.meta") {
		return nil, errBarrierMetadataRead
	}
	return b.StorageBackend.Get(ctx, key)
}

// reregisterOver registers tenantID's barrier over store, as a restart does,
// in place of the one registered.
// cancelingBarrierMetadata cancels the caller's context when a barrier's
// metadata record is read, and answers with the error of the context the read
// was given.
type cancelingBarrierMetadata struct {
	seal.StorageBackend
	cancel context.CancelFunc
}

func (b cancelingBarrierMetadata) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.HasSuffix(key, "root-key.meta") {
		b.cancel()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return b.StorageBackend.Get(ctx, key)
}

func reregisterOver(t *testing.T, reg *seal.BarrierRegistry, tenantID string, store seal.StorageBackend) *seal.TenantBarrier {
	t.Helper()
	ctx := context.Background()
	if err := reg.ReleaseTenant(ctx, tenantID); err != nil && !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	tb, err := reg.RegisterTenant(ctx, tenantID, store, seal.BarrierConfig{}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("RegisterTenant: %v", err)
	}
	return tb
}

// TestTenantBarrier_UnreadableStatus: every reader of a tenant barrier's
// status answers its failed read or refuses on it, and none takes the barrier
// for one never initialized.
func TestTenantBarrier_UnreadableStatus(t *testing.T) {
	const tenantID = "acme"
	ctx := WithTenantID(context.Background(), tenantID)
	svc, reg, hook := newHookService(t)
	if _, err := svc.CreateTenant(context.Background(), tenantID, tenantID, "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	store := seal.NewMemoryBackend()
	tb := reregisterOver(t, reg, tenantID, unreadableBarrierMetadata{store})
	hook.reset()

	wantRefusal := func(t *testing.T, op string, err error) {
		t.Helper()
		var barrierErr *BarrierError
		if !errors.Is(err, errBarrierMetadataRead) || !errors.As(err, &barrierErr) || barrierErr.Op != op {
			t.Fatalf("err = %v, want the read's error in a BarrierError with op %q", err, op)
		}
	}
	t.Run("status", func(t *testing.T) {
		st, err := svc.TenantBarrierStatus(ctx, tenantID)
		wantRefusal(t, "status", err)
		if st != nil {
			t.Fatalf("status = %+v, want none", st)
		}
	})
	t.Run("init checks", func(t *testing.T) {
		_, err := svc.requireUninitialized(ctx, tenantID, seal.NewNoneStrategy())
		wantRefusal(t, "initialize", err)
		err = requireNoRootKey(ctx, tenantID, tb)
		wantRefusal(t, "initialize", err)
	})
	t.Run("repeated request", func(t *testing.T) {
		if svc.repeatedHolds(tenantID, seal.ErrAlreadyInitialized) {
			t.Fatal("a status that cannot be read confirmed a repeated init")
		}
	})
	t.Run("home leadership", func(t *testing.T) {
		svc.HomeLeadershipGained(ctx, tenantID)
		if got := hook.count(); got != 0 {
			t.Fatalf("hook fired %d times over an unreadable barrier, want 0", got)
		}
	})
}

// TestRequireNoRootKey_CallerContext: the check reads the initialization time
// with its caller's context, so a canceled caller ends it.
func TestRequireNoRootKey_CallerContext(t *testing.T) {
	const tenantID = "acme"
	ctx, cancel := context.WithCancel(WithTenantID(context.Background(), tenantID))
	defer cancel()
	_, reg, _ := newHookService(t)
	tb := reregisterOver(t, reg, tenantID, cancelingBarrierMetadata{seal.NewMemoryBackend(), cancel})
	if err := requireNoRootKey(ctx, tenantID, tb); !errors.Is(err, context.Canceled) {
		t.Fatalf("requireNoRootKey = %v, want context.Canceled", err)
	}
}

// TestTenantBarrierStatus_InitializedWithoutMetadata: a restarted tenant
// barrier that kept no metadata is initialized and sealed.
func TestTenantBarrierStatus_InitializedWithoutMetadata(t *testing.T) {
	const tenantID = "acme"
	ctx := WithTenantID(context.Background(), tenantID)
	svc, reg, _ := newHookService(t)
	if _, err := svc.CreateTenant(context.Background(), tenantID, tenantID, "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	store := seal.NewMemoryBackend()
	if err := reregisterOver(t, reg, tenantID, store).Initialize(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if err := store.Delete(ctx, tenantID+"/tenant/"+tenantID+"/root-key.meta"); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	reregisterOver(t, reg, tenantID, store)

	st, err := svc.TenantBarrierStatus(ctx, tenantID)
	if err != nil {
		t.Fatalf("TenantBarrierStatus: %v", err)
	}
	if !st.Sealed || !st.Initialized {
		t.Fatalf("status = %+v, want sealed and initialized", st)
	}
	if _, err := svc.requireUninitialized(ctx, tenantID, seal.NewNoneStrategy()); !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatalf("requireUninitialized = %v, want seal.ErrAlreadyInitialized", err)
	}
}

// TestTenantBarrierUnseal_CorruptRootKeyIsReturned: a none statement is not
// tried on a barrier whose root key record does not say what seals it.
func TestTenantBarrierUnseal_CorruptRootKeyIsReturned(t *testing.T) {
	ctx := WithTenantID(context.Background(), "acme")
	for name, record := range map[string]string{"does not parse": "not-json", "names no strategy": "{}"} {
		t.Run(name, func(t *testing.T) {
			f := newProviderUnsealFixture(t, seal.NewNoneStrategy())
			store := seal.NewMemoryBackend()
			if err := store.Put(ctx, "acme/tenant/acme/root-key", []byte(record)); err != nil {
				t.Fatalf("Put: %v", err)
			}
			reregisterOver(t, f.svc.registry, "acme", store)

			if err := f.svc.TenantBarrierUnseal(ctx, "acme", []byte("unused")); !errors.Is(err, seal.ErrCorruptRootKey) {
				t.Fatalf("TenantBarrierUnseal = %v, want seal.ErrCorruptRootKey", err)
			}
			if len(f.provider.requests) != 0 {
				t.Fatalf("provider requests = %+v, want none", f.provider.requests)
			}
		})
	}
}

var errStoreOp = errors.New("tenant test: injected store failure")

// refusingStore fails, or with lost set loses, the operation op on every key
// that contains key.
type refusingStore struct {
	*seal.MemoryBackend
	op, key string
	lost    bool
}

func newRefusingStore() *refusingStore {
	return &refusingStore{MemoryBackend: seal.NewMemoryBackend()}
}

func (s *refusingStore) refuses(op, key string) bool {
	return s.op == op && strings.Contains(key, s.key)
}

func (s *refusingStore) Get(ctx context.Context, key string) ([]byte, error) {
	if s.refuses("get", key) {
		return nil, errStoreOp
	}
	return s.MemoryBackend.Get(ctx, key)
}

func (s *refusingStore) Put(ctx context.Context, key string, value []byte) error {
	if s.refuses("put", key) {
		return errStoreOp
	}
	return s.MemoryBackend.Put(ctx, key, value)
}

func (s *refusingStore) Delete(ctx context.Context, key string) error {
	if s.refuses("delete", key) {
		return errStoreOp
	}
	return s.MemoryBackend.Delete(ctx, key)
}

func (s *refusingStore) List(ctx context.Context, prefix string) ([]string, error) {
	if s.refuses("list", prefix) {
		return nil, errStoreOp
	}
	return s.MemoryBackend.List(ctx, prefix)
}

// guarded answers a guarded write: refused, lost, or made by write.
func (s *refusingStore) guarded(op, key string, write func() (bool, error)) (bool, error) {
	switch {
	case !s.refuses(op, key):
		return write()
	case s.lost:
		return false, nil
	}
	return false, errStoreOp
}

func (s *refusingStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return s.guarded("put-if-absent", key, func() (bool, error) { return s.MemoryBackend.PutIfAbsent(ctx, key, value) })
}

func (s *refusingStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return s.guarded("swap", key, func() (bool, error) { return s.MemoryBackend.CompareAndSwap(ctx, key, expected, next) })
}

func (s *refusingStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return s.guarded("compare-delete", key, func() (bool, error) { return s.MemoryBackend.CompareAndDelete(ctx, key, expected) })
}

// putTestTombstone writes ts as acme's tombstone in s.
func (s *refusingStore) putTestTombstone(t *testing.T, ts *Tombstone) {
	t.Helper()
	data, err := json.Marshal(ts)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if err := s.MemoryBackend.Put(context.Background(), tombstoneKey("acme"), data); err != nil {
		t.Fatalf("Put: %v", err)
	}
}

// testTombstone reads acme's tombstone from s.
func (s *refusingStore) testTombstone(t *testing.T) Tombstone {
	t.Helper()
	ts, ok, err := readTombstone(context.Background(), s.MemoryBackend.Get, "acme")
	if err != nil || !ok {
		t.Fatalf("readTombstone = %v, %v, want a tombstone", ok, err)
	}
	return ts
}

func wantStoreError(t *testing.T, err error, op string, cause error) {
	t.Helper()
	var storeErr *StoreError
	if !errors.As(err, &storeErr) || storeErr.Op != op || !errors.Is(err, cause) {
		t.Fatalf("err = %v, want a StoreError with op %q over %v", err, op, cause)
	}
}

func wantBarrierError(t *testing.T, err error, op string) {
	t.Helper()
	var barrierErr *BarrierError
	if !errors.As(err, &barrierErr) || barrierErr.Op != op || barrierErr.TenantID != "acme" {
		t.Fatalf("err = %v, want a BarrierError of acme with op %q", err, op)
	}
}

func wantUndoPending(t *testing.T, err error) {
	t.Helper()
	var pending *TenantUndoPendingError
	if !errors.As(err, &pending) || pending.TenantID != "acme" || pending.RetryAfter != UndoPendingRetryAfter {
		t.Fatalf("err = %v, want a TenantUndoPendingError of acme", err)
	}
}

// TestTenantBarrierUnseal_NoneStatementWithoutRootKey: a none statement over
// a barrier with no root key is not taken for a migrated one, and a root key
// that cannot be read refuses the unseal before the provider is asked.
func TestTenantBarrierUnseal_NoneStatementWithoutRootKey(t *testing.T) {
	ctx := WithTenantID(context.Background(), "acme")
	t.Run("absent", func(t *testing.T) {
		f := newProviderUnsealFixture(t, seal.NewNoneStrategy())
		reregisterOver(t, f.svc.registry, "acme", seal.NewMemoryBackend())
		migrated, err := f.svc.migratedOffNone(ctx, "acme")
		if err != nil || migrated {
			t.Fatalf("migratedOffNone = %v, %v, want false, nil", migrated, err)
		}
		if err := f.unseal(); !errors.Is(err, seal.ErrNotInitialized) {
			t.Fatalf("TenantBarrierUnseal = %v, want seal.ErrNotInitialized", err)
		}
	})
	t.Run("unreadable", func(t *testing.T) {
		f := newProviderUnsealFixture(t, seal.NewNoneStrategy())
		store := newRefusingStore()
		reregisterOver(t, f.svc.registry, "acme", store)
		store.op, store.key = "get", "acme/tenant/acme/root-key"
		err := f.unseal()
		wantBarrierError(t, err, "unseal")
		if !errors.Is(err, errStoreOp) {
			t.Fatalf("TenantBarrierUnseal = %v, want the read's error", err)
		}
		if len(f.provider.requests) != 0 {
			t.Fatalf("provider requests = %+v, want none", f.provider.requests)
		}
	})
}

// newHolderTenant returns a holder service with tenant acme created on it.
func newHolderTenant(t *testing.T) (*TenantService, context.Context) {
	t.Helper()
	svc := newHolderTenantService(t)
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	return svc, tenantAdminCtx("acme")
}

// TestTenantBarrierInit_InitializationTimeWithoutRootKey: a barrier that
// kept its initialization time and lost its root key is initialized, so every
// init refuses it.
func TestTenantBarrierInit_InitializationTimeWithoutRootKey(t *testing.T) {
	svc, ctx := newHolderTenant(t)
	store := seal.NewMemoryBackend()
	if err := store.Put(ctx, "acme/tenant/acme/root-key.meta", []byte(`{"initialized_at":"2026-01-02T03:04:05Z"}`)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	reregisterOver(t, svc.registry, "acme", store)

	_, err := svc.requireUninitialized(ctx, "acme", seal.NewNoneStrategy())
	wantBarrierError(t, err, "initialize")
	if !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatalf("requireUninitialized = %v, want seal.ErrAlreadyInitialized", err)
	}
	res, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 3, seal.StrategyShamir, nil)
	wantBarrierError(t, err, "initialize")
	if !errors.Is(err, seal.ErrAlreadyInitialized) || res != nil {
		t.Fatalf("Shamir init = %+v, %v, want seal.ErrAlreadyInitialized", res, err)
	}
}

// TestTenantBarrierInit_ShamirOverReleasedRootKey: a Shamir init of a barrier
// this node released, whose store keeps a root key, is refused and leaves the
// barrier unregistered.
func TestTenantBarrierInit_ShamirOverReleasedRootKey(t *testing.T) {
	svc, ctx := newHolderTenant(t)
	if _, err := svc.registry.RegisterTenantPooledWithStrategy(ctx, "acme", seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy: %v", err)
	}
	if err := svc.registry.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if err := svc.registry.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	if _, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 3, seal.StrategyShamir, nil); !errors.Is(err, seal.ErrAlreadyInitialized) {
		t.Fatalf("Shamir init = %v, want seal.ErrAlreadyInitialized", err)
	}
	if _, err := svc.registry.GetTenant("acme"); !errors.Is(err, seal.ErrTenantNotFound) {
		t.Fatalf("GetTenant = %v, want the refused barrier unregistered", err)
	}
}

// TestTenantBarrierInit_ReleasedInitializationTimeWithoutRootKey: a barrier
// this node released, whose store kept the initialization time and lost the
// root key, refuses every init and is left unregistered.
func TestTenantBarrierInit_ReleasedInitializationTimeWithoutRootKey(t *testing.T) {
	svc, ctx := newHolderTenant(t)
	tb, err := svc.registry.RegisterTenantPooledWithStrategy(ctx, "acme", seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy: %v", err)
	}
	if err := svc.registry.InitializeTenant(ctx, "acme", seal.Credentials{}); err != nil {
		t.Fatalf("InitializeTenant: %v", err)
	}
	if err := tb.Barrier().DeleteRootKey(ctx); err != nil {
		t.Fatalf("DeleteRootKey: %v", err)
	}
	if err := svc.registry.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	inits := map[string]func() error{
		"owner init check": func() error {
			_, err := svc.requireUninitialized(ctx, "acme", seal.NewNoneStrategy())
			return err
		},
		"shamir prepare": func() error {
			_, err := svc.TenantBarrierInitWithStrategy(ctx, "acme", nil, 2, 3, seal.StrategyShamir, nil)
			return err
		},
	}
	for name, init := range inits {
		t.Run(name, func(t *testing.T) {
			err := init()
			wantBarrierError(t, err, "initialize")
			if !errors.Is(err, seal.ErrAlreadyInitialized) {
				t.Fatalf("init = %v, want seal.ErrAlreadyInitialized", err)
			}
			if _, err := svc.registry.GetTenant("acme"); !errors.Is(err, seal.ErrTenantNotFound) {
				t.Fatalf("GetTenant = %v, want the refused barrier unregistered", err)
			}
		})
	}
}

// TestTenantBarrierHolders_OperationRefusals: each holder operation names
// itself in its refusal of an unknown holder and of a tenant whose barrier
// this node does not hold.
func TestTenantBarrierHolders_OperationRefusals(t *testing.T) {
	svc, ctx := newHolderTenant(t)
	if _, err := svc.registry.RegisterTenantPooledWithStrategy(ctx, "acme", seal.NewNoneStrategy()); err != nil {
		t.Fatalf("RegisterTenantPooledWithStrategy: %v", err)
	}
	ops := map[string]func() error{
		"share-claim-begin": func() error {
			_, err := svc.TenantBarrierShareClaimBegin(ctx, "acme", "nobody", "thumb")
			return err
		},
		"share-claim-complete": func() error {
			_, err := svc.TenantBarrierShareClaimComplete(ctx, "acme", "nobody", "00", nil, "thumb")
			return err
		},
		"quorum-begin": func() error {
			_, err := svc.TenantBarrierQuorumBegin(ctx, "acme", seal.OpUnseal, "nobody", "")
			return err
		},
		"rekey-start": func() error {
			_, err := svc.TenantBarrierRekeyStart(ctx, "acme", 2, "")
			return err
		},
		"officer-revoke": func() error {
			_, err := svc.TenantBarrierOfficerRevoke(ctx, "acme", "nobody", 0)
			return err
		},
	}
	for op, call := range ops {
		t.Run(op, func(t *testing.T) { wantBarrierError(t, call(), op) })
	}
	t.Run("revoke without a name", func(t *testing.T) {
		_, err := svc.TenantBarrierOfficerRevoke(ctx, "acme", "", 0)
		wantBarrierError(t, err, "officer-revoke")
		if !errors.Is(err, ceremony.ErrMissingUsername) {
			t.Fatalf("err = %v, want ceremony.ErrMissingUsername", err)
		}
	})
	if err := svc.registry.ReleaseTenant(ctx, "acme"); err != nil {
		t.Fatalf("ReleaseTenant: %v", err)
	}
	for _, op := range []string{"quorum-begin", "rekey-start", "officer-revoke"} {
		t.Run(op+" without a barrier", func(t *testing.T) {
			err := ops[op]()
			wantBarrierError(t, err, op)
			if !errors.Is(err, seal.ErrTenantNotFound) {
				t.Fatalf("err = %v, want seal.ErrTenantNotFound", err)
			}
		})
	}
}

// TestTenantBarrierHolders_AuthorityWithoutCA: holder dependencies that name
// no certificate authority still serve the roster; only an enrolment, which
// signs a certificate, is refused.
func TestTenantBarrierHolders_AuthorityWithoutCA(t *testing.T) {
	svc, _, _ := newHookService(t, WithTenantHolderDeps(ceremony.HolderDeps{}))
	if _, err := svc.CreateTenant(context.Background(), "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	ctx := tenantAdminCtx("acme")
	res, err := svc.TenantBarrierOfficerRegister(ctx, "acme", &ceremony.RegisterOfficerRequest{
		Username: "alice", Role: seal.RoleCustodian, CSRPEM: newTenantHolder(t, "alice").csr,
	})
	wantBarrierError(t, err, "officer-register")
	if res != nil {
		t.Fatalf("enrolment = %+v, want none", res)
	}
	if officers, err := svc.TenantBarrierOfficerList(ctx, "acme"); err != nil || len(officers) != 0 {
		t.Fatalf("officers = %+v, %v, want an empty roster", officers, err)
	}
}

// TestTenantEntitlements_UnreadableRecord: a tenant record that cannot be
// read refuses every entitlement check; the defaults are for a tenant that
// has no record.
func TestTenantEntitlements_UnreadableRecord(t *testing.T) {
	ctx := context.Background()
	store := newRefusingStore()
	svc, err := NewTenantService(store, newTestBarrierRegistry(t), testLogger())
	if err != nil {
		t.Fatalf("NewTenantService: %v", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	checks := map[string]func() error{
		"isolation":           func() error { return svc.CheckIsolation(ctx, "acme", string(IsolationPrefix)) },
		"feature":             func() error { return svc.CheckFeature(ctx, "acme", "sql") },
		"barrier mode":        func() error { return svc.CheckBarrierMode(ctx, "acme", seal.StrategyNone) },
		"system barrier mode": func() error { return svc.CheckBarrierMode(ctx, "acme", seal.StrategySystemBarrier) },
		"replicated audit": func() error {
			enabled, err := svc.ReplicatedAuditEnabled(ctx, "acme")
			if enabled {
				t.Error("replicated audit enabled by an unreadable record")
			}
			return err
		},
		"retirement": func() error {
			_, deleted, err := svc.deletedAt(ctx, "acme")
			if deleted {
				t.Error("an unreadable tombstone retired the tenant")
			}
			return err
		},
	}
	store.op = "get"
	for name, check := range checks {
		t.Run(name, func(t *testing.T) {
			if err := check(); !errors.Is(err, errStoreOp) {
				t.Fatalf("err = %v, want the store's error", err)
			}
		})
	}
}

// TestTombstoneLedger_StoreFailures: a ledger step whose record cannot be
// read or swapped reports the store's failure and claims nothing.
func TestTombstoneLedger_StoreFailures(t *testing.T) {
	ctx := context.Background()
	type step struct {
		op   string
		call func(l *tombstoneLedger) error
	}
	steps := map[string]step{
		"destinations": {"tombstone-destinations", func(l *tombstoneLedger) error {
			ids, err := l.RecordDestinations(ctx, []string{"file"})
			if ids != nil {
				t.Errorf("destinations = %v, want none", ids)
			}
			return err
		}},
		"claim":     {"tombstone-trail-claim", func(l *tombstoneLedger) error { _, err := l.ClaimTrail(ctx, "file"); return err }},
		"fence":     {"tombstone-trail-fence", func(l *tombstoneLedger) error { _, err := l.FenceTrail(ctx, "held"); return err }},
		"delivered": {"tombstone-trail-delivered", func(l *tombstoneLedger) error { return l.TrailDelivered(ctx, "file") }},
		"release":   {"tombstone-trail-release", func(l *tombstoneLedger) error { return l.ReleaseTrail(ctx, "held") }},
		"audited":   {"tombstone-audited", func(l *tombstoneLedger) error { return markAudited(ctx, l.store, "acme") }},
	}
	for name, st := range steps {
		t.Run(name, func(t *testing.T) {
			store := newRefusingStore()
			ledger, err := newTombstoneLedger(store, "acme")
			if err != nil {
				t.Fatalf("newTombstoneLedger: %v", err)
			}
			ts := newTombstone(&TenantInfo{ID: "acme"}, time.Now())
			ts.Deletion = &DeletionRecord{ID: "d1", Trails: map[string]TrailDelivery{"held": {Claim: ledger.token, ClaimedAt: time.Now()}}}
			store.putTestTombstone(t, ts)

			store.op = "get"
			wantStoreError(t, st.call(ledger), "tombstone-get", errStoreOp)
			store.op = "swap"
			wantStoreError(t, st.call(ledger), st.op, errStoreOp)
			store.lost = true
			wantStoreError(t, st.call(ledger), st.op, errTombstoneContended)

			got := store.testTombstone(t).Deletion
			if got == nil || got.Audited || len(got.Destinations) != 0 || len(got.Trails) != 1 {
				t.Fatalf("deletion record = %+v, want it unchanged", got)
			}
		})
	}
}

// TestTombstoneLedger_Answers: what each ledger step answers for a trail
// delivered, claimed by this pass or by another, and for a deletion audited
// or gone.
func TestTombstoneLedger_Answers(t *testing.T) {
	ctx := context.Background()
	store := newRefusingStore()
	ledger, err := newTombstoneLedger(store, "acme")
	if err != nil {
		t.Fatalf("newTombstoneLedger: %v", err)
	}
	wantClaim := func(step string, call func(context.Context, string) (TrailClaim, error), trail string, want TrailClaim) {
		t.Helper()
		if got, err := call(ctx, trail); err != nil || got != want {
			t.Fatalf("%s(%s) = %v, %v, want %v", step, trail, got, err, want)
		}
	}
	// No deletion record: nothing is owed.
	wantClaim("claim", ledger.ClaimTrail, "file", TrailHeld)
	wantClaim("fence", ledger.FenceTrail, "file", TrailHeld)
	if err := ledger.ReleaseTrail(ctx, "file"); err != nil {
		t.Fatalf("ReleaseTrail with no record: %v", err)
	}

	ts := newTombstone(&TenantInfo{ID: "acme"}, time.Now())
	ts.Deletion = &DeletionRecord{ID: "d1"}
	store.putTestTombstone(t, ts)
	if err := ledger.TrailDelivered(ctx, "file"); err != nil {
		t.Fatalf("TrailDelivered: %v", err)
	}
	if !store.testTombstone(t).Deletion.Trails["file"].Delivered {
		t.Fatal("the first delivery was not recorded")
	}
	wantClaim("fence", ledger.FenceTrail, "file", TrailHeld)
	wantClaim("claim", ledger.ClaimTrail, "syslog", TrailClaimed)
	wantClaim("repeated claim", ledger.ClaimTrail, "syslog", TrailClaimed)

	other, err := newTombstoneLedger(store, "acme")
	if err != nil {
		t.Fatalf("newTombstoneLedger: %v", err)
	}
	wantClaim("other's claim", other.ClaimTrail, "syslog", TrailBusy)
	if err := other.ReleaseTrail(ctx, "syslog"); err != nil {
		t.Fatalf("ReleaseTrail of another's claim: %v", err)
	}
	if got := store.testTombstone(t).Deletion.Trails["syslog"].Claim; got != ledger.token {
		t.Fatalf("claim = %q, want it still held by the pass that made it", got)
	}
	if err := markAudited(ctx, store, "acme"); err != nil {
		t.Fatalf("markAudited: %v", err)
	}
	wantClaim("fence once audited", ledger.FenceTrail, "syslog", TrailHeld)
}

// TestPutTombstone_Refusals: a fence that cannot write its tombstone says
// why, and leaves the tombstone it found.
func TestPutTombstone_Refusals(t *testing.T) {
	ctx := context.Background()
	info := &TenantInfo{ID: "acme"}
	undone := newUndoneTombstone(info, time.Now())
	deletion := newTombstone(info, time.Now())
	deletion.Deletion = &DeletionRecord{ID: "d1"}

	for name, next := range map[string]*Tombstone{"undo": undone, "deletion": deletion} {
		for _, tc := range []struct {
			name, op, storeOp string
			held              bool
		}{
			{"read", "get", "tombstone-get", false},
			{"create", "put-if-absent", "put-tombstone", false},
			{"replace", "swap", "put-tombstone", true},
		} {
			t.Run(name+" "+tc.name, func(t *testing.T) {
				store := newRefusingStore()
				held := newUndoneTombstone(info, time.Now())
				if tc.held {
					store.putTestTombstone(t, held)
				}
				store.op = tc.op
				wantStoreError(t, putTombstone(ctx, store, "acme", next), tc.storeOp, errStoreOp)
				if tc.held && store.testTombstone(t).Undo != held.Undo {
					t.Fatal("a refused swap replaced the tombstone")
				}
			})
		}
		t.Run(name+" contended", func(t *testing.T) {
			store := newRefusingStore()
			store.op, store.lost = "put-if-absent", true
			err := putTombstone(ctx, store, "acme", next)
			if next.Undone() {
				wantUndoPending(t, err)
				return
			}
			wantStoreError(t, err, "put-tombstone", errTombstoneContended)
		})
	}
	t.Run("store without guarded writes", func(t *testing.T) {
		store := newRefusingStore()
		plain := plainUndoStore{store.MemoryBackend}
		if err := putTombstone(ctx, plain, "acme", undone); !errors.Is(err, ErrTenantStoreNotAtomic) {
			t.Fatalf("create = %v, want ErrTenantStoreNotAtomic", err)
		}
		store.putTestTombstone(t, newUndoneTombstone(info, time.Now()))
		if err := putTombstone(ctx, plain, "acme", undone); !errors.Is(err, ErrTenantStoreNotAtomic) {
			t.Fatalf("replace = %v, want ErrTenantStoreNotAtomic", err)
		}
	})
}

// TestReleaseUndone_StoreFailures: an undone id whose release fails on a
// store error is not reported released.
func TestReleaseUndone_StoreFailures(t *testing.T) {
	ctx := context.Background()
	roster := func(context.Context) ([]string, error) { return []string{"node-a"}, nil }
	newAcked := func(t *testing.T) *refusingStore {
		t.Helper()
		store := newRefusingStore()
		ts := newUndoneTombstone(&TenantInfo{ID: "acme"}, time.Now())
		ts.TornDown = true
		store.putTestTombstone(t, ts)
		if err := ackUndone(ctx, store, "acme", "node-a"); err != nil {
			t.Fatalf("ackUndone: %v", err)
		}
		return store
	}
	for op, storeOp := range map[string]string{
		"get": "tombstone-get", "list": "undo-ack-list", "compare-delete": "tombstone-release", "delete": "undo-ack-delete",
	} {
		t.Run(op, func(t *testing.T) {
			store := newAcked(t)
			store.op = op
			released, err := releaseUndone(ctx, store, roster, "acme")
			wantStoreError(t, err, storeOp, errStoreOp)
			if released {
				t.Fatal("a failed release was reported released")
			}
		})
	}
	t.Run("no guarded delete", func(t *testing.T) {
		released, err := releaseUndone(ctx, plainUndoStore{newAcked(t).MemoryBackend}, roster, "acme")
		if released || !errors.Is(err, ErrTenantStoreNotAtomic) {
			t.Fatalf("releaseUndone = %v, %v, want ErrTenantStoreNotAtomic", released, err)
		}
	})
	t.Run("undecodable tombstone", func(t *testing.T) {
		store := newRefusingStore()
		if err := store.Put(ctx, tombstoneKey("acme"), []byte("not-json")); err != nil {
			t.Fatalf("Put: %v", err)
		}
		if released, err := releaseUndone(ctx, store, roster, "acme"); released || err != nil {
			t.Fatalf("releaseUndone = %v, %v, want the id kept retired", released, err)
		}
	})
	t.Run("create over an unreadable tombstone", func(t *testing.T) {
		store := newAcked(t)
		store.op = "get"
		gate := tenantUndoGate{tenantUndoRequired: func() error { return nil }}
		if _, err := gate.undoRefusal(store)(ctx, "acme"); !errors.Is(err, errStoreOp) {
			t.Fatalf("undoRefusal = %v, want the store's error", err)
		}
	})
}

// TestAckUndone_StoreFailures: a node whose acknowledgement cannot be read or
// written reports it, and has acknowledged nothing.
func TestAckUndone_StoreFailures(t *testing.T) {
	ctx := context.Background()
	store := newRefusingStore()
	ts := newUndoneTombstone(&TenantInfo{ID: "acme"}, time.Now())
	ts.TornDown = true
	store.putTestTombstone(t, ts)
	store.key = undoneAckPrefix

	store.op = "get"
	wantStoreError(t, ackUndone(ctx, store, "acme", "node-a"), "undo-ack-get", errStoreOp)
	store.op = "put"
	wantStoreError(t, ackUndone(ctx, store, "acme", "node-a"), "undo-ack-put", errStoreOp)
	if acks, err := store.List(ctx, undoneAckPrefix); err != nil || len(acks) != 0 {
		t.Fatalf("acknowledgements = %v, %v, want none", acks, err)
	}
}

// TestBeginUndoPass_WhileAcknowledging: no cleanup pass begins over an id
// while another pass writes its acknowledgement.
func TestBeginUndoPass_WhileAcknowledging(t *testing.T) {
	var holds undoAckHolds
	first, ok := holds.pass("acme")
	if !ok || !first.beginAck() {
		t.Fatal("the only pass must be able to acknowledge")
	}
	p, done, err := beginUndoPass(context.Background(), &holds, newRefusingStore(), "node-a", "acme")
	wantUndoPending(t, err)
	if p != nil || done {
		t.Fatalf("beginUndoPass = %v, %v, want no pass", p, done)
	}
	first.endAck()
	if p, _, err = beginUndoPass(context.Background(), &holds, newRefusingStore(), "node-a", "acme"); p == nil || err != nil {
		t.Fatalf("beginUndoPass after the acknowledgement = %v, %v, want a pass", p, err)
	}
}

// TestClusterIsolationPolicy_StoreFailures: a floor that cannot be read or
// written is an error, and a write another node won is a refused change.
func TestClusterIsolationPolicy_StoreFailures(t *testing.T) {
	ctx := context.Background()
	operator, strict := ClusterIsolationPolicyOperatorAccess, ClusterIsolationPolicyStrict
	newStore := func(t *testing.T, current ClusterIsolationPolicy) *refusingStore {
		t.Helper()
		store := newRefusingStore()
		if current != ClusterIsolationPolicyUnset {
			if err := store.Put(ctx, clusterIsolationPolicyKey, []byte(current)); err != nil {
				t.Fatalf("Put: %v", err)
			}
		}
		return store
	}
	t.Run("read", func(t *testing.T) {
		store := newStore(t, strict)
		store.op = "get"
		got, err := getClusterIsolationPolicy(ctx, store)
		wantStoreError(t, err, "cluster-isolation-policy-get", errStoreOp)
		if got != "" {
			t.Fatalf("policy = %q, want none", got)
		}
		wantStoreError(t, setClusterIsolationPolicy(ctx, store, isolationFloorGate{}, strict), "cluster-isolation-policy-get", errStoreOp)
	})
	for _, tc := range []struct {
		name    string
		current ClusterIsolationPolicy
		op      string
		storeOp string
	}{
		{"first write", ClusterIsolationPolicyUnset, "put-if-absent", "cluster-isolation-policy-put"},
		{"clear", operator, "compare-delete", "cluster-isolation-policy-delete"},
		{"rewrite", operator, "put-if-absent", "cluster-isolation-policy-put"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newStore(t, tc.current)
			store.op = tc.op
			wantStoreError(t, setClusterIsolationPolicy(ctx, store, isolationFloorGate{}, strict), tc.storeOp, errStoreOp)
		})
	}
	for name, tc := range map[string]struct {
		current ClusterIsolationPolicy
		op      string
	}{"lost first write": {ClusterIsolationPolicyUnset, "put-if-absent"}, "lost change": {operator, "compare-delete"}} {
		t.Run(name, func(t *testing.T) {
			store := newStore(t, tc.current)
			store.op, store.lost = tc.op, true
			var refused *IsolationPolicyChangeError
			if err := setClusterIsolationPolicy(ctx, store, isolationFloorGate{}, strict); !errors.As(err, &refused) || refused.To != string(strict) {
				t.Fatalf("err = %v, want an IsolationPolicyChangeError to %q", err, strict)
			}
		})
	}
}

// TestKVTenantService_QuotasAndBarrier: the service without barriers answers
// a tenant's own quotas, empty ones where none are set, clamps a negative
// usage, and refuses a barrier init.
func TestKVTenantService_QuotasAndBarrier(t *testing.T) {
	ctx := context.Background()
	svc, ok := newKVService(t).(*kvTenantService)
	if !ok {
		t.Fatal("newKVService returned another service")
	}
	if _, err := svc.Quotas(ctx, "acme"); !errors.Is(err, ErrTenantNotFound) {
		t.Fatalf("Quotas of an unknown tenant = %v, want ErrTenantNotFound", err)
	}
	if _, err := svc.CreateTenant(ctx, "acme", "Acme", "", testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	if q, err := svc.Quotas(ctx, "acme"); err != nil || q == nil || *q != (quota.Quotas{}) {
		t.Fatalf("Quotas = %+v, %v, want empty quotas", q, err)
	}
	if _, err := svc.UpdateQuotas(ctx, "acme", &quota.Quotas{MaxDatabases: 7}); err != nil {
		t.Fatalf("UpdateQuotas: %v", err)
	}
	if q, err := svc.Quotas(ctx, "acme"); err != nil || q.MaxDatabases != 7 {
		t.Fatalf("Quotas = %+v, %v, want the tenant's own", q, err)
	}
	for value, want := range map[int64]int64{5: 5, -3: 0} {
		if _, err := svc.SetQuotaUsage(ctx, "acme", quota.ResourceDatabases, value); err != nil {
			t.Fatalf("SetQuotaUsage(%d): %v", value, err)
		}
		if got, err := svc.GetQuotaUsage(ctx, "acme", quota.ResourceDatabases); err != nil || got != want {
			t.Fatalf("usage set to %d = %d, %v, want %d", value, got, err, want)
		}
	}
	if _, err := svc.TenantBarrierInitBegin(ctx, &TenantBarrierInitBeginRequest{}); !errors.Is(err, ErrBarrierNotEnabled) {
		t.Fatalf("TenantBarrierInitBegin = %v, want ErrBarrierNotEnabled", err)
	}
	if _, err := svc.TenantBarrierInitComplete(ctx, &TenantBarrierInitCompleteRequest{}); !errors.Is(err, ErrBarrierNotEnabled) {
		t.Fatalf("TenantBarrierInitComplete = %v, want ErrBarrierNotEnabled", err)
	}
}

// TestDescribeRegistration: a tenant with no stored mode inherits the node's
// default, and a stored mode is its own.
func TestDescribeRegistration(t *testing.T) {
	for _, tc := range []struct{ stored, mode, effective RegistrationMode }{
		{"", RegistrationModeInherit, RegistrationModeOpen},
		{RegistrationModeInviteOnly, RegistrationModeInviteOnly, RegistrationModeInviteOnly},
	} {
		got := DescribeRegistration(&TenantInfo{ID: "acme", RegistrationMode: tc.stored}, RegistrationModeOpen)
		if want := (RegistrationSetting{TenantID: "acme", Mode: tc.mode, Effective: tc.effective}); got != want {
			t.Fatalf("DescribeRegistration(%q) = %+v, want %+v", tc.stored, got, want)
		}
	}
}

// TestFirstAdminErrors: the first-admin refusals name the tenant, and a
// failed bind carries both its cause and a failed undo.
func TestFirstAdminErrors(t *testing.T) {
	if got := (&FirstAdminRequiredError{TenantID: "acme"}).Error(); !strings.Contains(got, `"acme"`) {
		t.Fatalf("FirstAdminRequiredError = %q, want the tenant named", got)
	}
	undoErr := errors.New("undo refused")
	undone := &FirstAdminBindError{TenantID: "acme", Cause: errStoreOp}
	if got := undone.Error(); !errors.Is(undone, errStoreOp) || !strings.Contains(got, errStoreOp.Error()) || strings.Contains(got, "undo failed") {
		t.Fatalf("FirstAdminBindError = %q, want its cause and no undo failure", got)
	}
	left := &FirstAdminBindError{TenantID: "acme", Cause: errStoreOp, UndoErr: undoErr}
	if got := left.Error(); !errors.Is(left, errStoreOp) || !errors.Is(left, undoErr) || !strings.Contains(got, "undo failed: undo refused") {
		t.Fatalf("FirstAdminBindError = %q, want its cause and the undo's failure", got)
	}
}

// TestValidateTenantID: an id that would leave its directory is refused where an
// ordinary one is not.
func TestValidateTenantID(t *testing.T) {
	if err := ValidateTenantID("acme"); err != nil {
		t.Fatalf("ValidateTenantID(acme) = %v, want nil", err)
	}
	if err := ValidateTenantID("no/slash"); err == nil {
		t.Fatal("ValidateTenantID accepted an id with a path separator")
	}
}

// fixedHomeOpener answers every open with one store and error, and no release.
type fixedHomeOpener struct {
	store HomeKVStore
	err   error
}

func (o *fixedHomeOpener) OpenHome(context.Context, *seal.TenantBarrier) (HomeKVStore, func(), error) {
	return o.store, nil, o.err
}

// TestLocalHomes_OpenerAnswers: a home its opener cannot open, or answers
// without a store, is an error; indexes are declared on the home it does
// open; a sealed barrier leaves the home for its unseal.
func TestLocalHomes_OpenerAnswers(t *testing.T) {
	ctx := context.Background()
	f := newHomeFixture(t)
	f.createIsolated(t, "acme", TenantIsolationPolicyInherit)
	opener := &fixedHomeOpener{err: errStoreOp}
	homes, err := NewLocalHomes(f.reg, opener)
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	store, err := homes.HomeStore(ctx, "acme")
	if err != nil {
		t.Fatalf("HomeStore: %v", err)
	}
	if err := homes.EnsureHome(ctx, "acme"); !errors.Is(err, errStoreOp) {
		t.Fatalf("EnsureHome = %v, want the opener's error", err)
	}
	if err := store.RegisterEntityIndexes("groups", testDecl); !errors.Is(err, errStoreOp) {
		t.Fatalf("RegisterEntityIndexes = %v, want the opener's error", err)
	}
	opener.err = nil
	if err := store.RegisterEntityIndexes("groups", testDecl); !errors.Is(err, ErrHomeStoreUnguarded) {
		t.Fatalf("RegisterEntityIndexes with no store = %v, want ErrHomeStoreUnguarded", err)
	}
	rec := newDeclRecorder()
	opener.store = &genHome{rec: rec}
	if err := store.RegisterEntityIndexes("groups", testDecl); err != nil || rec.calls["groups"] != 1 {
		t.Fatalf("RegisterEntityIndexes = %v after %d registrations, want one", err, rec.calls["groups"])
	}

	reregisterOver(t, f.reg, "acme", seal.NewMemoryBackend())
	opener.err = errStoreOp
	if err := homes.EnsureHome(ctx, "acme"); err != nil {
		t.Fatalf("EnsureHome of a sealed barrier = %v, want nil", err)
	}
	if got, want := LocalHomeDir("root"), filepath.Join("root", LocalHomeDirName); got != want {
		t.Fatalf("LocalHomeDir = %q, want %q", got, want)
	}
}
