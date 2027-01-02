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

package database

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
)

const (
	keyedMode   = "test-hsm"
	keyedRef    = "projects/acme/keys/db"
	keyedNode   = "node-1"
	keyedTenant = "acme"
)

// errRecordFault is the injected failure of the node's system store.
var errRecordFault = errors.New("test: system store fault")

// keyedNodeFixture is one standalone node whose databases take their barrier
// keys from a test provider. restart replaces its managers over the same data
// directory and the same system store.
type keyedNodeFixture struct {
	t        *testing.T
	dataDir  string
	system   *seal.StorageBarrier
	provider *sealtest.KeyProvider
	// asked is what the managers ask: provider, or a wrapper of it.
	asked seal.BarrierKeyProvider
	logs  *bytes.Buffer
	bm    *DatabaseBarrierManager
	mgr   *Manager
}

func newKeyedNode(t *testing.T) *keyedNodeFixture {
	t.Helper()
	provider := sealtest.NewKeyProvider()
	f := &keyedNodeFixture{
		t: t, dataDir: t.TempDir(), system: newTestSystemBarrier(t),
		provider: provider, asked: provider, logs: &bytes.Buffer{},
	}
	f.start()
	t.Cleanup(func() { _ = f.mgr.Close() })
	return f
}

func (f *keyedNodeFixture) start() {
	f.t.Helper()
	bm, err := NewDatabaseBarrierManager(slog.New(slog.NewTextHandler(f.logs, nil)), f.system,
		WithBarrierKeyProvider(f.asked, keyedNode))
	if err != nil {
		f.t.Fatalf("NewDatabaseBarrierManager: %v", err)
	}
	f.bm, f.mgr = bm, newCatalogManager(nil, f.dataDir, WithBarrierManager(bm))
}

// restart closes the managers and opens every stored database again, without
// the unattended unseal the node runs next.
func (f *keyedNodeFixture) restart() {
	f.t.Helper()
	if err := f.mgr.Close(); err != nil {
		f.t.Fatalf("Close: %v", err)
	}
	f.start()
	if err := f.mgr.OpenAll(context.Background()); err != nil {
		f.t.Fatalf("OpenAll: %v", err)
	}
}

func keyedDBConfig(t *testing.T, name string) DatabaseConfig {
	t.Helper()
	return DatabaseConfig{
		Name: name, TenantID: keyedTenant, Backend: BackendFile, DataDir: t.TempDir(),
		Barrier: &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: keyedRef},
	}
}

// create makes a database with a key reference holding one row.
func (f *keyedNodeFixture) create(name string) {
	f.t.Helper()
	db, err := f.mgr.CreateWithCredentials(context.Background(), keyedDBConfig(f.t, name), seal.Credentials{})
	if err != nil {
		f.t.Fatalf("create %s: %v", name, err)
	}
	if err := db.Backend().Put(context.Background(), []byte("k"), []byte(name)); err != nil {
		f.t.Fatalf("Put into %s: %v", name, err)
	}
}

func (f *keyedNodeFixture) db(name string) *Database {
	f.t.Helper()
	db, err := f.mgr.GetOwned(name, keyedTenant)
	if err != nil {
		f.t.Fatalf("GetOwned(%s): %v", name, err)
	}
	return db
}

// wantServing asserts that name is open and answers the row create wrote.
func (f *keyedNodeFixture) wantServing(name string) {
	f.t.Helper()
	db := f.db(name)
	if db.Status() != StatusOpen {
		f.t.Fatalf("%s status = %q, want open", name, db.Status())
	}
	got, err := db.Backend().Get(context.Background(), []byte("k"))
	if err != nil || string(got) != name {
		f.t.Fatalf("Get from %s = %q, %v", name, got, err)
	}
}

// wantSealed asserts that name is listed, sealed, and serves nothing.
func (f *keyedNodeFixture) wantSealed(name string) {
	f.t.Helper()
	db := f.db(name)
	if db.Status() != StatusSealed {
		f.t.Fatalf("%s status = %q, want sealed", name, db.Status())
	}
	if !f.status(name).Sealed {
		f.t.Fatalf("the barrier of %s is open", name)
	}
	if got, err := db.Backend().Get(context.Background(), []byte("k")); err == nil {
		f.t.Fatalf("sealed %s served %q", name, got)
	}
}

func (f *keyedNodeFixture) status(name string) *BarrierStatus {
	f.t.Helper()
	st, err := f.bm.BarrierStatus(name, keyedTenant)
	if err != nil {
		f.t.Fatalf("BarrierStatus(%s): %v", name, err)
	}
	return st
}

// ownerSeal seals name as its owner does, through SealOwned.
func (f *keyedNodeFixture) ownerSeal(name string) error {
	ctx := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice", TenantID: keyedTenant})
	return f.bm.SealOwned(ctx, name, keyedTenant, func() error {
		if err := f.bm.SealAuthorized(name, keyedTenant); err != nil {
			return err
		}
		f.db(name).SetStatus(StatusSealed)
		return nil
	})
}

// ownerUnseal unseals name as its owner does, with no key.
func (f *keyedNodeFixture) ownerUnseal(name string) error {
	if err := f.bm.UnsealDatabase(context.Background(), name, keyedTenant, seal.Credentials{}); err != nil {
		return err
	}
	f.db(name).SetStatus(StatusOpen)
	return nil
}

// record reads name's owner-seal record from the node's system store.
func (f *keyedNodeFixture) record(name string) ([]byte, error) {
	return f.system.Get(context.Background(), ownerSealPrefix+barrierKey(name, keyedTenant))
}

func (f *keyedNodeFixture) wantRecord(name string, want bool) {
	f.t.Helper()
	_, err := f.record(name)
	if want && err != nil {
		f.t.Fatalf("owner-seal record of %s: %v", name, err)
	}
	if !want && !errors.Is(err, seal.ErrSecretNotFound) {
		f.t.Fatalf("owner-seal record of %s = %v, want none", name, err)
	}
}

func (f *keyedNodeFixture) poll() { f.mgr.UnsealUnattended(context.Background()) }

// faultyRecords is the node's system store with injected faults.
type faultyRecords struct {
	seal.StorageBackend
	get, put, del error
}

func (s *faultyRecords) Get(ctx context.Context, key string) ([]byte, error) {
	if s.get != nil {
		return nil, s.get
	}
	return s.StorageBackend.Get(ctx, key)
}

func (s *faultyRecords) Put(ctx context.Context, key string, value []byte) error {
	if s.put != nil {
		return s.put
	}
	return s.StorageBackend.Put(ctx, key, value)
}

func (s *faultyRecords) Delete(ctx context.Context, key string) error {
	if s.del != nil {
		return s.del
	}
	return s.StorageBackend.Delete(ctx, key)
}

// barrierRefuser refuses the barriers refused names and lets the wrapped
// provider answer for every other.
type barrierRefuser struct {
	seal.BarrierKeyProvider
	refused string
}

func (p *barrierRefuser) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	if req.Barrier == p.refused {
		return seal.BarrierKeyStrategy{}, &seal.BarrierKeyRefusedError{Barrier: req.Barrier, Reason: "pcr mismatch"}
	}
	return p.BarrierKeyProvider.BarrierStrategy(ctx, req)
}

// holdingProvider answers a request only once release is closed, after it has
// reported it on asked.
type holdingProvider struct {
	seal.BarrierKeyProvider
	asked, release chan struct{}
}

func (p *holdingProvider) BarrierStrategy(ctx context.Context, req seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	p.asked <- struct{}{}
	<-p.release
	return p.BarrierKeyProvider.BarrierStrategy(ctx, req)
}

// answeringProvider releases one fixed answer.
type answeringProvider struct{ strategy seal.BarrierKeyStrategy }

func (p answeringProvider) BarrierStrategy(context.Context, seal.BarrierKeyRequest) (seal.BarrierKeyStrategy, error) {
	return p.strategy, nil
}

func TestDatabaseBarrier_ResolvesThroughTheProvider(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.wantServing("ledger")
	want := seal.BarrierKeyRequest{
		Barrier: "database/acme/ledger", NodeID: keyedNode, StrategyID: keyedMode, KeyRef: keyedRef, Epoch: 1,
	}
	reqs := f.provider.Requests()
	if len(reqs) != 1 || reqs[0] != want {
		t.Fatalf("requests = %+v, want one %+v", reqs, want)
	}
	if got := f.provider.Device(want).Wraps(); got != 1 {
		t.Fatalf("the released device wrapped %d keys, want 1", got)
	}
	st := f.status("ledger").KeyProvider
	if st == nil || st.Outcome != string(seal.BarrierKeyReleased) || st.Custody != "owner" || st.AttemptedAt.IsZero() {
		t.Fatalf("key provider status = %+v", st)
	}
	// A barrier with no key reference reports none.
	if _, err := f.mgr.CreateWithCredentials(context.Background(), DatabaseConfig{
		Name: "plain", TenantID: keyedTenant, Backend: BackendFile, DataDir: t.TempDir(),
		Barrier: &DatabaseBarrierConfig{Enabled: true, Mode: BarrierModePassphrase},
	}, testCreds()); err != nil {
		t.Fatal(err)
	}
	if st := f.status("plain").KeyProvider; st != nil {
		t.Fatalf("key provider status without a key reference = %+v", st)
	}
	if n := len(f.provider.Requests()); n != 1 {
		t.Fatalf("the provider was asked %d times, want 1", n)
	}
}

func TestDatabaseBarrier_RestartUnsealsUnattended(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	f.wantSealed("ledger")
	if st := f.status("ledger").KeyProvider; st != nil {
		t.Fatalf("status before the first request = %+v, want none", st)
	}
	f.poll()
	f.wantServing("ledger")

	// A whole-node seal closes it; nothing opens it until the node barrier is
	// open again.
	asked := len(f.provider.Requests())
	if err := f.mgr.SealBarrierDatabases(); err != nil {
		t.Fatal(err)
	}
	f.poll()
	if err := f.system.Seal(); err != nil {
		t.Fatal(err)
	}
	f.poll()
	f.wantSealed("ledger")
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("a sealed node asked the provider %d times", n-asked)
	}
	if err := f.system.Unseal(context.Background(), seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	f.poll()
	f.wantServing("ledger")
}

func TestDatabaseBarrier_RefusedDatabaseLeavesOthersServing(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.create("orders")
	f.asked = &barrierRefuser{BarrierKeyProvider: f.provider, refused: "database/acme/ledger"}
	f.restart()
	f.poll()
	f.wantSealed("ledger")
	f.wantServing("orders")
}

func TestDatabaseBarrier_RaftDatabaseStillRefused(t *testing.T) {
	f := newKeyedNode(t)
	cfg := keyedDBConfig(t, "ledger")
	cfg.Backend = BackendRaft
	_, err := f.mgr.CreateWithCredentials(context.Background(), cfg, seal.Credentials{})
	var off *BarrierOffDataPathError
	if !errors.As(err, &off) {
		t.Fatalf("err = %v, want *BarrierOffDataPathError", err)
	}
	if n := len(f.provider.Requests()); n != 0 {
		t.Fatalf("the provider was asked %d times", n)
	}
}

// wantKeyRefRefused asserts err is the settings refusal, and that it left no
// barrier and asked for no key.
func (f *keyedNodeFixture) wantKeyRefRefused(name string, err error) {
	f.t.Helper()
	var refused *seal.KeyRefNotHonoredError
	if !errors.As(err, &refused) {
		f.t.Fatalf("err = %v, want *seal.KeyRefNotHonoredError", err)
	}
	if _, err := f.bm.BarrierStatus(name, keyedTenant); err == nil {
		f.t.Fatal("a barrier was registered")
	}
	if n := len(f.provider.Requests()); n != 0 {
		f.t.Fatalf("the provider was asked %d times", n)
	}
}

func TestDatabaseBarrier_KeyRefWithBuiltinStrategyRefused(t *testing.T) {
	for _, mode := range []string{"", BarrierModePassphrase} {
		t.Run("mode="+mode, func(t *testing.T) {
			f := newKeyedNode(t)
			cfg := &DatabaseBarrierConfig{Enabled: true, Mode: mode, KeyRef: keyedRef}
			store := seal.NewMemoryBackend()
			f.wantKeyRefRefused("ledger", f.bm.EnsureBarrier(context.Background(), "ledger", keyedTenant, cfg, store, testCreds()))
			f.wantKeyRefRefused("ledger", f.bm.RegisterBarrier("ledger", keyedTenant, cfg, store))
			if keys, err := store.List(context.Background(), ""); err != nil || len(keys) != 0 {
				t.Fatalf("barrier store = %v, %v, want empty", keys, err)
			}

			db := keyedDBConfig(t, "ledger")
			db.Barrier = cfg
			_, err := f.mgr.CreateWithCredentials(context.Background(), db, testCreds())
			f.wantKeyRefRefused("ledger", err)
		})
	}
}

func TestEnsureBarrier_ShamirWithKeyRefRefused(t *testing.T) {
	f := newKeyedNode(t)
	cfg := &DatabaseBarrierConfig{Enabled: true, Mode: BarrierModeShamir, SharesRequired: 2, SharesTotal: 2, KeyRef: keyedRef}
	f.wantKeyRefRefused("vault", f.bm.EnsureBarrier(context.Background(), "vault", keyedTenant, cfg, seal.NewMemoryBackend(), seal.Credentials{}))
	if f.bm.RequiresQuorum("vault", keyedTenant) {
		t.Fatal("a holder authority was left behind")
	}
}

func TestRegisterBarrier_ShamirWithKeyRefRefused(t *testing.T) {
	f := newKeyedNode(t)
	cfg := &DatabaseBarrierConfig{Enabled: true, Mode: BarrierModeShamir, SharesRequired: 2, SharesTotal: 2, KeyRef: keyedRef}
	f.wantKeyRefRefused("vault", f.bm.RegisterBarrier("vault", keyedTenant, cfg, seal.NewMemoryBackend()))
	if f.bm.RequiresQuorum("vault", keyedTenant) {
		t.Fatal("a holder authority was left behind")
	}
}

func TestRegisterBarrier_KeyRefDoesNotAskTheProvider(t *testing.T) {
	f := newKeyedNode(t)
	f.provider.TakeDown()
	cfg := &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: keyedRef}
	if err := f.bm.RegisterBarrier("ledger", keyedTenant, cfg, seal.NewMemoryBackend()); err != nil {
		t.Fatalf("RegisterBarrier with the provider down: %v", err)
	}
	st := f.status("ledger")
	if !st.Sealed || st.KeyProvider != nil {
		t.Fatalf("status = %+v, key provider %+v", st.BarrierStatus, st.KeyProvider)
	}
	if n := len(f.provider.Requests()); n != 0 {
		t.Fatalf("the provider was asked %d times", n)
	}
}

func TestManagerOpen_KeyRefProviderDownOpensSealed(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.provider.TakeDown()
	f.restart()
	f.wantSealed("ledger")

	clock := time.Now()
	f.bm.now = func() time.Time { return clock }
	f.poll()
	f.wantSealed("ledger")
	if st := f.status("ledger").KeyProvider; st == nil || st.Outcome != string(seal.BarrierKeyUnavailable) {
		t.Fatalf("status with the provider down = %+v", st)
	}
	// The next poll comes before the wait is over and asks nobody.
	asked := len(f.provider.Requests())
	f.provider.Allow()
	f.poll()
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("a poll inside the wait asked %d times", n-asked)
	}
	clock = clock.Add(unattendedRetryMin)
	f.poll()
	f.wantServing("ledger")
}

func TestDatabaseBarrier_UnsealWithKeyRefused(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	asked := len(f.provider.Requests())
	err := f.bm.UnsealDatabase(context.Background(), "ledger", keyedTenant, testCreds())
	var refused *ProviderBarrierKeyRefusedError
	if !errors.As(err, &refused) || refused.Name != "ledger" || !strings.Contains(err.Error(), "takes no key") {
		t.Fatalf("err = %v, want *ProviderBarrierKeyRefusedError for ledger", err)
	}
	f.wantSealed("ledger")
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("a refused key asked the provider %d times", n-asked)
	}

	// Nor is one taken at create, and the refused create leaves no barrier.
	if _, err := f.mgr.CreateWithCredentials(context.Background(), keyedDBConfig(t, "orders"), testCreds()); !errors.As(err, &refused) {
		t.Fatalf("create with a key = %v, want *ProviderBarrierKeyRefusedError", err)
	}
	if _, err := f.bm.BarrierStatus("orders", keyedTenant); err == nil {
		t.Fatal("the refused create left a barrier")
	}
}

func TestDatabaseBarrier_UnsealWithoutKeyAsksTheProvider(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	f.provider.Refuse("pcr mismatch")
	var refused *seal.BarrierKeyRefusedError
	if err := f.ownerUnseal("ledger"); !errors.As(err, &refused) {
		t.Fatalf("unseal while refused = %v, want *seal.BarrierKeyRefusedError", err)
	}
	f.wantSealed("ledger")
	f.provider.Allow()
	if err := f.ownerUnseal("ledger"); err != nil {
		t.Fatal(err)
	}
	f.wantServing("ledger")

	// An open barrier is not asked for again.
	asked := len(f.provider.Requests())
	if err := f.ownerUnseal("ledger"); !errors.Is(err, seal.ErrAlreadyUnsealed) {
		t.Fatalf("second unseal = %v, want seal.ErrAlreadyUnsealed", err)
	}
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("the unseal of an open barrier asked %d times", n-asked)
	}
}

func TestDatabaseBarrier_StatusRefusedAndUnavailableDiffer(t *testing.T) {
	f := newKeyedNode(t)
	f.provider.SetCustody(seal.CustodyPlatform)
	f.create("ledger")
	if err := f.ownerSeal("ledger"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		set  func()
		want seal.BarrierKeyOutcome
	}{
		{func() { f.provider.Refuse("pcr mismatch") }, seal.BarrierKeyRefused},
		{f.provider.TakeDown, seal.BarrierKeyUnavailable},
	} {
		c.set()
		if err := f.ownerUnseal("ledger"); err == nil {
			t.Fatalf("%s: unseal succeeded", c.want)
		}
		st := f.status("ledger").KeyProvider
		if st == nil || st.Outcome != string(c.want) || st.Custody != "platform" || st.AttemptedAt.IsZero() {
			t.Fatalf("status = %+v, want outcome %q, custody platform and a time", st, c.want)
		}
	}
}

func TestDatabaseBarrier_StatusNoProviderDetail(t *testing.T) {
	const reason = "measurement 9f3c does not match policy 7"
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	f.provider.Refuse(reason)
	err := f.ownerUnseal("ledger")
	if err == nil || strings.Contains(err.Error(), reason) {
		t.Fatalf("err = %v, want a refusal without the provider's reason", err)
	}
	var refused *seal.BarrierKeyRefusedError
	if !errors.As(err, &refused) || refused.Reason != "" {
		t.Fatalf("the refusal carries the reason %q", refused.Reason)
	}
	out, err := json.Marshal(f.status("ledger"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(out), `"outcome":"refused"`) || strings.Contains(string(out), reason) {
		t.Fatalf("status = %s", out)
	}
	if !strings.Contains(f.logs.String(), reason) {
		t.Fatal("the node's log does not hold the provider's reason")
	}

	f.provider.TakeDown()
	if err := f.ownerUnseal("ledger"); err == nil || strings.Contains(err.Error(), sealtest.ErrKeyProviderDown.Error()) {
		t.Fatalf("err = %v, want an outage without its cause", err)
	}
	if !strings.Contains(f.logs.String(), sealtest.ErrKeyProviderDown.Error()) {
		t.Fatal("the node's log does not hold the cause of the outage")
	}
}

func TestDatabaseBarrier_OwnerSealedStaysSealedAfterRestart(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.create("orders")
	if err := f.ownerSeal("ledger"); err != nil {
		t.Fatal(err)
	}
	f.poll()
	f.wantSealed("ledger")

	f.restart()
	asked := len(f.provider.Requests())
	f.poll()
	f.wantSealed("ledger")
	f.wantServing("orders")
	for _, req := range f.provider.Requests()[asked:] {
		if req.Barrier != "database/acme/orders" {
			t.Fatalf("the provider was asked for %s", req.Barrier)
		}
	}
	data, err := f.record("ledger")
	if err != nil {
		t.Fatal(err)
	}
	var rec ownerSealRecord
	if err := json.Unmarshal(data, &rec); err != nil || rec.Principal != "alice" || rec.PrincipalTenant != keyedTenant || rec.SealedAt.IsZero() {
		t.Fatalf("record = %+v, %v", rec, err)
	}
	// Dropping the database drops its record.
	if err := f.mgr.Drop(context.Background(), "ledger"); err != nil {
		t.Fatal(err)
	}
	f.wantRecord("ledger", false)
}

func TestDatabaseBarrier_OwnerUnsealClearsTheRecord(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	if err := f.ownerSeal("ledger"); err != nil {
		t.Fatal(err)
	}
	f.restart()
	f.wantRecord("ledger", true)

	// A record that cannot be deleted closes the barrier again.
	f.bm.ownerSeals = &faultyRecords{StorageBackend: f.system, del: errRecordFault}
	if err := f.ownerUnseal("ledger"); !errors.Is(err, errRecordFault) {
		t.Fatalf("unseal with a failing delete = %v", err)
	}
	f.wantSealed("ledger")
	f.wantRecord("ledger", true)

	f.bm.ownerSeals = f.system
	if err := f.ownerUnseal("ledger"); err != nil {
		t.Fatal(err)
	}
	f.wantServing("ledger")
	f.wantRecord("ledger", false)
	f.restart()
	f.poll()
	f.wantServing("ledger")
}

func TestDatabaseBarrier_OwnerSealRecordWriteFailsLeavesUnsealed(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.bm.ownerSeals = &faultyRecords{StorageBackend: f.system, put: errRecordFault}
	var failed *BarrierSealError
	if err := f.ownerSeal("ledger"); !errors.Is(err, errRecordFault) || !errors.As(err, &failed) {
		t.Fatalf("err = %v, want *BarrierSealError over the fault", err)
	}
	f.wantServing("ledger")
	f.wantRecord("ledger", false)

	// A seal that fails leaves the database open and no record.
	f.bm.ownerSeals = f.system
	err := f.bm.SealOwned(context.Background(), "ledger", keyedTenant, func() error { return errRecordFault })
	if !errors.Is(err, errRecordFault) {
		t.Fatalf("err = %v", err)
	}
	f.wantServing("ledger")
	f.wantRecord("ledger", false)
	if err := f.bm.SealOwned(context.Background(), "absent", keyedTenant, func() error { return nil }); !errors.As(err, &failed) {
		t.Fatalf("seal of an unknown database = %v", err)
	}
}

func TestDatabaseBarrier_OwnerSealDuringUnattendedUnseal(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	hold := &holdingProvider{BarrierKeyProvider: f.provider, asked: make(chan struct{}, 1), release: make(chan struct{})}
	f.asked = hold
	f.restart()

	done := make(chan struct{})
	go func() {
		defer close(done)
		f.poll()
	}()
	<-hold.asked
	// The request is out: a second poll makes no other.
	f.poll()
	if err := f.ownerSeal("ledger"); err != nil {
		t.Fatal(err)
	}
	close(hold.release)
	<-done
	f.wantSealed("ledger")
	f.wantRecord("ledger", true)
}

func TestDatabaseBarrier_OwnerSealRecordUnreadableStaysSealed(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	asked := len(f.provider.Requests())

	f.bm.ownerSeals = &faultyRecords{StorageBackend: f.system, get: errRecordFault}
	f.poll()
	f.wantSealed("ledger")
	if st := f.status("ledger").KeyProvider; st == nil || st.Outcome != ownerSealUnreadable {
		t.Fatalf("status = %+v, want outcome %q", st, ownerSealUnreadable)
	}

	// So does one that does not decode.
	f.bm.ownerSeals = f.system
	if err := f.system.Put(context.Background(), ownerSealPrefix+barrierKey("ledger", keyedTenant), []byte("{")); err != nil {
		t.Fatal(err)
	}
	f.poll()
	f.wantSealed("ledger")
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("the provider was asked %d times", n-asked)
	}
	// The owner's own unseal ends it.
	if err := f.ownerUnseal("ledger"); err != nil {
		t.Fatal(err)
	}
	f.wantServing("ledger")
	f.wantRecord("ledger", false)
}

// TestDatabaseBarrier_NodeSealDuringUnattendedUnseal: a key released after the
// node was sealed is discarded.
func TestDatabaseBarrier_NodeSealDuringUnattendedUnseal(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	hold := &holdingProvider{BarrierKeyProvider: f.provider, asked: make(chan struct{}, 1), release: make(chan struct{})}
	f.asked = hold
	f.restart()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.poll()
	}()
	<-hold.asked
	if err := f.mgr.SealBarrierDatabases(); err != nil {
		t.Fatal(err)
	}
	close(hold.release)
	<-done
	f.wantSealed("ledger")
}

// TestDatabaseBarrier_ClusterSealKeepsClosed: the cluster's seal record holds
// a barrier closed whatever the provider would release.
func TestDatabaseBarrier_ClusterSealKeepsClosed(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	asked := len(f.provider.Requests())
	refuse := true
	f.bm.SetUnsealGate(func(name, tenantID string) bool {
		return refuse && name == "ledger" && tenantID == keyedTenant
	})
	f.poll()
	f.wantSealed("ledger")
	if n := len(f.provider.Requests()); n != asked {
		t.Fatalf("the provider was asked %d times", n-asked)
	}

	// A record that lands as the key is applied closes the barrier again.
	refuse = false
	opened, sealed := false, false
	err := f.bm.unsealUnattended(context.Background(), "ledger", keyedTenant,
		func() { opened, refuse = true, true }, func() { sealed = true })
	if err != nil || !opened || !sealed || !f.status("ledger").Sealed {
		t.Fatalf("err = %v, opened %v, sealed %v, status %+v", err, opened, sealed, f.status("ledger"))
	}
}

// TestDatabaseBarrier_ReleaseMustMatchTheConfiguration: a released strategy
// that is not the one configured, needs a credential, or keeps the key in
// plain memory makes no barrier.
func TestDatabaseBarrier_ReleaseMustMatchTheConfiguration(t *testing.T) {
	device := func(id seal.StrategyID) seal.SealingStrategy {
		d, err := sealtest.NewDeviceStrategy(id)
		if err != nil {
			t.Fatal(err)
		}
		return d
	}
	for name, answer := range map[string]seal.BarrierKeyStrategy{
		"other strategy": {Strategy: device("other"), Credential: seal.CredentialNone, Custody: seal.CustodyOwner},
		"credential":     {Strategy: device(keyedMode), Credential: seal.CredentialPassphrase, Custody: seal.CustodyOwner},
		"unprotected":    {Strategy: seal.NewDeferredSoftwareStrategy(), Credential: seal.CredentialNone, Custody: seal.CustodyOwner},
		"none":           {},
	} {
		t.Run(name, func(t *testing.T) {
			f := newKeyedNode(t)
			bm, err := NewDatabaseBarrierManager(testBarrierLogger(), f.system,
				WithBarrierKeyProvider(answeringProvider{answer}, keyedNode))
			if err != nil {
				t.Fatal(err)
			}
			store := seal.NewMemoryBackend()
			cfg := &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: keyedRef}
			err = bm.EnsureBarrier(context.Background(), "ledger", keyedTenant, cfg, store, seal.Credentials{})
			var failed *BarrierCreateError
			if !errors.As(err, &failed) {
				t.Fatalf("err = %v, want *BarrierCreateError", err)
			}
			if _, err := bm.BarrierStatus("ledger", keyedTenant); err == nil {
				t.Fatal("the failed create left a barrier")
			}
			if keys, err := store.List(context.Background(), ""); err != nil || len(keys) != 0 {
				t.Fatalf("barrier store = %v, %v, want empty", keys, err)
			}
		})
	}
}

// TestDatabaseBarrier_DefaultProviderHonorsNoKeyRef: a node with no provider
// of its own refuses a key reference.
func TestDatabaseBarrier_DefaultProviderHonorsNoKeyRef(t *testing.T) {
	bm := newTestBarrierManager(t)
	cfg := &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: keyedRef}
	err := bm.EnsureBarrier(context.Background(), "ledger", keyedTenant, cfg, seal.NewMemoryBackend(), seal.Credentials{})
	var refused *seal.KeyRefNotHonoredError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want *seal.KeyRefNotHonoredError", err)
	}
}

// TestDatabaseBarrier_ChangedKeyRefRefused: a barrier's key reference is
// fixed, as its strategy is.
func TestDatabaseBarrier_ChangedKeyRefRefused(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	var fixed *BarrierMigrationNotSupportedError
	if err := f.mgr.UpdateBarrier("ledger", &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: "other"}); !errors.As(err, &fixed) {
		t.Fatalf("a changed key reference = %v, want *BarrierMigrationNotSupportedError", err)
	}
	var refused *seal.KeyRefNotHonoredError
	if err := f.mgr.UpdateBarrier("ledger", &DatabaseBarrierConfig{Enabled: true, Mode: BarrierModePassphrase, KeyRef: keyedRef}); !errors.As(err, &refused) {
		t.Fatalf("a built-in mode with a key reference = %v, want *seal.KeyRefNotHonoredError", err)
	}
	if err := f.mgr.UpdateBarrier("ledger", &DatabaseBarrierConfig{Enabled: true, Mode: keyedMode, KeyRef: keyedRef}); err != nil {
		t.Fatalf("the unchanged configuration = %v", err)
	}
}

// TestKeyedBarrier_WaitDoublesToItsBound: each failure doubles the wait up to
// a minute, and a success forgets them.
// TestProviderStrategy_AsksTheProviderToUnseal: the strategy a reopened
// barrier is registered with asks the provider when the registry unseals
// through it, and makes no key itself.
func TestProviderStrategy_AsksTheProviderToUnseal(t *testing.T) {
	ctx := context.Background()
	f := newKeyedNode(t)
	f.create("ledger")
	f.restart()
	key := barrierKey("ledger", keyedTenant)
	p := &providerStrategy{mgr: f.bm, barrier: f.bm.keyedBarrierOf(key)}
	if p.ID() != keyedMode || !p.Available() || !p.HardwareBacked() || p.Close() != nil {
		t.Fatalf("strategy %q: available %v, hardware %v", p.ID(), p.Available(), p.HardwareBacked())
	}
	var refused *seal.KeyRefNotHonoredError
	if _, err := p.SealRootKey(ctx, make([]byte, 32), seal.Credentials{}); !errors.As(err, &refused) {
		t.Fatalf("SealRootKey = %v, want *seal.KeyRefNotHonoredError", err)
	}
	if enc, err := p.BarrierEncryptor(ctx, nil); enc != nil || err != nil {
		t.Fatalf("encryptor before a release = %v, %v", enc, err)
	}
	f.provider.TakeDown()
	var down *seal.BarrierKeyUnavailableError
	if err := f.bm.registry.UnsealTenant(ctx, key, seal.Credentials{}); !errors.As(err, &down) {
		t.Fatalf("unseal with the provider down = %v", err)
	}
	f.provider.Allow()
	if err := f.bm.registry.UnsealTenant(ctx, key, seal.Credentials{}); err != nil {
		t.Fatal(err)
	}
	f.db("ledger").SetStatus(StatusOpen)
	f.wantServing("ledger")
}

// TestDatabaseBarrier_ReleasedKeyFailsInUse: a released device that fails to
// unwrap leaves the database sealed, and the next poll after the wait opens it.
func TestDatabaseBarrier_ReleasedKeyFailsInUse(t *testing.T) {
	f := newKeyedNode(t)
	f.create("ledger")
	device := f.provider.Device(f.provider.Requests()[0])
	f.restart()
	clock := time.Now()
	f.bm.now = func() time.Time { return clock }
	device.InjectFault(&seal.BarrierKeyUnavailableError{Barrier: "database/acme/ledger", Err: errRecordFault})
	f.poll()
	f.wantSealed("ledger")
	if st := f.status("ledger").KeyProvider; st == nil || st.Outcome != string(seal.BarrierKeyUnavailable) {
		t.Fatalf("status = %+v, want unavailable", st)
	}
	device.InjectFault(nil)
	clock = clock.Add(unattendedRetryMin)
	f.poll()
	f.wantServing("ledger")
}

func TestKeyedBarrier_WaitDoublesToItsBound(t *testing.T) {
	now := time.Unix(1000, 0)
	k := &keyedBarrier{}
	for i, want := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
		if !k.begin(now) || k.begin(now) {
			t.Fatalf("failure %d: begin did not mark one request", i)
		}
		k.end(now, true)
		if got := k.next.Sub(now); got != want*time.Second {
			t.Fatalf("wait after failure %d = %v, want %v", i+1, got, want*time.Second)
		}
		now = k.next
	}
	k.begin(now)
	k.end(now, false)
	if k.failures != 0 || !k.begin(now) {
		t.Fatal("a success did not forget the failures")
	}
	// A late answer does not replace that of a later request.
	first, second := k.ask(now), k.ask(now)
	k.answer(second, seal.BarrierKeyReleased, seal.CustodyOwner)
	k.answer(first, seal.BarrierKeyRefused, seal.CustodyNone)
	if st := k.status(); st.Outcome != string(seal.BarrierKeyReleased) {
		t.Fatalf("status = %+v", st)
	}
}
