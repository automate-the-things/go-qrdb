// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// recodeLogs is a goroutine-safe log sink: the credential service logs from
// its own goroutines.
type recodeLogs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *recodeLogs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *recodeLogs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// newRecodeCredentialService builds the credential service the way
// initSealSubsystem does (the barrier strategy, the system barrier as the
// legacy store) and binds it to replicated from b, as lifecycle.BuildServices
// does on a data plane that encrypts at rest (BindStoreFrom with the system
// barrier as the source). The move writes its source identity,
// __sys:credential-layout-source/id, through b.
func newRecodeCredentialService(t *testing.T, b *seal.StorageBarrier, replicated credentials.Store, logger *slog.Logger) (*credentials.CredentialService, error) {
	t.Helper()
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: "barrier"}, nil, logger,
		credentials.WithLegacyStore(b))
	if err != nil {
		t.Fatalf("NewCredentialService: %v", err)
	}
	return svc, svc.BindStoreFrom(context.Background(), replicated, b)
}

// recodeBarrierRecords lists every record b can read in its backend, the
// root key aside: the records a system migration must leave readable under
// the new key.
func recodeBarrierRecords(t *testing.T, b *seal.StorageBarrier) []string {
	t.Helper()
	ctx := context.Background()
	keys, err := b.List(ctx, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	var recs []string
	for _, k := range keys {
		if strings.HasPrefix(k, b.RootKeyPath()) {
			continue
		}
		if v, gerr := b.Get(ctx, k); gerr == nil {
			clear(v)
			recs = append(recs, k)
		}
	}
	return recs
}

// TestRecodeSystemBarrier_ReencryptsEveryBarrierRecord is the daemon twin of
// sdk/go/node TestMigrateEncryption_ReencryptsEveryBarrierRecord: with the
// credential service's layout records written through the system barrier
// into the seal store (the barrier's backend), recodeSystemBarrier moves the
// barrier to a keyed strategy, and after a reopen every record of that
// backend reads back through the keyed barrier and the credential service
// binds and serves the credential written before the migration (invariant
// M3: no record is left under the retired key).
func TestRecodeSystemBarrier_ReencryptsEveryBarrierRecord(t *testing.T) {
	ctx := context.Background()
	logs := &recodeLogs{}
	logger := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	sealDir := filepath.Join(t.TempDir(), "seal")
	store, retirer, err := sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("open the seal store: %v", err)
	}
	source := newRecodeSourceBarrierOn(t, seal.NewStorageAdapter(store))
	secrets := map[string]string{"alpha": "alpha-records-secret"}
	putRecodeSealStoreSecrets(t, source, secrets)
	// A credential the legacy layout held in the system barrier, moved into
	// the replicated store by the bind; the replicated store is the data
	// plane's KV, which the system migration does not touch.
	if err := source.Put(ctx, "credentials/db-pass", []byte("legacy-secret")); err != nil {
		t.Fatalf("Put legacy credential: %v", err)
	}
	replicated, err := credentials.NewKVStore(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("NewKVStore: %v", err)
	}
	svc, err := newRecodeCredentialService(t, source, replicated, logger)
	if err != nil {
		t.Fatalf("BindStore before the migration: %v", err)
	}
	if err := svc.StoreCredential(ctx, "before-migration", []byte("credential-one")); err != nil {
		t.Fatalf("StoreCredential before the migration: %v", err)
	}

	before := recodeBarrierRecords(t, source)
	var sawSource bool
	for _, k := range before {
		sawSource = sawSource || k == credentials.LayoutSourceKey
	}
	if !sawSource {
		t.Fatalf("the system barrier's backend does not hold %q (records: %v)", credentials.LayoutSourceKey, before)
	}
	t.Logf("barrier-written records: %v", before)

	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(),
		func() error { return retirer.Retire(ctx) }); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}
	_ = source.Close()
	_ = store.Close()

	// Reopen as a boot does: a fresh seal store, the keyed barrier unsealed
	// with the target's credentials.
	store, _, err = sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("reopen the seal store: %v", err)
	}
	assertRecodeSealStoreKeyed(t, seal.NewStorageAdapter(store), secrets)
	// assertRecodeSealStoreKeyed's barrier closed the store under it.
	store, _, err = sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("reopen the seal store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	backend := seal.NewStorageAdapter(store)
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("daemon-migrate-pw"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	keyed, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	t.Cleanup(func() { _ = keyed.Close() })
	if err := keyed.Unseal(ctx, seal.MustCredentials(ctx, []byte("daemon-migrate-pw"))); err != nil {
		t.Fatalf("Unseal keyed barrier: %v", err)
	}

	for _, k := range before {
		v, gerr := keyed.Get(ctx, k)
		if gerr != nil {
			t.Errorf("record %q is not readable under the migrated key: %v", k, gerr)
			continue
		}
		clear(v)
	}

	svc2, err := newRecodeCredentialService(t, keyed, replicated, logger)
	if err != nil {
		t.Fatalf("BindStore after the migration: %v", err)
	}
	buf, err := svc2.RetrieveCredentialBuffer(ctx, "before-migration")
	if err != nil {
		t.Fatalf("RetrieveCredentialBuffer after the migration: %v", err)
	}
	buf.Destroy()
	if err := svc2.StoreCredential(ctx, "after-migration", []byte("credential-two")); err != nil {
		t.Fatalf("StoreCredential after the migration: %v", err)
	}
	if strings.Contains(logs.String(), "did not finish") {
		t.Fatalf("a credential move or migration stopped after the system migration:\n%s", logs.String())
	}
}
