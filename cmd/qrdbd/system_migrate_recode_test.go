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

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/vfs"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb"
	"github.com/jeremyhahn/go-quicraft/pkg/logdb/waldb"
	quicraftseal "github.com/jeremyhahn/go-quicraft/pkg/seal"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/filesys"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/file"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// newRecodeSourceBarrier returns an initialised StrategyNone system barrier
// over an in-memory backend: the only source recodeSystemBarrier accepts.
func newRecodeSourceBarrier(t *testing.T) *seal.StorageBarrier {
	t.Helper()
	return newRecodeSourceBarrierOn(t, seal.NewMemoryBackend())
}

// newRecodeSourceBarrierOn is newRecodeSourceBarrier over the given backend, so
// a test can reopen the migrated root key from it.
func newRecodeSourceBarrierOn(t *testing.T, backend seal.StorageBackend) *seal.StorageBarrier {
	t.Helper()
	b, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if err := b.Initialize(context.Background(), seal.Credentials{}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

// writeRecodePebbleStore writes pairs into a Pebble store at dir encrypted by enc.
func writeRecodePebbleStore(t *testing.T, dir string, enc *atrest.Encryptor, pairs map[string]string) {
	t.Helper()
	opts := &pebble.Options{}
	opts.FS = pebblestore.WrapVFS(opts.FS, enc.Wrap)
	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("open pebble store %s: %v", dir, err)
	}
	for k, v := range pairs {
		if err := db.Set([]byte(k), []byte(v), pebble.Sync); err != nil {
			t.Fatalf("set %q: %v", k, err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close pebble store %s: %v", dir, err)
	}
}

// readRecodePebbleStore returns the value of key in the Pebble store at dir,
// decrypted by enc.
func readRecodePebbleStore(t *testing.T, dir string, enc *atrest.Encryptor, key string) string {
	t.Helper()
	opts := &pebble.Options{}
	opts.FS = pebblestore.WrapVFS(opts.FS, enc.Wrap)
	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("open pebble store %s: %v", dir, err)
	}
	defer func() { _ = db.Close() }()
	v, closer, err := db.Get([]byte(key))
	if err != nil {
		t.Fatalf("get %q: %v", key, err)
	}
	defer func() { _ = closer.Close() }()
	return string(v)
}

// writeRecodeFileStore writes pairs into a file store at dir encrypted by enc.
func writeRecodeFileStore(t *testing.T, dir string, enc *atrest.Encryptor, pairs map[string]string) {
	t.Helper()
	s, err := file.New(dir, file.WithEncryptor(enc))
	if err != nil {
		t.Fatalf("open file store %s: %v", dir, err)
	}
	for k, v := range pairs {
		if err := s.Set([]byte(k), []byte(v)); err != nil {
			t.Fatalf("set %q: %v", k, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close file store %s: %v", dir, err)
	}
}

// TestRecodeSystemBarrier_ReencryptsStores drives the full copy, verify and
// commit sequence over a Pebble store and a file store under both mechanisms:
// afterwards the source barrier holds the keyed root key, the staging and
// backup directories are gone, and the store data reads back under the keyed
// barrier once it is unsealed with the migration's credential.
func TestRecodeSystemBarrier_ReencryptsStores(t *testing.T) {
	for _, mech := range []seal.MigrationMechanism{seal.MechanismSwap, seal.MechanismInPlace} {
		t.Run(string(mech), func(t *testing.T) {
			ctx := context.Background()
			backend := seal.NewMemoryBackend()
			source := newRecodeSourceBarrierOn(t, backend)
			root := t.TempDir()
			pebbleDir := filepath.Join(root, "vector")
			fileDir := filepath.Join(root, "sm", "shard-1-replica-1")
			walDir := filepath.Join(root, "wal")
			if err := os.MkdirAll(walDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			srcEnc := atrest.New(source)
			writeRecodePebbleStore(t, pebbleDir, srcEnc, map[string]string{"k": "pebble-v"})
			writeRecodeFileStore(t, fileDir, srcEnc, map[string]string{"k": "file-v"})

			opts := validSystemMigrateOpts()
			opts.Mechanism = mech
			stores := service.MigrationStores{Pebble: []string{pebbleDir}, File: []string{fileDir}}
			if err := recodeSystemBarrier(ctx, source, stores, walDir, opts, nil); err != nil {
				t.Fatalf("recodeSystemBarrier: %v", err)
			}
			if got := source.ActiveStrategy(); got != seal.StrategyPassphrase {
				t.Fatalf("active strategy = %q, want %q", got, seal.StrategyPassphrase)
			}
			for _, dir := range []string{pebbleDir, fileDir, walDir} {
				if _, err := os.Stat(dir + database.KeyedDirSuffix); !os.IsNotExist(err) {
					t.Fatalf("staging dir for %s left behind: %v", dir, err)
				}
			}

			// Reboot onto the adopted root key, as the daemon does, with the
			// keyed strategy registered.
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
			if got := readRecodePebbleStore(t, pebbleDir, atrest.New(keyed), "k"); got != "pebble-v" {
				t.Fatalf("pebble value = %q, want %q", got, "pebble-v")
			}
		})
	}
}

// TestRecodeSystemBarrier_FailureRollsBack proves a failure after the journal
// is begun leaves it terminal: the source stays unencrypted, no staging
// directory survives, and a second migration is not wedged behind
// ErrMigrationInProgress.
func TestRecodeSystemBarrier_FailureRollsBack(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name   string
		stores func(t *testing.T, root string) service.MigrationStores
	}{
		{
			name: "pebble store unreadable",
			stores: func(t *testing.T, root string) service.MigrationStores {
				dir := filepath.Join(root, "vector")
				if err := os.WriteFile(dir, []byte("not a store"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				return service.MigrationStores{Pebble: []string{dir}}
			},
		},
		{
			name: "file store unreadable",
			stores: func(t *testing.T, root string) service.MigrationStores {
				dir := filepath.Join(root, "sm", "shard-1-replica-1")
				if err := os.MkdirAll(filepath.Dir(dir), 0o700); err != nil {
					t.Fatalf("MkdirAll: %v", err)
				}
				if err := os.WriteFile(dir, []byte("not a store"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				return service.MigrationStores{File: []string{dir}}
			},
		},
		{
			name: "write-ahead log unreadable",
			stores: func(t *testing.T, root string) service.MigrationStores {
				if err := os.WriteFile(filepath.Join(root, "wal"), []byte("not a wal"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
				return service.MigrationStores{}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := newRecodeSourceBarrier(t)
			root := t.TempDir()
			stores := tt.stores(t, root)
			walDir := filepath.Join(root, "wal")

			if err := recodeSystemBarrier(ctx, source, stores, walDir, validSystemMigrateOpts(), nil); err == nil {
				t.Fatal("recodeSystemBarrier succeeded, want an error")
			}
			if got := source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy after failure = %q, want %q", got, seal.StrategyNone)
			}
			for _, dir := range append(stores.Dirs(), walDir) {
				if _, err := os.Stat(dir + database.KeyedDirSuffix); !os.IsNotExist(err) {
					t.Fatalf("staging dir for %s left behind: %v", dir, err)
				}
			}
			if _, err := source.BeginMigration(ctx, validSystemMigrateOpts()); err != nil {
				t.Fatalf("BeginMigration after a failed recode: %v", err)
			}
		})
	}
}

// TestHandleSystemMigration_Recycle drives the boot loop's recycle with a live
// seal subsystem: it cancels the boot context, closes the member record (a
// close error is logged, not fatal), recodes the system stores and reports the
// outcome both on req.done and as its return, asking for a reboot only on
// success.
func TestHandleSystemMigration_Recycle(t *testing.T) {
	tests := []struct {
		name       string
		walIsFile  bool
		wantReboot bool
	}{
		{name: "commits and reboots", wantReboot: true},
		{name: "recode failure does not reboot", walIsFile: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dataDir := t.TempDir()
			walDir := filepath.Join(dataDir, "wal")
			if tt.walIsFile {
				if err := os.WriteFile(walDir, []byte("not a wal"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			} else if err := os.MkdirAll(walDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
			source := newRecodeSourceBarrier(t)
			req := &systemMigrationRequest{opts: validSystemMigrateOpts(), done: make(chan error, 1)}
			f := &startFlags{Config: qrdbconfig.Config{Raft: qrdbconfig.RaftConfig{DataDir: dataDir, SMType: "pebble"}, Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}}}
			bootCtx, bootCancel := context.WithCancel(context.Background())
			defer bootCancel()
			member := &countingCloser{err: errors.New("member record close failed")}

			// The data plane is quiesced through every handle the boot loop
			// holds; empty ones close cleanly and leave the recode to decide.
			raftReg := server.NewRaftBackendFactory(nil, 1, "", nil, nil, slog.Default())
			tenantReg := server.NewTenantHostRegistry(nil, nil, slog.Default())
			// A started server is stopped before the stores are recoded.
			srv := server.New(&qrdbconfig.Config{}, fakeAuthFactorKV{}, nil)
			if err := srv.Start(); err != nil {
				t.Fatalf("server Start: %v", err)
			}
			reboot, err := handleSystemMigration(req, f, srv, &lifecycle.Node{}, nil, raftReg, tenantReg,
				member, bootCancel, &sealSubsystem{SealBarrier: source})

			if reboot != tt.wantReboot {
				t.Fatalf("reboot = %v, want %v (err %v)", reboot, tt.wantReboot, err)
			}
			if (err == nil) != tt.wantReboot {
				t.Fatalf("err = %v, want error = %v", err, !tt.wantReboot)
			}
			if doneErr := <-req.done; !errors.Is(doneErr, err) {
				t.Fatalf("req.done = %v, want %v", doneErr, err)
			}
			if bootCtx.Err() == nil {
				t.Fatal("boot context was not cancelled")
			}
			if member.calls != 1 {
				t.Fatalf("member record Close calls = %d, want 1", member.calls)
			}
			wantStrategy := seal.StrategyNone
			if tt.wantReboot {
				wantStrategy = seal.StrategyPassphrase
			}
			if got := source.ActiveStrategy(); got != wantStrategy {
				t.Fatalf("active strategy = %q, want %q", got, wantStrategy)
			}
		})
	}
}

// errRecodeBackendPut is the write failure recodeFailingBackend injects.
var errRecodeBackendPut = errors.New("injected backend put failure")

// recodeFailingBackend is a seal backend that fails the failAt-th Put to key,
// counting from the first Put after arm. Every other operation reaches the
// wrapped backend.
type recodeFailingBackend struct {
	seal.StorageBackend
	key    string
	failAt int
	armed  bool
	puts   int
}

func (b *recodeFailingBackend) Put(ctx context.Context, key string, value []byte) error {
	if b.armed && key == b.key {
		b.puts++
		if b.puts == b.failAt {
			return errRecodeBackendPut
		}
	}
	return b.StorageBackend.Put(ctx, key, value)
}

// TestRecodeSystemBarrier_BackendWriteFailure fails, in turn, each journal
// checkpoint the recode writes before the commit and the adoption of the
// keyed root key: every one surfaces the backend's error and none leaves the
// source barrier keyed.
func TestRecodeSystemBarrier_BackendWriteFailure(t *testing.T) {
	const rootKeyPath = "system/root-key"
	tests := []struct {
		name   string
		key    string
		failAt int
	}{
		{name: "pending checkpoint", key: rootKeyPath + ".migration", failAt: 2},
		{name: "copying checkpoint", key: rootKeyPath + ".migration", failAt: 3},
		{name: "staged snapshots checkpoint", key: rootKeyPath + ".migration", failAt: 4},
		{name: "staged records checkpoint", key: rootKeyPath + ".migration", failAt: 5},
		{name: "verifying checkpoint", key: rootKeyPath + ".migration", failAt: 6},
		{name: "committing checkpoint", key: rootKeyPath + ".migration", failAt: 7},
		{name: "root key adoption", key: rootKeyPath, failAt: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			backend := &recodeFailingBackend{StorageBackend: seal.NewMemoryBackend(), key: tt.key, failAt: tt.failAt}
			source := newRecodeSourceBarrierOn(t, backend)
			backend.armed = true
			walDir := filepath.Join(t.TempDir(), "wal")
			if err := os.MkdirAll(walDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}

			err := recodeSystemBarrier(context.Background(), source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil)
			if !errors.Is(err, errRecodeBackendPut) {
				t.Fatalf("err = %v, want %v", err, errRecodeBackendPut)
			}
			if got := source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy = %q, want %q", got, seal.StrategyNone)
			}
		})
	}
}

// putRecodeSealStoreSecrets stores secrets through a seal store on b.
func putRecodeSealStoreSecrets(t *testing.T, b *seal.StorageBarrier, secrets map[string]string) {
	t.Helper()
	store, err := seal.NewSealStore(b, seal.SealStoreDefaultPrefix, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewSealStore: %v", err)
	}
	for name, value := range secrets {
		if err := store.Put(context.Background(), name, []byte(value)); err != nil {
			t.Fatalf("Put %q: %v", name, err)
		}
	}
}

// assertRecodeSealStoreSecrets reads every secret back through a seal store
// on b.
func assertRecodeSealStoreSecrets(t *testing.T, b *seal.StorageBarrier, secrets map[string]string) {
	t.Helper()
	store, err := seal.NewSealStore(b, seal.SealStoreDefaultPrefix, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("NewSealStore: %v", err)
	}
	for name, want := range secrets {
		got, err := store.Get(context.Background(), name)
		if err != nil {
			t.Fatalf("Get %q: %v", name, err)
		}
		if string(got) != want {
			t.Fatalf("secret %q = %q, want %q", name, got, want)
		}
	}
	names, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(names) != len(secrets) {
		t.Fatalf("List = %v, want %d names", names, len(secrets))
	}
}

// TestRecodeSystemBarrier_MigratesSealStore proves enable-encryption
// re-encrypts the seal store: after the recode the keyed barrier reads every
// secret back, the raw backend holds no plaintext copy and no staged record is
// left behind.
func TestRecodeSystemBarrier_MigratesSealStore(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := newRecodeSourceBarrierOn(t, backend)
	secrets := map[string]string{"alpha": "alpha-plaintext-secret", "beta": "beta-plaintext-secret"}
	putRecodeSealStoreSecrets(t, source, secrets)
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}

	for name, value := range secrets {
		raw, err := backend.Get(ctx, seal.SealStoreDefaultPrefix+name)
		if err != nil {
			t.Fatalf("raw Get %q: %v", name, err)
		}
		if bytes.Contains(raw, []byte(value)) {
			t.Fatalf("raw record %q still holds the plaintext", name)
		}
	}
	staged, err := backend.List(ctx, sealretire.StagingPrefix)
	if err != nil {
		t.Fatalf("List staged: %v", err)
	}
	if len(staged) != 0 {
		t.Fatalf("staged records left behind: %v", staged)
	}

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
	assertRecodeSealStoreSecrets(t, keyed, secrets)
}

// TestRecodeSystemBarrier_SealStoreFailureKeepsSource proves a recode that
// fails before the commit leaves every seal-store secret readable on the none
// source and discards the staged keyed records.
func TestRecodeSystemBarrier_SealStoreFailureKeepsSource(t *testing.T) {
	const rootKeyPath = "system/root-key"
	tests := []struct {
		name   string
		key    string
		failAt int
		// staged is whether the staged keyed records survive: past the
		// committing checkpoint they are kept as the roll-forward copy.
		staged bool
	}{
		{name: "staging write", key: sealretire.StagingPrefix + seal.SealStoreDefaultPrefix + "beta", failAt: 1},
		{name: "seal-store journal checkpoint", key: rootKeyPath + ".migration", failAt: 5},
		{name: "verifying checkpoint", key: rootKeyPath + ".migration", failAt: 6},
		{name: "root key adoption", key: rootKeyPath, failAt: 1, staged: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			backend := &recodeFailingBackend{StorageBackend: seal.NewMemoryBackend(), key: tt.key, failAt: tt.failAt}
			source := newRecodeSourceBarrierOn(t, backend)
			secrets := map[string]string{"alpha": "alpha-secret", "beta": "beta-secret"}
			putRecodeSealStoreSecrets(t, source, secrets)
			backend.armed = true
			walDir := filepath.Join(t.TempDir(), "wal")
			if err := os.MkdirAll(walDir, 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}

			err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil)
			if !errors.Is(err, errRecodeBackendPut) {
				t.Fatalf("err = %v, want %v", err, errRecodeBackendPut)
			}
			if got := source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy = %q, want %q", got, seal.StrategyNone)
			}
			assertRecodeSealStoreSecrets(t, source, secrets)
			staged, lerr := backend.List(ctx, sealretire.StagingPrefix)
			if lerr != nil {
				t.Fatalf("List staged: %v", lerr)
			}
			if got := len(staged) == len(secrets); got != tt.staged || (!tt.staged && len(staged) != 0) {
				t.Fatalf("staged records = %v, want kept = %v", staged, tt.staged)
			}
		})
	}
}

// errRecodeSealStoreCrash stands in for a crash past the commit point.
var errRecodeSealStoreCrash = errors.New("injected crash after the root key adoption")

// recodeListFaultFS fails List with errRecodeSealStoreCrash once armed.
type recodeListFaultFS struct {
	vfs.FS
	armed atomic.Bool
}

func (f *recodeListFaultFS) List(dir string) ([]string, error) {
	if f.armed.Load() {
		return nil, errRecodeSealStoreCrash
	}
	return f.FS.List(dir)
}

// assertRecodeSealStoreKeyed checks that every seal-store record on backend is
// keyed: no raw record holds its plaintext, no staged record is left, the
// migration journal is cleared, and the keyed barrier reads every secret.
func assertRecodeSealStoreKeyed(t *testing.T, backend seal.StorageBackend, secrets map[string]string) {
	t.Helper()
	ctx := context.Background()
	for name, value := range secrets {
		raw, err := backend.Get(ctx, seal.SealStoreDefaultPrefix+name)
		if err != nil {
			t.Fatalf("raw Get %q: %v", name, err)
		}
		if bytes.Contains(raw, []byte(value)) {
			t.Fatalf("raw record %q still holds the plaintext", name)
		}
	}
	staged, err := backend.List(ctx, sealretire.StagingPrefix)
	if err != nil {
		t.Fatalf("List staged: %v", err)
	}
	if len(staged) != 0 {
		t.Fatalf("staged records left behind: %v", staged)
	}
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if err != nil {
		t.Fatalf("LoadMigrationJournalFrom: %v", err)
	}
	if j != nil {
		t.Fatalf("migration journal left behind at phase %q", j.Phase)
	}
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte("daemon-migrate-pw"))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	keyed, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, strategy)
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	defer func() { _ = keyed.Close() }()
	if err := keyed.Unseal(ctx, seal.MustCredentials(ctx, []byte("daemon-migrate-pw"))); err != nil {
		t.Fatalf("Unseal keyed barrier: %v", err)
	}
	assertRecodeSealStoreSecrets(t, keyed, secrets)
}

// setRecodeSealStoreCommitFault installs fault as the post-adoption hook for
// the test's duration.
func setRecodeSealStoreCommitFault(t *testing.T, fault func() error) {
	t.Helper()
	prev := sealStoreCommitFault
	sealStoreCommitFault = fault
	t.Cleanup(func() { sealStoreCommitFault = prev })
}

func TestRecodeSystemBarrier_SealStoreCrashAfterCommitRollsForwardAtBoot(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := newRecodeSourceBarrierOn(t, backend)
	secrets := map[string]string{"alpha": "alpha-crash-secret", "beta": "beta-crash-secret"}
	putRecodeSealStoreSecrets(t, source, secrets)
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	setRecodeSealStoreCommitFault(t, func() error { return errRecodeSealStoreCrash })

	err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil)
	if !errors.Is(err, errRecodeSealStoreCrash) {
		t.Fatalf("err = %v, want %v", err, errRecodeSealStoreCrash)
	}
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if err != nil || j == nil || !j.Committed() || !sealretire.JournalNamesSealStore(j) {
		t.Fatalf("journal after the crash = %+v (err %v), want a committed journal naming the seal store", j, err)
	}

	// The next boot: the recovery pass rolls the staged records forward.
	if err := database.RecoverInterruptedMigration(ctx, backend, "system/root-key", nil); err != nil {
		t.Fatalf("RecoverInterruptedMigration: %v", err)
	}
	assertRecodeSealStoreKeyed(t, backend, secrets)
}

// recodeAdoptFailure runs recodeSystemBarrier with AdoptMigratedRootKey
// failing past the commit point and returns the committed journal it leaves.
func recodeAdoptFailure(t *testing.T, backend seal.StorageBackend, secrets map[string]string) *seal.MigrationJournal {
	t.Helper()
	ctx := context.Background()
	source := newRecodeSourceBarrierOn(t, backend)
	putRecodeSealStoreSecrets(t, source, secrets)
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	prev := systemAdoptRootKeyFault
	systemAdoptRootKeyFault = func() error { return errRecodeSealStoreCrash }
	t.Cleanup(func() { systemAdoptRootKeyFault = prev })

	err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil)
	if !errors.Is(err, errRecodeSealStoreCrash) {
		t.Fatalf("err = %v, want %v", err, errRecodeSealStoreCrash)
	}
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if err != nil || j == nil || !j.Committed() || j.StagingRootKeyPath == "" {
		t.Fatalf("journal after the adopt failure = %+v (err %v), want a committed journal naming a staging root", j, err)
	}
	return j
}

func TestRecodeSystemBarrier_AdoptFailureKeepsStagingRootForBoot(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	secrets := map[string]string{"alpha": "alpha-adopt-secret", "beta": "beta-adopt-secret"}
	j := recodeAdoptFailure(t, backend, secrets)

	if blob, err := backend.Get(ctx, j.StagingRootKeyPath); err != nil || len(blob) == 0 {
		t.Fatalf("staging root key after the adopt failure: %d bytes, err %v; want it kept", len(blob), err)
	}

	// The next boot: the guard passes and the roll-forward adopts the staging
	// root, leaving every secret readable under the keyed barrier.
	if err := refuseCommittedJournalWithoutStagingRoot(ctx, backend, "system/root-key", j); err != nil {
		t.Fatalf("refuseCommittedJournalWithoutStagingRoot: %v", err)
	}
	if err := database.RecoverInterruptedMigration(ctx, backend, "system/root-key", nil); err != nil {
		t.Fatalf("RecoverInterruptedMigration: %v", err)
	}
	assertRecodeSealStoreKeyed(t, backend, secrets)
}

func TestRecoverInterruptedSystemMigration_RefusesMissingStagingRoot(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	secrets := map[string]string{"alpha": "alpha-orphan-secret", "beta": "beta-orphan-secret"}
	j := recodeAdoptFailure(t, backend, secrets)
	if err := backend.Delete(ctx, j.StagingRootKeyPath); err != nil {
		t.Fatalf("Delete staging root: %v", err)
	}

	err := refuseCommittedJournalWithoutStagingRoot(ctx, backend, "system/root-key", j)
	if !errors.Is(err, errMigrationStagingRootMissing) {
		t.Fatalf("err = %v, want %v", err, errMigrationStagingRootMissing)
	}
	kept, lerr := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if lerr != nil || kept == nil || !kept.Committed() {
		t.Fatalf("journal after the refusal = %+v (err %v), want it kept", kept, lerr)
	}
	for name, value := range secrets {
		raw, gerr := backend.Get(ctx, seal.SealStoreDefaultPrefix+name)
		if gerr != nil {
			t.Fatalf("raw Get %q: %v", name, gerr)
		}
		if !bytes.Contains(raw, []byte(value)) {
			t.Fatalf("live record %q was overwritten; the refusal must copy nothing", name)
		}
	}
}

func TestRecodeSystemBarrier_SealStoreCommitFailureKeepsJournal(t *testing.T) {
	ctx := context.Background()
	backend := &recodeFailingBackend{StorageBackend: seal.NewMemoryBackend(), key: seal.SealStoreDefaultPrefix + "alpha", failAt: 1}
	source := newRecodeSourceBarrierOn(t, backend)
	secrets := map[string]string{"alpha": "alpha-commit-secret", "beta": "beta-commit-secret"}
	putRecodeSealStoreSecrets(t, source, secrets)
	backend.armed = true
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil)
	if !errors.Is(err, errRecodeBackendPut) {
		t.Fatalf("err = %v, want %v", err, errRecodeBackendPut)
	}
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if err != nil {
		t.Fatalf("LoadMigrationJournalFrom: %v", err)
	}
	if j == nil || !j.Committed() || !sealretire.JournalNamesSealStore(j) {
		t.Fatalf("journal = %+v, want a committed journal naming the seal-store keyspace", j)
	}
}

var errRecodeSealStoreRetire = errors.New("injected seal-store retirement failure")

func TestRecodeSystemBarrier_SealStoreRetireFailureKeepsJournal(t *testing.T) {
	ctx := context.Background()
	backend := seal.NewMemoryBackend()
	source := newRecodeSourceBarrierOn(t, backend)
	putRecodeSealStoreSecrets(t, source, map[string]string{"alpha": "alpha-retire-secret", "beta": "beta-retire-secret"})
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	retire := func() error { return errRecodeSealStoreRetire }
	err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), retire)
	if !errors.Is(err, errRecodeSealStoreRetire) || !strings.Contains(err.Error(), "retire seal-store plaintext history") {
		t.Fatalf("err = %v, want %v under \"retire seal-store plaintext history\"", err, errRecodeSealStoreRetire)
	}
	j, err := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key")
	if err != nil {
		t.Fatalf("LoadMigrationJournalFrom: %v", err)
	}
	if j == nil || !j.Committed() || !sealretire.JournalNamesSealStore(j) {
		t.Fatalf("journal = %+v, want a committed journal naming the seal-store keyspace", j)
	}
}

// recodeDirPlaintext lists the files under dir holding any secret's plaintext.
func recodeDirPlaintext(t *testing.T, dir string, secrets map[string]string) []string {
	t.Helper()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open root %s: %v", dir, err)
	}
	defer func() { _ = root.Close() }()
	var hits []string
	err = fs.WalkDir(root.FS(), ".", func(path string, d fs.DirEntry, err error) error {
		// The open store compacts in the background, so a file listed by
		// the walk can be gone before it is read. A removed file holds no
		// surviving plaintext; skip it. Every other error stays fatal.
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		data, rerr := root.ReadFile(path)
		if rerr != nil {
			if errors.Is(rerr, fs.ErrNotExist) {
				return nil
			}
			return rerr
		}
		for _, value := range secrets {
			if bytes.Contains(data, []byte(value)) {
				hits = append(hits, filepath.Base(path))
				break
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}
	return hits
}

func TestRecodeSystemBarrier_SealStoreRetiresPlaintextHistory(t *testing.T) {
	ctx := context.Background()
	sealDir := filepath.Join(t.TempDir(), "seal")
	store, retirer, err := sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("openSealStore: %v", err)
	}
	backend := seal.NewStorageAdapter(store)
	source := newRecodeSourceBarrierOn(t, backend)
	large, probes := recodeLargeSecret()
	secrets := map[string]string{"alpha": "alpha-history-secret", "beta": "beta-history-secret", "large": large}
	// Several WAL rotations before the migration, so the plaintext sits in
	// more than one log and in tables; the last write stays in the live WAL.
	putRecodeSealStoreSecrets(t, source, map[string]string{"large": large})
	for i := 0; i < 3; i++ {
		if err := store.Flush(); err != nil {
			t.Fatalf("Flush: %v", err)
		}
		putRecodeSealStoreSecrets(t, source, secrets)
	}
	check := map[string]string{"alpha": secrets["alpha"], "beta": secrets["beta"]}
	for i, p := range probes {
		check[fmt.Sprintf("probe-%d", i)] = p
	}
	if hits := recodeDirPlaintext(t, sealDir, check); len(hits) < 2 {
		t.Fatalf("plaintext in %v before the migration, want it in several files: the check below proves little", hits)
	}
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), func() error { return retirer.Retire(ctx) }); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}
	// Every file, recycled-log candidates included, is read while the store
	// is still open (Retire returned only once the obsolete files were gone),
	// and again after Close.
	if hits := recodeDirPlaintext(t, sealDir, check); len(hits) != 0 {
		t.Fatalf("plaintext seal-store history survives in %v after the retirement", hits)
	}
	_ = source.Close()
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if hits := recodeDirPlaintext(t, sealDir, check); len(hits) != 0 {
		t.Fatalf("plaintext seal-store history survives in %v", hits)
	}

	reopened, _, err := sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	assertRecodeSealStoreKeyed(t, seal.NewStorageAdapter(reopened), secrets)
}

func TestRecoverInterruptedSystemMigration_RetiresUnderDurableMarker(t *testing.T) {
	ctx := context.Background()
	sealDir := filepath.Join(t.TempDir(), "seal")
	store, retirer, err := sealretire.Open(sealDir, nil)
	if err != nil {
		t.Fatalf("openSealStore: %v", err)
	}
	defer func() { _ = store.Close() }()
	backend := seal.NewStorageAdapter(store)
	source := newRecodeSourceBarrierOn(t, backend)
	large, probes := recodeLargeSecret()
	secrets := map[string]string{"alpha": "alpha-marker-secret", "large": large}
	putRecodeSealStoreSecrets(t, source, secrets)
	check := map[string]string{"alpha": secrets["alpha"]}
	for i, p := range probes {
		check[fmt.Sprintf("probe-%d", i)] = p
	}
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	// The migration crashes past the commit point, before the records are
	// copied and the plaintext retired: the journal is kept.
	setRecodeSealStoreCommitFault(t, func() error { return errRecodeSealStoreCrash })
	err = recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), func() error { return retirer.Retire(ctx) })
	if !errors.Is(err, errRecodeSealStoreCrash) {
		t.Fatalf("err = %v, want %v", err, errRecodeSealStoreCrash)
	}
	// The crash is a process exit: the migration's target barrier has closed
	// the store under it, so each simulated boot below reopens the seal store
	// as a real boot does.
	_ = source.Close()
	_ = store.Close()
	reboot := func(base filesys.FS) {
		t.Helper()
		_ = store.Close()
		store, retirer, err = sealretire.Open(sealDir, base)
		if err != nil {
			t.Fatalf("reopen the seal store: %v", err)
		}
		backend = seal.NewStorageAdapter(store)
	}

	// Boot 1: recovery clears the journal, then the retirement aborts: the
	// file system fails the listing of the store's files after the marker.
	listFault := &recodeListFaultFS{FS: vfs.Default}
	reboot(pebblestore.FromVFS(listFault))
	listFault.armed.Store(true)
	if err := recoverSystemMigration(ctx, backend, retirer, "system/root-key", nil); !errors.Is(err, errRecodeSealStoreCrash) {
		t.Fatalf("boot with a failing retirement: err = %v, want %v", err, errRecodeSealStoreCrash)
	}
	if j, _ := seal.LoadMigrationJournalFrom(ctx, backend, "system/root-key"); j != nil {
		t.Fatalf("journal at phase %q after recovery, want it cleared", j.Phase)
	}
	if owed, merr := retirer.Marked(); merr != nil || !owed {
		t.Fatalf("retirement marker after the failed retirement = %v (err %v), want it kept", owed, merr)
	}

	// Boot 2: the marker alone drives the retirement, then goes.
	// The reboot opens a fresh retirer on the default file system.
	reboot(nil)
	if err := recoverSystemMigration(ctx, backend, retirer, "system/root-key", nil); err != nil {
		t.Fatalf("boot after the failed retirement: %v", err)
	}
	if owed, merr := retirer.Marked(); merr != nil || owed {
		t.Fatalf("retirement marker after the retirement = %v (err %v), want it gone", owed, merr)
	}
	// Scan a closed store: an open one deletes obsolete files under the walk.
	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if hits := recodeDirPlaintext(t, sealDir, check); len(hits) != 0 {
		t.Fatalf("plaintext seal-store history survives in %v", hits)
	}
	reboot(nil)
	assertRecodeSealStoreKeyed(t, backend, secrets)
}

// recodeLargeSecret returns a 1 MiB incompressible text secret (larger than
// a WAL block) and probes cut from it at intervals: a record split across
// WAL blocks is not contiguous on disk, but each probe is.
func recodeLargeSecret() (string, []string) {
	var b strings.Builder
	seed := sha256.Sum256([]byte("large-history-secret"))
	for b.Len() < 1<<20 {
		seed = sha256.Sum256(seed[:])
		b.WriteString(hex.EncodeToString(seed[:]))
	}
	s := b.String()
	var probes []string
	for off := 0; off+48 <= len(s); off += 64 << 10 {
		probes = append(probes, s[off:off+48])
	}
	return s, probes
}

func TestRecodeSystemBarrier_EmptyWALCommits(t *testing.T) {
	ctx := context.Background()
	source := newRecodeSourceBarrier(t)
	walDir := filepath.Join(t.TempDir(), "wal")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}

	if err := recodeSystemBarrier(ctx, source, service.MigrationStores{}, walDir, validSystemMigrateOpts(), nil); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}
	if got := source.ActiveStrategy(); got != seal.StrategyPassphrase {
		t.Fatalf("active strategy = %q, want %q", got, seal.StrategyPassphrase)
	}
}

// writeRecodeWALSnapshot records, in the WAL at walDir, a snapshot of
// (shardID, replica 1) whose framed snapshot.dat under b lives in snapDir.
func writeRecodeWALSnapshot(t *testing.T, walDir, snapDir string, b *seal.StorageBarrier, shardID uint64, plain []byte) {
	t.Helper()
	const replicaID, snapshotIndex = uint64(1), uint64(5)
	if err := os.MkdirAll(snapDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	plainPath := filepath.Join(t.TempDir(), "plain.bin")
	if err := os.WriteFile(plainPath, plain, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	snapDat := filepath.Join(snapDir, database.SnapshotDataFile)
	if _, err := quicraft.ReencryptSnapshotFile(plainPath, snapDat,
		shardID, replicaID, snapshotIndex, nil, b.EpochBarrier()); err != nil {
		t.Fatalf("seed snapshot.dat: %v", err)
	}
	fi, err := os.Stat(snapDat)
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	db, err := waldb.Open(walDir, waldb.WithBarrier(b.EpochBarrier()))
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	defer func() { _ = db.Close() }()
	if err := db.SaveBootstrap(shardID, replicaID, logdb.Bootstrap{
		Addresses: map[uint64]string{replicaID: "127.0.0.1:1"}, Type: 7,
	}); err != nil {
		t.Fatalf("SaveBootstrap: %v", err)
	}
	if err := db.SaveSnapshot(shardID, replicaID, logdb.Snapshot{
		Index: snapshotIndex, Term: 1, Filepath: snapDir, FileSize: uint64(fi.Size()),
	}); err != nil {
		t.Fatalf("SaveSnapshot: %v", err)
	}
	if err := db.SaveState([]logdb.Update{{
		ShardID: shardID, ReplicaID: replicaID,
		State:   logdb.State{Term: 1, Vote: replicaID, Commit: snapshotIndex},
		Entries: []logdb.Entry{{Index: snapshotIndex + 1, Term: 1, Cmd: []byte("x")}},
	}}); err != nil {
		t.Fatalf("SaveState: %v", err)
	}
}

// A WAL snapshot outside every recoded store is staged as a keyed sibling and
// committed after the swaps; the sibling does not survive the commit.
func TestRecodeSystemBarrier_CommitsWALSnapshotOutsideStores(t *testing.T) {
	ctx := context.Background()
	source := newRecodeSourceBarrier(t)
	root := t.TempDir()
	pebbleDir := filepath.Join(root, "vector")
	walDir := filepath.Join(root, "wal")
	snapDir := filepath.Join(root, "snapshots", "shard-3", "snapshot-1")
	writeRecodePebbleStore(t, pebbleDir, atrest.New(source), map[string]string{"k": "v"})
	writeRecodeWALSnapshot(t, walDir, snapDir, source, 3, []byte("serialized-state-machine-bytes"))

	stores := service.MigrationStores{Pebble: []string{pebbleDir}}
	if err := recodeSystemBarrier(ctx, source, stores, walDir, validSystemMigrateOpts(), nil); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}
	snapDat := filepath.Join(snapDir, database.SnapshotDataFile)
	if _, err := os.Stat(snapDat); err != nil {
		t.Fatalf("committed snapshot.dat: %v", err)
	}
	if _, err := os.Stat(snapDat + database.SnapshotKeyedSuffix); !os.IsNotExist(err) {
		t.Fatalf("keyed snapshot sibling left behind: %v", err)
	}
	if got := source.ActiveStrategy(); got != seal.StrategyPassphrase {
		t.Fatalf("active strategy = %q, want %q", got, seal.StrategyPassphrase)
	}
}

// A WAL snapshot under a recoded store is re-encrypted into that store's keyed
// staging dir and goes live with the store's swap; no sibling is staged.
func TestRecodeSystemBarrier_SwapsWALSnapshotInsideStore(t *testing.T) {
	ctx := context.Background()
	source := newRecodeSourceBarrier(t)
	root := t.TempDir()
	storeDir := filepath.Join(root, "nodehost", "snapshots", "shard-1")
	walDir := filepath.Join(root, "wal")
	snapDir := filepath.Join(storeDir, "snapshot-1")
	fileDir := filepath.Join(root, "sm")
	writeRecodeFileStore(t, fileDir, atrest.New(source), map[string]string{"k": "v"})
	writeRecodePebbleStore(t, storeDir, atrest.New(source), map[string]string{"k": "v"})
	writeRecodeWALSnapshot(t, walDir, snapDir, source, 1, []byte("serialized-state-machine-bytes"))

	stores := service.MigrationStores{File: []string{fileDir}, Pebble: []string{storeDir}}
	if err := recodeSystemBarrier(ctx, source, stores, walDir, validSystemMigrateOpts(), nil); err != nil {
		t.Fatalf("recodeSystemBarrier: %v", err)
	}
	snapDat := filepath.Join(snapDir, database.SnapshotDataFile)
	if _, err := os.Stat(snapDat); err != nil {
		t.Fatalf("swapped snapshot.dat: %v", err)
	}
	if _, err := os.Stat(snapDat + database.SnapshotKeyedSuffix); !os.IsNotExist(err) {
		t.Fatalf("snapshot under a store staged a sibling: %v", err)
	}
}

func TestRecodeSystemBarrier_Errors(t *testing.T) {
	ctx := context.Background()
	tests := []struct {
		name   string
		source func(t *testing.T) *seal.StorageBarrier
		opts   seal.MigrationOptions
		want   error
	}{
		{
			name:   "nil source",
			source: func(*testing.T) *seal.StorageBarrier { return nil },
			opts:   validSystemMigrateOpts(),
			want:   service.ErrMigrationProviderUnavailable,
		},
		{
			name:   "none target",
			source: newRecodeSourceBarrier,
			opts: seal.MigrationOptions{
				TargetStrategy: seal.StrategyNone,
				Mechanism:      seal.MechanismSwap,
				Availability:   seal.AvailabilityQuiesced,
			},
			want: seal.ErrMigrationInvalidTarget,
		},
		{
			name:   "shamir target without a ceremony distributor",
			source: newRecodeSourceBarrier,
			opts: seal.MigrationOptions{
				TargetStrategy:  seal.StrategyShamir,
				Mechanism:       seal.MechanismSwap,
				Availability:    seal.AvailabilityQuiesced,
				ShamirThreshold: 2,
				ShamirTotal:     3,
			},
			want: seal.ErrCeremonyDistributorNotConfigured,
		},
		{
			name:   "keyed target with no system strategy",
			source: newRecodeSourceBarrier,
			opts: seal.MigrationOptions{
				TargetStrategy: seal.StrategyID("hsm-only"),
				Mechanism:      seal.MechanismSwap,
				Availability:   seal.AvailabilityQuiesced,
			},
			want: seal.ErrMigrationInvalidTarget,
		},
		{
			name:   "passphrase target without a passphrase",
			source: newRecodeSourceBarrier,
			opts: seal.MigrationOptions{
				TargetStrategy: seal.StrategyPassphrase,
				Mechanism:      seal.MechanismSwap,
				Availability:   seal.AvailabilityQuiesced,
			},
			want: quicraftseal.ErrEmptyCredentials,
		},
		{
			name: "migration already in progress",
			source: func(t *testing.T) *seal.StorageBarrier {
				b := newRecodeSourceBarrier(t)
				if _, err := b.BeginMigration(context.Background(), validSystemMigrateOpts()); err != nil {
					t.Fatalf("BeginMigration: %v", err)
				}
				return b
			},
			opts: validSystemMigrateOpts(),
			want: seal.ErrMigrationInProgress,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := recodeSystemBarrier(ctx, tt.source(t), service.MigrationStores{}, t.TempDir(), tt.opts, nil)
			if !errors.Is(err, tt.want) {
				t.Fatalf("err = %v, want %v", err, tt.want)
			}
		})
	}
}

// recodeHookBackend runs hook right after the nth write of key once armed, so
// a test damages the staged copies between two phases of the recode.
type recodeHookBackend struct {
	seal.StorageBackend
	key   string
	after int
	armed bool
	puts  int
	hook  func()
}

func (b *recodeHookBackend) Put(ctx context.Context, key string, value []byte) error {
	if err := b.StorageBackend.Put(ctx, key, value); err != nil {
		return err
	}
	if b.armed && key == b.key {
		b.puts++
		if b.puts == b.after {
			b.hook()
		}
	}
	return nil
}

// recodePhaseFixture is the node a phase failure is injected into: a Pebble
// store, a file store, a WAL with one snapshot outside both, and one seal
// store secret.
type recodePhaseFixture struct {
	backend   *recodeHookBackend
	source    *seal.StorageBarrier
	pebbleDir string
	fileDir   string
	walDir    string
	snapDir   string
}

// The journal checkpoints after which the recode verifies the staged copies,
// and after which it swaps them in.
const (
	recodeVerifyingPut  = 6
	recodeCommittingPut = 7
)

func newRecodePhaseFixture(t *testing.T, after int) *recodePhaseFixture {
	t.Helper()
	root := t.TempDir()
	fx := &recodePhaseFixture{
		backend: &recodeHookBackend{
			StorageBackend: seal.NewMemoryBackend(), key: "system/root-key.migration", after: after,
		},
		pebbleDir: filepath.Join(root, "vector"),
		fileDir:   filepath.Join(root, "sm"),
		walDir:    filepath.Join(root, "wal"),
		snapDir:   filepath.Join(root, "snapshots", "shard-3", "snapshot-1"),
	}
	fx.source = newRecodeSourceBarrierOn(t, fx.backend)
	writeRecodePebbleStore(t, fx.pebbleDir, atrest.New(fx.source), map[string]string{"k": "v"})
	writeRecodeFileStore(t, fx.fileDir, atrest.New(fx.source), map[string]string{"k": "v"})
	writeRecodeWALSnapshot(t, fx.walDir, fx.snapDir, fx.source, 3, []byte("serialized-state-machine-bytes"))
	putRecodeSealStoreSecrets(t, fx.source, map[string]string{"api-token": "s3cr3t"})
	return fx
}

// recode runs the migration with hook installed.
func (fx *recodePhaseFixture) recode(hook func()) error {
	fx.backend.hook, fx.backend.armed = hook, true
	stores := service.MigrationStores{Pebble: []string{fx.pebbleDir}, File: []string{fx.fileDir}}
	return recodeSystemBarrier(context.Background(), fx.source, stores, fx.walDir, validSystemMigrateOpts(), nil)
}

// TestRecodeSystemBarrier_VerifyFailureRollsBack loses a staged copy before
// the verify phase reads it: the migration fails there, the source stays the
// live barrier, and no staged copy survives.
func TestRecodeSystemBarrier_VerifyFailureRollsBack(t *testing.T) {
	tests := []struct {
		name string
		lose func(t *testing.T, fx *recodePhaseFixture)
		want string
	}{
		{
			name: "pebble store",
			lose: func(t *testing.T, fx *recodePhaseFixture) {
				if err := os.RemoveAll(fx.pebbleDir + database.KeyedDirSuffix); err != nil {
					t.Errorf("RemoveAll: %v", err)
				}
			},
			want: "verify re-encrypted store",
		},
		{
			name: "file store",
			lose: func(t *testing.T, fx *recodePhaseFixture) {
				if err := os.RemoveAll(fx.fileDir + database.KeyedDirSuffix); err != nil {
					t.Errorf("RemoveAll: %v", err)
				}
			},
			want: "verify re-encrypted file store",
		},
		{
			name: "seal store records",
			lose: func(t *testing.T, fx *recodePhaseFixture) {
				keys, err := fx.backend.List(context.Background(), sealretire.StagingPrefix)
				if err != nil || len(keys) == 0 {
					t.Errorf("staged records = %v, %v; want at least one", keys, err)
				}
				for _, key := range keys {
					if err := fx.backend.Delete(context.Background(), key); err != nil {
						t.Errorf("Delete %q: %v", key, err)
					}
				}
			},
			want: "verify re-encrypted system records",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newRecodePhaseFixture(t, recodeVerifyingPut)
			err := fx.recode(func() { tt.lose(t, fx) })
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := fx.source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy = %q, want %q", got, seal.StrategyNone)
			}
			for _, dir := range []string{fx.pebbleDir, fx.fileDir, fx.walDir} {
				if _, serr := os.Stat(dir + database.KeyedDirSuffix); !errors.Is(serr, fs.ErrNotExist) {
					t.Errorf("staged copy of %s survived the rollback: %v", dir, serr)
				}
			}
			if got := readRecodePebbleStore(t, fx.pebbleDir, atrest.New(fx.source), "k"); got != "v" {
				t.Fatalf("live store value = %q, want %q", got, "v")
			}
		})
	}
}

// TestRecodeSystemBarrier_CommitFailureKeepsJournal blocks one rename of the
// commit: the migration fails past the point of no return, so its committed
// journal and the staged root key stay for the next boot to roll forward.
func TestRecodeSystemBarrier_CommitFailureKeepsJournal(t *testing.T) {
	// A dangling link at the backup path: the store directory cannot be
	// renamed over something that is not a directory.
	blockSwap := func(t *testing.T, dir string) {
		if err := os.Symlink(filepath.Join(t.TempDir(), "absent"), dir+database.BackupDirSuffix); err != nil {
			t.Errorf("Symlink: %v", err)
		}
	}
	tests := []struct {
		name  string
		block func(t *testing.T, fx *recodePhaseFixture)
		want  string
	}{
		{
			name:  "store swap",
			block: func(t *testing.T, fx *recodePhaseFixture) { blockSwap(t, fx.pebbleDir) },
			want:  "swap store",
		},
		{
			name:  "write-ahead log swap",
			block: func(t *testing.T, fx *recodePhaseFixture) { blockSwap(t, fx.walDir) },
			want:  "swap write-ahead log",
		},
		{
			name: "snapshot commit",
			block: func(t *testing.T, fx *recodePhaseFixture) {
				live := filepath.Join(fx.snapDir, database.SnapshotDataFile)
				if err := os.Remove(live); err != nil {
					t.Errorf("Remove: %v", err)
				}
				if err := os.MkdirAll(filepath.Join(live, "occupied"), 0o700); err != nil {
					t.Errorf("MkdirAll: %v", err)
				}
			},
			want: "commit re-encrypted snapshots",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fx := newRecodePhaseFixture(t, recodeCommittingPut)
			err := fx.recode(func() { tt.block(t, fx) })
			if err == nil || !strings.Contains(err.Error(), tt.want) {
				t.Fatalf("err = %v, want %q", err, tt.want)
			}
			if got := fx.source.ActiveStrategy(); got != seal.StrategyNone {
				t.Fatalf("active strategy = %q, want %q", got, seal.StrategyNone)
			}
			journal, jerr := seal.LoadMigrationJournalFrom(context.Background(), fx.backend, "system/root-key")
			if jerr != nil {
				t.Fatalf("LoadMigrationJournalFrom: %v", jerr)
			}
			if journal == nil || !journal.Committed() {
				t.Fatalf("journal = %+v, want a committed one for the next boot", journal)
			}
			if blob, gerr := fx.backend.Get(context.Background(), journal.StagingRootKeyPath); gerr != nil || len(blob) == 0 {
				t.Fatalf("staged root key = %d bytes, %v; want it kept", len(blob), gerr)
			}
		})
	}
}

// TestRecodeSystemBarrier_UnreadableSourceRootKey proves a source barrier
// that cannot be unsealed again stops the migration before a journal exists.
func TestRecodeSystemBarrier_UnreadableSourceRootKey(t *testing.T) {
	backend := seal.NewMemoryBackend()
	source := newRecodeSourceBarrierOn(t, backend)
	if err := backend.Put(context.Background(), "system/root-key", []byte("not a root key")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	err := recodeSystemBarrier(context.Background(), source, service.MigrationStores{},
		filepath.Join(t.TempDir(), "wal"), validSystemMigrateOpts(), nil)
	if !errors.Is(err, seal.ErrCorruptRootKey) {
		t.Fatalf("err = %v, want %v", err, seal.ErrCorruptRootKey)
	}
	journal, jerr := seal.LoadMigrationJournalFrom(context.Background(), backend, "system/root-key")
	if jerr != nil || journal != nil {
		t.Fatalf("journal = %+v, %v; want none", journal, jerr)
	}
}
