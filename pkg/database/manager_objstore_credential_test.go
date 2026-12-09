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

package database_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objmemory "github.com/jeremyhahn/go-objstore/pkg/memory"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// Slice 5 of docs/plans/1566.md: the credential proofs for the per-database
// objstore opener. Every test drives the production manager, factory and
// opener (objstoredb.NewBackendFactory); only the provider is a test one,
// added through objstore.RegisterProvider like any third-party provider.

const (
	credTestKey    = "AKIA-credential-proof-key"
	credTestSecret = "credential-proof-secret-value"
)

var credRecorderSeq atomic.Uint64

// credentialRecorder is a provider registered through objstore.RegisterProvider
// that keeps every credential handle pair it is given, so a test can show the
// handles held the referenced files while the provider configured and were
// destroyed afterwards. It serves one in-memory store across opens, as a real
// bucket outlives each open of it.
type credentialRecorder struct {
	name  string
	store objcommon.Storage

	mu   sync.Mutex
	fail error
	seen []objcommon.Credentials
	held []bool
}

func newCredentialRecorder(t *testing.T) *credentialRecorder {
	t.Helper()
	r := &credentialRecorder{
		name:  "qrdb-credential-recorder-" + strconv.FormatUint(credRecorderSeq.Add(1), 10),
		store: objmemory.New(),
	}
	if err := objstore.RegisterProvider(r.name, objstore.ProviderCredentials{Key: true, Secret: true}, r.open); err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	return r
}

func (r *credentialRecorder) open(settings map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) {
	held := false
	if creds.Key != nil && creds.Secret != nil && creds.Key.IsAlive() && creds.Secret.IsAlive() {
		_ = creds.Open(func(key, secret []byte) error {
			held = string(key) == credTestKey && string(secret) == credTestSecret
			return nil
		})
	}
	r.mu.Lock()
	r.seen = append(r.seen, creds)
	r.held = append(r.held, held)
	fail := r.fail
	r.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	if err := r.store.Configure(settings, creds); err != nil {
		return nil, err
	}
	return r.store, nil
}

func (r *credentialRecorder) setFail(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.fail = err
}

func (r *credentialRecorder) calls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.seen)
}

// requireDelivered fails unless the provider was opened at least min times,
// each open was given live handles holding the referenced files, and every
// handle is destroyed now. It returns the number of opens.
func (r *credentialRecorder) requireDelivered(t *testing.T, min int) int {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.seen) < min {
		t.Fatalf("provider opened %d times, want at least %d", len(r.seen), min)
	}
	for i, creds := range r.seen {
		if !r.held[i] {
			t.Fatalf("open %d: the provider was not given live handles holding the key and secret files", i+1)
		}
		requireHandlesDestroyed(t, creds)
	}
	return len(r.seen)
}

func requireHandlesDestroyed(t *testing.T, creds objcommon.Credentials) {
	t.Helper()
	if creds.Key == nil || creds.Secret == nil {
		t.Fatal("the provider was not given both handles")
	}
	if creds.Key.IsAlive() {
		t.Fatal("the key handle is still alive after the open returned")
	}
	if creds.Secret.IsAlive() {
		t.Fatal("the secret handle is still alive after the open returned")
	}
}

func writeCredFile(t *testing.T, name, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(value+"\n"), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

// setCredFileMode gives a credential file the mode a fault case injects.
func setCredFileMode(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatalf("chmod %s: %v", path, err)
	}
}

// credentialDB is an objstore database on provider referencing the key and
// secret files.
func credentialDB(name, provider, keyFile, secretFile string) database.DatabaseConfig {
	return database.DatabaseConfig{Name: name, Backend: database.BackendObjstore, Objstore: &database.DatabaseObjstoreConfig{
		Provider:   provider,
		KeyFile:    keyFile,
		SecretFile: secretFile,
	}}
}

func newCredentialManager(t *testing.T) (*database.Manager, string) {
	t.Helper()
	dataDir := t.TempDir()
	mgr := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr, dataDir
}

// requireNotCreated fails if a refused create left the database registered,
// in the catalog or on disk.
func requireNotCreated(t *testing.T, mgr *database.Manager, dataDir, name string) {
	t.Helper()
	if _, err := mgr.Get(name); err == nil {
		t.Fatalf("a refused create left %q registered", name)
	}
	if _, err := databasetest.Catalog(dataDir).Get(context.Background(), "", name); err == nil {
		t.Fatalf("a refused create left a catalog entry for %q", name)
	}
	dir := database.DatabaseScopedPath(filepath.Join(dataDir, "databases"), "", name)
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused create left the data directory %s (stat: %v)", dir, err)
	}
}

func requireNoCredentialValue(t *testing.T, err error) {
	t.Helper()
	for _, v := range []string{credTestKey, credTestSecret} {
		if strings.Contains(err.Error(), v) {
			t.Fatalf("error %q carries a credential value", err)
		}
	}
}

// Test 1: a created objstore database's provider is given both handles, each
// holding its file, and both are destroyed once the create returns.
func TestManager_ObjstoreDatabaseOpenDeliversCredentialHandles(t *testing.T) {
	rec := newCredentialRecorder(t)
	mgr, _ := newCredentialManager(t)

	db, err := mgr.Create(credentialDB("blobs", rec.name,
		writeCredFile(t, "key", credTestKey), writeCredFile(t, "secret", credTestSecret)))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	rec.requireDelivered(t, 1)

	// The store the handles opened serves the database.
	ctx := context.Background()
	if err := db.Backend().Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if got, err := db.Backend().Get(ctx, []byte("k")); err != nil || string(got) != "v" {
		t.Fatalf("Get = %q, %v; want v", got, err)
	}
}

// Test 2: a drop of a database whose backend is closed reopens the provider
// inside the reclaim with the same references. A reopen without them would
// pass on local and fail on every real provider.
func TestManager_ObjstoreDatabaseReclaimReopenDeliversCredentialHandles(t *testing.T) {
	rec := newCredentialRecorder(t)
	mgr, _ := newCredentialManager(t)
	ctx := context.Background()

	db, err := mgr.Create(credentialDB("blobs", rec.name,
		writeCredFile(t, "key", credTestKey), writeCredFile(t, "secret", credTestSecret)))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := db.Backend().Put(ctx, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	created := rec.requireDelivered(t, 1)

	// The drop opens the provider again (the reclaim's reopen of the closed
	// backend, and the owner marker's check and release): every one of those
	// opens is given the database's references, not the default chain.
	if err := mgr.Drop(ctx, "blobs"); err != nil {
		t.Fatalf("Drop: %v", err)
	}
	rec.requireDelivered(t, created+1)
}

// Test 3: a credential reference that cannot be used fails the create with
// its typed error, before the database is registered, cataloged or given a
// data directory, and before the provider is called.
func TestManager_ObjstoreDatabaseCredentialFileFailureFailsTheCreate(t *testing.T) {
	cases := []struct {
		name  string
		files func(t *testing.T) (key, secret, named string)
		check func(t *testing.T, err error, named string)
	}{
		{"missing file", func(t *testing.T) (string, string, string) {
			missing := filepath.Join(t.TempDir(), "absent")
			return writeCredFile(t, "key", credTestKey), missing, missing
		}, requireCredentialFileError},
		{"world-readable file", func(t *testing.T) (string, string, string) {
			secret := writeCredFile(t, "secret", credTestSecret)
			// World-readable is the fault this test injects: the create must refuse it.
			setCredFileMode(t, secret, 0o644)
			return writeCredFile(t, "key", credTestKey), secret, secret
		}, requireCredentialFileError},
		{"key without secret", func(t *testing.T) (string, string, string) {
			return writeCredFile(t, "key", credTestKey), "", ""
		}, func(t *testing.T, err error, _ string) {
			t.Helper()
			if !errors.Is(err, objstore.ErrCredentialKeyWithoutSecret) {
				t.Fatalf("Create = %v, want objstore.ErrCredentialKeyWithoutSecret", err)
			}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := newCredentialRecorder(t)
			mgr, dataDir := newCredentialManager(t)
			key, secret, named := tc.files(t)

			db, err := mgr.Create(credentialDB("blobs", rec.name, key, secret))
			if err == nil || db != nil {
				t.Fatalf("Create = %v, %v; want a refusal", db, err)
			}
			tc.check(t, err, named)
			requireNoCredentialValue(t, err)
			if n := rec.calls(); n != 0 {
				t.Fatalf("the provider was opened %d times with an unusable credential", n)
			}
			requireNotCreated(t, mgr, dataDir, "blobs")
		})
	}
}

func requireCredentialFileError(t *testing.T, err error, named string) {
	t.Helper()
	var fileErr *objstore.CredentialFileError
	if !errors.As(err, &fileErr) || fileErr.File != named {
		t.Fatalf("Create = %v, want *objstore.CredentialFileError naming %s", err, named)
	}
}

// Test 4: a credential written inline in the settings is refused, naming the
// setting and never echoing its value, and the provider is never called.
func TestManager_ObjstoreDatabaseRefusesACredentialInSettings(t *testing.T) {
	rec := newCredentialRecorder(t)
	mgr, dataDir := newCredentialManager(t)

	cfg := credentialDB("blobs", rec.name, "", "")
	cfg.Objstore.Settings = map[string]string{"secret_key": credTestSecret}
	db, err := mgr.Create(cfg)
	if err == nil || db != nil {
		t.Fatalf("Create = %v, %v; want a refusal", db, err)
	}
	var settingErr *objstore.CredentialSettingError
	if !errors.As(err, &settingErr) || settingErr.Setting != "secret_key" {
		t.Fatalf("Create = %v, want *objstore.CredentialSettingError naming secret_key", err)
	}
	requireNoCredentialValue(t, err)
	if n := rec.calls(); n != 0 {
		t.Fatalf("the provider's creator was called %d times with an inline credential", n)
	}
	requireNotCreated(t, mgr, dataDir, "blobs")
}

// Test 5: a reference the provider does not read is refused, not dropped:
// local reads no credential, so referencing one is a configuration error.
func TestManager_ObjstoreDatabaseRefusesCredentialsTheProviderIgnores(t *testing.T) {
	mgr, dataDir := newCredentialManager(t)
	root := filepath.Join(t.TempDir(), "objects")
	keyFile := writeCredFile(t, "key", credTestKey)

	cfg := credentialDB("blobs", "local", keyFile, writeCredFile(t, "secret", credTestSecret))
	cfg.Objstore.Settings = map[string]string{"path": root}
	db, err := mgr.Create(cfg)
	if err == nil || db != nil {
		t.Fatalf("Create = %v, %v; want a refusal, not a silent open", db, err)
	}
	var ignored *objstore.CredentialIgnoredError
	if !errors.As(err, &ignored) || ignored.Provider != "local" {
		t.Fatalf("Create = %v, want *objstore.CredentialIgnoredError for local", err)
	}
	requireNoCredentialValue(t, err)
	requireNotCreated(t, mgr, dataDir, "blobs")
}

var errProviderDown = errors.New("credential recorder: provider down")

// Test 6: a provider that fails to open still gets its handles destroyed, and
// the error carries no credential value.
func TestManager_ObjstoreDatabaseDestroysHandlesWhenTheProviderFails(t *testing.T) {
	rec := newCredentialRecorder(t)
	rec.setFail(errProviderDown)
	mgr, dataDir := newCredentialManager(t)

	db, err := mgr.Create(credentialDB("blobs", rec.name,
		writeCredFile(t, "key", credTestKey), writeCredFile(t, "secret", credTestSecret)))
	if err == nil || db != nil {
		t.Fatalf("Create = %v, %v; want the provider's failure", db, err)
	}
	if !errors.Is(err, errProviderDown) {
		t.Fatalf("Create = %v, want the provider's failure", err)
	}
	requireNoCredentialValue(t, err)
	rec.requireDelivered(t, 1)
	requireNotCreated(t, mgr, dataDir, "blobs")
}
