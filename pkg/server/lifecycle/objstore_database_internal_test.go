// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble/v2/objstorage/remote"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/pebble/remotelsm"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

const (
	dbObjstoreTenant = "tenant-acme-7f3e"
	dbObjstoreName   = "orders-db-x9q"
)

// dbObjstoreFixture is a node data directory and an opener over its default
// local provider bucket, <node>/objstore.
type dbObjstoreFixture struct {
	nodeDir string
	opener  *DatabaseObjstoreOpener
}

func newDBObjstoreFixture(t *testing.T, enc *atrest.Encryptor) *dbObjstoreFixture {
	t.Helper()
	nodeDir := t.TempDir()
	return &dbObjstoreFixture{
		nodeDir: nodeDir,
		opener: NewDatabaseObjstoreOpener(nodeDir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return enc },
			nodeKeyTenantEncryptor(nodeDir)),
	}
}

// nodeKeyTenantEncryptor resolves every tenant to the node key, the
// placement of a tenant that is not barrier-bound; a barrier lookup fails.
func nodeKeyTenantEncryptor(nodeDir string) DatabaseObjstoreOption {
	isolation := func(context.Context, string) (tenant.IsolationType, error) { return tenant.IsolationPrefix, nil }
	return WithObjstoreTenantEncryptor(NewObjstoreTenantEncryptor(nodeDir, isolation, func(string) (*seal.TenantBarrier, error) {
		return nil, errors.New("a node-key tenant's barrier was looked up")
	}))
}

func (f *dbObjstoreFixture) bucketDir() string { return filepath.Join(f.nodeDir, "objstore") }

// dbObjstoreStore names a database whose data directory is a fresh temp dir.
func dbObjstoreStore(t *testing.T, name string) database.ObjstoreStore {
	t.Helper()
	return database.ObjstoreStore{TenantID: dbObjstoreTenant, Name: name, DataDir: filepath.Join(t.TempDir(), name)}
}

func openDBObjstore(t *testing.T, o *DatabaseObjstoreOpener, s database.ObjstoreStore) storage.Storage {
	t.Helper()
	stg, err := o.Open(s)
	if err != nil {
		t.Fatalf("Open %s: %v", s.Name, err)
	}
	return stg
}

// writeDBObjstore writes n keys, flushes them to SSTables on the bucket and
// closes the store.
func writeDBObjstore(t *testing.T, stg storage.Storage, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := stg.Set(objstoreLSMKey(i), []byte(objstoreLSMValue(i))); err != nil {
			t.Fatalf("Set %d: %v", i, err)
		}
	}
	flusher, ok := stg.(interface{ Flush() error })
	if !ok {
		t.Fatalf("%T has no Flush", stg)
	}
	if err := flusher.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func readBackDBObjstore(t *testing.T, stg storage.Storage, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		got, err := stg.Get(objstoreLSMKey(i))
		if err != nil {
			t.Fatalf("Get %d: %v", i, err)
		}
		if string(got) != objstoreLSMValue(i) {
			t.Fatalf("Get %d = %q, want %q", i, got, objstoreLSMValue(i))
		}
	}
}

// filesUnder returns every regular file under dir, relative to it, sorted.
// A missing dir has none.
func filesUnder(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type().IsRegular() {
			rel, relErr := filepath.Rel(dir, path)
			if relErr != nil {
				return relErr
			}
			out = append(out, filepath.ToSlash(rel))
		}
		return nil
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("walk %s: %v", dir, err)
	}
	sort.Strings(out)
	return out
}

// instanceOf reads the instance a database store's marker records.
func instanceOf(t *testing.T, s database.ObjstoreStore) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(s.DataDir, objstoreInstanceFile))
	if err != nil {
		t.Fatalf("read instance marker: %v", err)
	}
	return string(raw)
}

// objectsUnder returns the bucket's object names under prefix/.
func (f *dbObjstoreFixture) objectsUnder(t *testing.T, prefix string) []string {
	t.Helper()
	return filesUnder(t, filepath.Join(f.bucketDir(), prefix))
}

func roundTripDBObjstore(t *testing.T, enc *atrest.Encryptor) (*dbObjstoreFixture, database.ObjstoreStore) {
	t.Helper()
	const n = 50
	f := newDBObjstoreFixture(t, enc)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), n)

	reopened := openDBObjstore(t, f.opener, s)
	defer func() { _ = reopened.Close() }()
	readBackDBObjstore(t, reopened, n)

	instance := instanceOf(t, s)
	if !validObjstoreInstance(instance) {
		t.Fatalf("instance marker %q is not a hex instance id", instance)
	}
	if info, err := os.Stat(filepath.Join(s.DataDir, objstoreInstanceFile)); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("instance marker mode: %v, %v; want 0600", info, err)
	}
	tables := 0
	for _, name := range f.objectsUnder(t, objstoreDatabasePrefix+instance) {
		if strings.HasSuffix(name, ".sst") {
			tables++
		}
	}
	if tables == 0 {
		t.Fatal("no .sst object under the database's prefix; the flush did not reach the bucket")
	}
	if _, err := os.Stat(filepath.Join(s.DataDir, objstoreLSMDir, "QRDB-CREATORID")); err != nil {
		t.Fatalf("QRDB-CREATORID in the database's local Pebble dir: %v", err)
	}
	return f, s
}

func TestDatabaseObjstore_RoundTripPlaintext(t *testing.T) {
	f, _ := roundTripDBObjstore(t, nil)
	if got := filesUnder(t, filepath.Join(f.nodeDir, objstoreLSMDir)); len(got) != 0 {
		t.Fatalf("the node store's local dir holds %v; a database store must not touch it", got)
	}
}

func TestDatabaseObjstore_RoundTripEncrypted(t *testing.T) {
	f, s := roundTripDBObjstore(t, atrest.New(newObjstoreLSMBarrier(t, false)))
	for _, root := range []string{f.bucketDir(), s.DataDir} {
		for _, name := range filesUnder(t, root) {
			raw, err := os.ReadFile(filepath.Join(root, name))
			if err != nil {
				t.Fatalf("read %s: %v", name, err)
			}
			for _, plain := range [][]byte{[]byte(objstoreLSMValue(0)), objstoreLSMKey(0)} {
				if bytes.Contains(raw, plain) {
					t.Fatalf("%s holds plaintext %q; the barrier did not seal it", filepath.Join(root, name), plain)
				}
			}
		}
	}
}

// sealEncryptor adapts the node barrier to database.BarrierEncryptor, the
// value encryption a database barrier adds above the store.
type sealEncryptor struct{ b *seal.StorageBarrier }

func (e sealEncryptor) Encrypt(dst, plaintext []byte) ([]byte, error) {
	out, err := e.b.Encrypt(plaintext)
	return append(dst, out...), err
}

func (e sealEncryptor) Decrypt(dst, ciphertext []byte) ([]byte, error) {
	out, err := e.b.Decrypt(ciphertext)
	return append(dst, out...), err
}

func (e sealEncryptor) IsSealed() bool { return e.b.IsSealed() }

func TestDatabaseObjstore_StorageContract(t *testing.T) {
	barrier := newObjstoreLSMBarrier(t, false)
	cases := []struct {
		name string
		wrap func(storage.Storage) database.AtomicBackend
	}{
		{"standalone", func(s storage.Storage) database.AtomicBackend { return database.NewStandaloneBackend(s) }},
		{"barrier", func(s storage.Storage) database.AtomicBackend {
			return database.NewBarrierBackend(database.NewStandaloneBackend(s), sealEncryptor{barrier})
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newDBObjstoreFixture(t, atrest.New(barrier))
			s := dbObjstoreStore(t, dbObjstoreName)
			be := tc.wrap(openDBObjstore(t, f.opener, s))
			runDBObjstoreContract(t, be)
			if err := be.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			// Reopened, the contract's final state is still there.
			be = tc.wrap(openDBObjstore(t, f.opener, s))
			defer func() { _ = be.Close() }()
			got, err := be.Get(context.Background(), []byte("cas"))
			if err != nil || string(got) != "v2" {
				t.Fatalf("Get cas after reopen = %q, %v; want v2", got, err)
			}
		})
	}
}

func runDBObjstoreContract(t *testing.T, be database.AtomicBackend) {
	t.Helper()
	ctx := context.Background()
	must := func(err error, what string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	must(be.Put(ctx, []byte("a/1"), []byte("x")), "Put a/1")
	must(be.Put(ctx, []byte("a/2"), []byte("y")), "Put a/2")
	must(be.Put(ctx, []byte("b/1"), []byte("z")), "Put b/1")
	keys, err := be.List(ctx, "a/")
	must(err, "List")
	if len(keys) != 2 {
		t.Fatalf("List a/ = %v; want 2 keys", keys)
	}
	kvs, err := be.Range(ctx, []byte("a/"), []byte("b/"), 0)
	must(err, "Range")
	if len(kvs) != 2 || string(kvs[1].Value) != "y" {
		t.Fatalf("Range = %v; want a/1, a/2", kvs)
	}
	must(be.Batch(ctx, []database.BatchOp{
		{Op: database.BatchOpPut, Key: []byte("c/1"), Value: []byte("w")},
		{Op: database.BatchOpDelete, Key: []byte("b/1")},
	}), "Batch")
	if got, err := be.Get(ctx, []byte("b/1")); err == nil && got != nil {
		t.Fatal("Get b/1 after a batch delete succeeded")
	}
	must(be.DeleteRange(ctx, []byte("a/"), []byte("b/")), "DeleteRange")
	if keys, _ := be.List(ctx, "a/"); len(keys) != 0 {
		t.Fatalf("List a/ after DeleteRange = %v", keys)
	}
	must(be.Delete(ctx, []byte("c/1")), "Delete")

	stored, err := be.PutIfAbsent(ctx, []byte("cas"), []byte("v1"))
	must(err, "PutIfAbsent")
	if !stored {
		t.Fatal("PutIfAbsent on an absent key did not store")
	}
	if stored, _ := be.PutIfAbsent(ctx, []byte("cas"), []byte("other")); stored {
		t.Fatal("PutIfAbsent on a present key stored")
	}
	if swapped, _ := be.CompareAndSwap(ctx, []byte("cas"), []byte("wrong"), []byte("v2")); swapped {
		t.Fatal("CompareAndSwap with a stale expected value swapped")
	}
	swapped, err := be.CompareAndSwap(ctx, []byte("cas"), []byte("v1"), []byte("v2"))
	must(err, "CompareAndSwap")
	if !swapped {
		t.Fatal("CompareAndSwap with the current value did not swap")
	}
	if swapped, _ := be.CompareAndSwap(ctx, []byte("absent"), []byte("v1"), []byte("v2")); swapped {
		t.Fatal("CompareAndSwap created an absent key")
	}
	must(be.Put(ctx, []byte("cad"), []byte("d")), "Put cad")
	if deleted, _ := be.CompareAndDelete(ctx, []byte("cad"), []byte("wrong")); deleted {
		t.Fatal("CompareAndDelete with a stale value deleted")
	}
	deleted, err := be.CompareAndDelete(ctx, []byte("cad"), []byte("d"))
	must(err, "CompareAndDelete")
	if !deleted {
		t.Fatal("CompareAndDelete with the current value did not delete")
	}
}

func TestDatabaseObjstore_TwoDatabasesOneBucket(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	// The node store on the same bucket, under its fixed prefix.
	node, err := newObjstoreLSMStorage(f.nodeDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("node store: %v", err)
	}
	if err := node.Set([]byte("node-key"), []byte("node-value")); err != nil {
		t.Fatalf("node Set: %v", err)
	}
	if err := node.Flush(); err != nil {
		t.Fatalf("node Flush: %v", err)
	}
	nodeObjects := f.objectsUnder(t, objstoreLSMPrefix)
	if len(nodeObjects) == 0 {
		t.Fatal("the node store flushed no object")
	}

	a, b := dbObjstoreStore(t, "db-a"), dbObjstoreStore(t, "db-b")
	sa, sb := openDBObjstore(t, f.opener, a), openDBObjstore(t, f.opener, b)
	if err := sa.Set([]byte("only-in-a"), []byte("1")); err != nil {
		t.Fatalf("Set a: %v", err)
	}
	writeDBObjstore(t, sb, 5)
	if err := sa.Close(); err != nil {
		t.Fatalf("Close a: %v", err)
	}

	if instanceOf(t, a) == instanceOf(t, b) {
		t.Fatal("two databases share one instance")
	}
	sa, sb = openDBObjstore(t, f.opener, a), openDBObjstore(t, f.opener, b)
	defer func() { _ = sa.Close(); _ = sb.Close() }()
	if got, err := sa.Get([]byte("only-in-a")); err != nil || string(got) != "1" {
		t.Fatalf("database a reads its own key = %q, %v", got, err)
	}
	readBackDBObjstore(t, sb, 5)
	if got, err := sb.Get([]byte("only-in-a")); err == nil && got != nil {
		t.Fatal("database b reads database a's key")
	}
	if got, err := sa.Get(objstoreLSMKey(0)); err == nil && got != nil {
		t.Fatal("database a reads database b's key")
	}
	if got, err := sa.Get([]byte("node-key")); err == nil && got != nil {
		t.Fatal("database a reads the node store's key")
	}
	if got := f.objectsUnder(t, objstoreLSMPrefix); !equalStrings(got, nodeObjects) {
		t.Fatalf("the node store's prefix changed: %v, was %v", got, nodeObjects)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("node Close: %v", err)
	}
}

func TestDatabaseObjstore_ObjectNamesCarryNoIdentity(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 20)
	names := filesUnder(t, f.bucketDir())
	if len(names) == 0 {
		t.Fatal("the bucket holds no object")
	}
	for _, name := range names {
		for _, ident := range []string{dbObjstoreTenant, dbObjstoreName, string(objstoreLSMKey(0)), "objstore-lsm-key"} {
			if strings.Contains(name, ident) {
				t.Fatalf("object name %q carries %q", name, ident)
			}
		}
	}
}

func TestDatabaseObjstore_SealedBarrierRefused(t *testing.T) {
	ctx := context.Background()
	barrier := newObjstoreLSMBarrier(t, true)
	f := newDBObjstoreFixture(t, atrest.New(barrier))
	s := dbObjstoreStore(t, dbObjstoreName)
	_, err := f.opener.Open(s)
	var sealedErr *ObjstoreBarrierSealedError
	if !errors.As(err, &sealedErr) {
		t.Fatalf("err = %v; want *ObjstoreBarrierSealedError", err)
	}
	if _, err := os.Stat(s.DataDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("data dir after a sealed refusal: stat err = %v; want it absent", err)
	}
	if _, err := os.Stat(f.bucketDir()); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("bucket after a sealed refusal: stat err = %v; want it absent", err)
	}

	if err := barrier.Unseal(ctx, seal.MustCredentials(ctx, []byte(objstoreLSMPassphrase))); err != nil {
		t.Fatalf("Unseal: %v", err)
	}
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
}

func TestDatabaseObjstore_FlatBucketRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	if _, err := objstore.New("local", map[string]string{"path": f.bucketDir()}); err != nil {
		t.Fatalf("flat New: %v", err)
	}
	_, err := f.opener.Open(dbObjstoreStore(t, dbObjstoreName))
	var mismatch *objstore.FormatVersionMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("err = %v; want *objstore.FormatVersionMismatchError", err)
	}
}

func TestDatabaseObjstore_ForeignBucketRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	if err := os.MkdirAll(f.bucketDir(), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(filepath.Join(f.bucketDir(), "foreign"), []byte("x"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	_, err := f.opener.Open(dbObjstoreStore(t, dbObjstoreName))
	var missing *objstore.LSMFormatMarkerMissingError
	if !errors.As(err, &missing) {
		t.Fatalf("err = %v; want *objstore.LSMFormatMarkerMissingError", err)
	}
}

func TestDatabaseObjstore_ArchiveTierRefused(t *testing.T) {
	cfg := qrdbconfig.StorageConfig{}
	cfg.Objstore.Provider = "glacier"
	nodeDir := t.TempDir()
	o := NewDatabaseObjstoreOpener(nodeDir, cfg, nil, nodeKeyTenantEncryptor(nodeDir))
	_, err := o.Open(dbObjstoreStore(t, dbObjstoreName))
	var archive *objstore.ArchiveTierUnsupportedError
	if !errors.As(err, &archive) {
		t.Fatalf("err = %v; want *objstore.ArchiveTierUnsupportedError", err)
	}
}

func TestDatabaseObjstore_InstanceMarkerUnreadableRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	cases := map[string]func(t *testing.T, s database.ObjstoreStore){
		"malformed": func(t *testing.T, s database.ObjstoreStore) {
			writeFile(t, filepath.Join(s.DataDir, objstoreInstanceFile), "not-hex")
		},
		"directory": func(t *testing.T, s database.ObjstoreStore) {
			if err := os.MkdirAll(filepath.Join(s.DataDir, objstoreInstanceFile), 0o700); err != nil {
				t.Fatalf("MkdirAll: %v", err)
			}
		},
		"missing with local state": func(t *testing.T, s database.ObjstoreStore) {
			writeDBObjstore(t, openDBObjstore(t, f.opener, s), 1)
			if err := os.Remove(filepath.Join(s.DataDir, objstoreInstanceFile)); err != nil {
				t.Fatalf("Remove: %v", err)
			}
		},
	}
	for name, prepare := range cases {
		t.Run(name, func(t *testing.T) {
			s := dbObjstoreStore(t, dbObjstoreName)
			prepare(t, s)
			_, err := f.opener.Open(s)
			var instErr *ObjstoreInstanceError
			if !errors.As(err, &instErr) {
				t.Fatalf("err = %v; want *ObjstoreInstanceError", err)
			}
		})
	}
	_, err := f.opener.Open(database.ObjstoreStore{TenantID: dbObjstoreTenant, Name: dbObjstoreName})
	var instErr *ObjstoreInstanceError
	if !errors.As(err, &instErr) || !errors.Is(err, errObjstoreDataDirRequired) {
		t.Fatalf("no data dir: err = %v; want *ObjstoreInstanceError", err)
	}
}

func TestDatabaseObjstore_CreatorIDMismatchRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
	writeFile(t, filepath.Join(s.DataDir, objstoreLSMDir, "QRDB-CREATORID"), "12345")
	_, err := f.opener.Open(s)
	var creator *remotelsm.CreatorIDError
	if !errors.As(err, &creator) {
		t.Fatalf("err = %v; want *remotelsm.CreatorIDError", err)
	}
}

func TestDatabaseObjstore_SecondOpenOfALiveStoreRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	live := openDBObjstore(t, f.opener, s)
	defer func() { _ = live.Close() }()
	if second, err := f.opener.Open(s); err == nil {
		_ = second.Close()
		t.Fatal("a second open of a live store succeeded")
	}
}

func TestDatabaseObjstore_LocalDirectoryLost(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 5)
	old := instanceOf(t, s)
	oldObjects := f.objectsUnder(t, objstoreDatabasePrefix+old)

	if err := os.RemoveAll(s.DataDir); err != nil {
		t.Fatalf("RemoveAll: %v", err)
	}
	stg := openDBObjstore(t, f.opener, s)
	defer func() { _ = stg.Close() }()
	if got, err := stg.Get(objstoreLSMKey(0)); err == nil && got != nil {
		t.Fatal("a store whose local directory was lost still reads its old keys")
	}
	if instanceOf(t, s) == old {
		t.Fatal("the reopened store kept the lost instance")
	}
	if got := f.objectsUnder(t, objstoreDatabasePrefix+old); !equalStrings(got, oldObjects) || len(got) == 0 {
		t.Fatalf("the old instance's objects = %v; want them kept: %v", got, oldObjects)
	}
}

func TestDatabaseObjstore_Destroy(t *testing.T) {
	ctx := context.Background()
	f := newDBObjstoreFixture(t, nil)
	s, other := dbObjstoreStore(t, dbObjstoreName), dbObjstoreStore(t, "other")
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 5)
	writeDBObjstore(t, openDBObjstore(t, f.opener, other), 5)
	prefix := objstoreDatabasePrefix + instanceOf(t, s)
	otherObjects := f.objectsUnder(t, objstoreDatabasePrefix+instanceOf(t, other))

	if err := f.opener.Destroy(ctx, s); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if got := f.objectsUnder(t, prefix); len(got) != 0 {
		t.Fatalf("objects under the destroyed prefix: %v", got)
	}
	for _, name := range []string{objstoreLSMDir, objstoreLSMCacheDir, objstoreInstanceFile} {
		if _, err := os.Stat(filepath.Join(s.DataDir, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("%s after Destroy: stat err = %v; want it absent", name, err)
		}
	}
	if got := f.objectsUnder(t, objstoreDatabasePrefix+instanceOf(t, other)); !equalStrings(got, otherObjects) {
		t.Fatalf("another database's objects changed: %v, were %v", got, otherObjects)
	}
	reopened := openDBObjstore(t, f.opener, other)
	defer func() { _ = reopened.Close() }()
	readBackDBObjstore(t, reopened, 5)
}

func TestDatabaseObjstore_DestroyTwice(t *testing.T) {
	ctx := context.Background()
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
	for i := 0; i < 2; i++ {
		if err := f.opener.Destroy(ctx, s); err != nil {
			t.Fatalf("Destroy %d: %v", i, err)
		}
	}
	// A store never opened is destroyed already.
	if err := f.opener.Destroy(ctx, dbObjstoreStore(t, "never")); err != nil {
		t.Fatalf("Destroy of a never-opened store: %v", err)
	}
}

// TestDatabaseObjstore_DestroyKeepsADirectorySwappedInDuringDelete pins
// round 7 finding 2 of go-qrdb#923: Destroy removes the local state of the
// directory it read the instance marker from, through the directory it
// opened, never of one renamed into DataDir's place while the provider
// deleted the prefix.
func TestDatabaseObjstore_DestroyKeepsADirectorySwappedInDuringDelete(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
	prefix := objstoreDatabasePrefix + instanceOf(t, s)
	moved := s.DataDir + ".moved"
	theirs := []string{objstoreLSMDir, objstoreLSMCacheDir}
	objstorePrefixDeletedHook = func(database.ObjstoreStore) {
		if err := os.Rename(s.DataDir, moved); err != nil {
			t.Errorf("rename: %v", err)
			return
		}
		for _, dir := range theirs {
			if err := os.MkdirAll(filepath.Join(s.DataDir, dir), 0o750); err != nil {
				t.Errorf("mkdir: %v", err)
			}
		}
		if err := os.WriteFile(filepath.Join(s.DataDir, objstoreInstanceFile), []byte("theirs"), 0o600); err != nil {
			t.Errorf("write: %v", err)
		}
	}
	t.Cleanup(func() { objstorePrefixDeletedHook = nil })
	if err := f.opener.Destroy(context.Background(), s); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if got := f.objectsUnder(t, prefix); len(got) != 0 {
		t.Fatalf("objects under the destroyed prefix: %v", got)
	}
	for _, name := range append(theirs, objstoreInstanceFile) {
		if _, err := os.Stat(filepath.Join(s.DataDir, name)); err != nil {
			t.Fatalf("the swapped-in directory's %s: %v; want it kept", name, err)
		}
		if _, err := os.Stat(filepath.Join(moved, name)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("the destroyed directory's %s: stat err = %v; want it removed", name, err)
		}
	}
}

func TestDatabaseObjstore_DestroyThenOpenIsANewInstance(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
	old := instanceOf(t, s)
	if err := f.opener.Destroy(context.Background(), s); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	stg := openDBObjstore(t, f.opener, s)
	defer func() { _ = stg.Close() }()
	if instanceOf(t, s) == old {
		t.Fatal("a store reopened after Destroy reuses the destroyed instance")
	}
	if got, err := stg.Get(objstoreLSMKey(0)); err == nil && got != nil {
		t.Fatal("a store reopened after Destroy reads the destroyed keys")
	}
}

func TestDatabaseObjstore_DestroyProviderErrorReturned(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, f.opener, s), 3)
	prefix := objstoreDatabasePrefix + instanceOf(t, s)

	broken := qrdbconfig.StorageConfig{}
	broken.Objstore.Provider = "glacier"
	if err := NewDatabaseObjstoreOpener(f.nodeDir, broken, nil).Destroy(context.Background(), s); err == nil {
		t.Fatal("Destroy over a provider that cannot open succeeded")
	}
	for _, name := range []string{objstoreLSMDir, objstoreInstanceFile} {
		if _, err := os.Stat(filepath.Join(s.DataDir, name)); err != nil {
			t.Fatalf("%s after a failed Destroy: %v; want it kept for the retry", name, err)
		}
	}
	if len(f.objectsUnder(t, prefix)) == 0 {
		t.Fatal("objects removed by a failed Destroy")
	}
	if err := f.opener.Destroy(context.Background(), s); err != nil {
		t.Fatalf("retry Destroy: %v", err)
	}
	if got := f.objectsUnder(t, prefix); len(got) != 0 {
		t.Fatalf("objects after the retry: %v", got)
	}
}

// destroyRefusedKeepsEverything asserts that Destroy refused s and left its
// objects under prefix and its marker in place.
func destroyRefusedKeepsEverything(t *testing.T, f *dbObjstoreFixture, s database.ObjstoreStore, prefix string) {
	t.Helper()
	if err := f.opener.Destroy(context.Background(), s); err == nil {
		t.Fatal("Destroy succeeded; want it refused")
	}
	if len(f.objectsUnder(t, prefix)) == 0 {
		t.Fatal("objects removed by a refused Destroy")
	}
}

func TestDatabaseObjstore_DestroyWithoutDataDirRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	err := f.opener.Destroy(context.Background(), database.ObjstoreStore{TenantID: dbObjstoreTenant, Name: dbObjstoreName})
	var ie *ObjstoreInstanceError
	if !errors.As(err, &ie) || !errors.Is(err, errObjstoreDataDirRequired) {
		t.Fatalf("Destroy without a data directory = %v, want errObjstoreDataDirRequired", err)
	}
}

// A data directory that cannot be opened is not "already gone".
func TestDatabaseObjstore_DestroyUnopenableDataDirRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	if err := os.WriteFile(s.DataDir, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := f.opener.Destroy(context.Background(), s)
	var ie *ObjstoreInstanceError
	if !errors.As(err, &ie) || ie.Path != s.DataDir || errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Destroy of a data directory that is a file = %v, want an ObjstoreInstanceError on %s", err, s.DataDir)
	}
	if _, err := os.Stat(s.DataDir); err != nil {
		t.Fatalf("data directory path after a refused Destroy: %v", err)
	}
}

// A marker that cannot be read, or does not parse, names no instance: Destroy
// refuses and deletes nothing.
func TestDatabaseObjstore_DestroyUnreadableMarkerRefused(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	stg := openDBObjstore(t, f.opener, s)
	writeDBObjstore(t, stg, 3)
	_ = stg.Close()
	prefix := objstoreDatabasePrefix + instanceOf(t, s)
	marker := filepath.Join(s.DataDir, objstoreInstanceFile)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(marker, 0o750); err != nil {
		t.Fatal(err)
	}
	destroyRefusedKeepsEverything(t, f, s, prefix)
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, []byte("not-an-instance"), 0o600); err != nil {
		t.Fatal(err)
	}
	destroyRefusedKeepsEverything(t, f, s, prefix)
	if err := f.opener.Destroy(context.Background(), s); !errors.Is(err, errObjstoreInstanceMalformed) {
		t.Fatalf("Destroy over a malformed marker = %v, want errObjstoreInstanceMalformed", err)
	}
}

// chmodHeld sets dir's mode and puts owner rwx back at cleanup.
func chmodHeld(t *testing.T, dir string, mode os.FileMode) {
	t.Helper()
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
	if err := os.Chmod(dir, mode); err != nil {
		t.Fatal(err)
	}
}

// A local removal that fails after the prefix is deleted is returned, and the
// marker stays, so a retry finishes the destroy.
func TestDatabaseObjstore_DestroyLocalRemovalFailureKeepsTheMarker(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes entries of a read-only directory")
	}
	for _, tc := range []struct {
		name     string
		lsmFirst bool
	}{{"lsm directory", false}, {"marker", true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDBObjstoreFixture(t, nil)
			s := dbObjstoreStore(t, dbObjstoreName)
			stg := openDBObjstore(t, f.opener, s)
			writeDBObjstore(t, stg, 3)
			_ = stg.Close()
			prefix := objstoreDatabasePrefix + instanceOf(t, s)
			if tc.lsmFirst {
				for _, dir := range []string{objstoreLSMDir, objstoreLSMCacheDir} {
					if err := os.RemoveAll(filepath.Join(s.DataDir, dir)); err != nil {
						t.Fatal(err)
					}
				}
			}
			chmodHeld(t, s.DataDir, 0o500)
			if err := f.opener.Destroy(context.Background(), s); !errors.Is(err, fs.ErrPermission) {
				t.Fatalf("Destroy = %v, want the removal's ErrPermission", err)
			}
			if _, err := os.Stat(filepath.Join(s.DataDir, objstoreInstanceFile)); err != nil {
				t.Fatalf("marker after a failed removal: %v; want it kept for the retry", err)
			}
			if err := os.Chmod(s.DataDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := f.opener.Destroy(context.Background(), s); err != nil {
				t.Fatalf("retry Destroy: %v", err)
			}
			if got := f.objectsUnder(t, prefix); len(got) != 0 {
				t.Fatalf("objects after the retry: %v", got)
			}
			if _, err := os.Stat(filepath.Join(s.DataDir, objstoreInstanceFile)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("marker after the retry: stat err = %v; want it removed", err)
			}
		})
	}
}

func TestDatabaseObjstore_OpenFailureReleasesTheCache(t *testing.T) {
	f := newDBObjstoreFixture(t, nil)
	s := dbObjstoreStore(t, dbObjstoreName)
	if err := os.MkdirAll(s.DataDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	// A regular file where Pebble's directory belongs fails pebble.New. The
	// instance check refuses an existing Pebble dir without a marker, so
	// record the instance first.
	if _, err := ensureObjstoreInstance(s.DataDir); err != nil {
		t.Fatalf("ensureObjstoreInstance: %v", err)
	}
	writeFile(t, filepath.Join(s.DataDir, objstoreLSMDir), "not a dir")
	if stg, err := f.opener.Open(s); err == nil {
		_ = stg.Close()
		t.Fatal("open over a file at the Pebble dir succeeded; want an error")
	}
	cache, err := objstore.NewCachedRemote(struct{ remote.Storage }{}, filepath.Join(s.DataDir, objstoreLSMCacheDir))
	if err != nil {
		t.Fatalf("cache dir still locked after a failed open: %v", err)
	}
	if err := cache.Close(); err != nil {
		t.Fatalf("cache Close: %v", err)
	}
}

func writeFile(t *testing.T, path, data string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
		t.Fatalf("WriteFile %s: %v", path, err)
	}
}

// newObjstoreTenantBarrier returns an initialised tenant barrier of
// dbObjstoreTenant with a root key of its own, sealed or not.
func newObjstoreTenantBarrier(t *testing.T, sealed bool) *seal.TenantBarrier {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(objstoreLSMPassphrase))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	tb, err := seal.NewTenantBarrier(dbObjstoreTenant, slog.New(slog.NewTextHandler(io.Discard, nil)),
		seal.NewMemoryBackend(), seal.BarrierConfig{RootKeyPath: "tenants/" + dbObjstoreTenant + "/root", DeploymentID: 1}, strategy)
	if err != nil {
		t.Fatalf("NewTenantBarrier: %v", err)
	}
	creds := seal.MustCredentials(ctx, []byte(objstoreLSMPassphrase))
	if err := tb.Initialize(ctx, creds); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	switch {
	case sealed && !tb.IsSealed():
		if err := tb.Seal(); err != nil {
			t.Fatalf("Seal: %v", err)
		}
	case !sealed && tb.IsSealed():
		if err := tb.Unseal(ctx, creds); err != nil {
			t.Fatalf("Unseal: %v", err)
		}
	}
	return tb
}

// tenantKeyOpener is an opener over nodeDir sealing tenant stores through
// NewObjstoreTenantEncryptor with the given isolation and barrier lookups.
func tenantKeyOpener(nodeDir string, node *atrest.Encryptor, iso tenant.IsolationType, barrier func(string) (*seal.TenantBarrier, error)) *DatabaseObjstoreOpener {
	isolation := func(context.Context, string) (tenant.IsolationType, error) { return iso, nil }
	return NewDatabaseObjstoreOpener(nodeDir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return node },
		WithObjstoreTenantEncryptor(NewObjstoreTenantEncryptor(nodeDir, isolation, barrier)))
}

// assertNothingCreated fails unless a refused open left no data directory and
// no bucket behind.
func assertNothingCreated(t *testing.T, nodeDir string, s database.ObjstoreStore) {
	t.Helper()
	if _, err := os.Stat(s.DataDir); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("data dir after a refused open: stat err = %v; want it absent", err)
	}
	if _, err := os.Stat(filepath.Join(nodeDir, "objstore")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("bucket after a refused open: stat err = %v; want it absent", err)
	}
}

func TestDatabaseObjstore_BarrierTenantSealedUnderTenantKey(t *testing.T) {
	const n = 20
	node := atrest.New(newObjstoreLSMBarrier(t, false))
	tb := newObjstoreTenantBarrier(t, false)
	f := newDBObjstoreFixture(t, node)
	tenantOpener := tenantKeyOpener(f.nodeDir, node, tenant.IsolationBarrier,
		func(string) (*seal.TenantBarrier, error) { return tb, nil })
	s := dbObjstoreStore(t, dbObjstoreName)
	writeDBObjstore(t, openDBObjstore(t, tenantOpener, s), n)

	// The node key alone (f.opener places the tenant on it) cannot read it.
	if stg, err := f.opener.Open(s); err == nil {
		v, getErr := stg.Get(objstoreLSMKey(0))
		_ = stg.Close()
		if getErr == nil && string(v) == objstoreLSMValue(0) {
			t.Fatal("a barrier tenant's objstore database opened and read under the node key alone")
		}
	}

	reopened := openDBObjstore(t, tenantOpener, s)
	defer func() { _ = reopened.Close() }()
	readBackDBObjstore(t, reopened, n)
}

func TestDatabaseObjstore_SealedTenantBarrierRefused(t *testing.T) {
	node := atrest.New(newObjstoreLSMBarrier(t, false))
	tb := newObjstoreTenantBarrier(t, true)
	nodeDir := t.TempDir()
	o := tenantKeyOpener(nodeDir, node, tenant.IsolationBarrier, func(string) (*seal.TenantBarrier, error) { return tb, nil })
	s := dbObjstoreStore(t, dbObjstoreName)
	_, err := o.Open(s)
	var sealedErr *ObjstoreBarrierSealedError
	if !errors.As(err, &sealedErr) {
		t.Fatalf("err = %v; want *ObjstoreBarrierSealedError", err)
	}
	assertNothingCreated(t, nodeDir, s)
}

func TestDatabaseObjstore_UnresolvedTenantKeyRefused(t *testing.T) {
	node := atrest.New(newObjstoreLSMBarrier(t, false))
	cases := map[string]*DatabaseObjstoreOpener{}
	nodeDirs := map[string]string{}
	for name, mk := range map[string]func(dir string) *DatabaseObjstoreOpener{
		"barrier lookup fails": func(dir string) *DatabaseObjstoreOpener {
			return tenantKeyOpener(dir, node, tenant.IsolationBarrier, func(string) (*seal.TenantBarrier, error) { return nil, seal.ErrTenantNotFound })
		},
		"no barrier": func(dir string) *DatabaseObjstoreOpener {
			return tenantKeyOpener(dir, node, tenant.IsolationBarrier, func(string) (*seal.TenantBarrier, error) { return nil, nil })
		},
		"isolation lookup fails": func(dir string) *DatabaseObjstoreOpener {
			isolation := func(context.Context, string) (tenant.IsolationType, error) { return "", tenant.ErrTenantNotFound }
			return NewDatabaseObjstoreOpener(dir, qrdbconfig.StorageConfig{}, func() *atrest.Encryptor { return node },
				WithObjstoreTenantEncryptor(NewObjstoreTenantEncryptor(dir, isolation, func(string) (*seal.TenantBarrier, error) {
					t.Fatal("barrier looked up after the isolation lookup failed")
					return nil, nil
				})))
		},
		"volume isolation": func(dir string) *DatabaseObjstoreOpener {
			return tenantKeyOpener(dir, node, tenant.IsolationVolume, func(string) (*seal.TenantBarrier, error) { return newObjstoreTenantBarrier(t, false), nil })
		},
	} {
		dir := t.TempDir()
		nodeDirs[name], cases[name] = dir, mk(dir)
	}
	for name, o := range cases {
		t.Run(name, func(t *testing.T) {
			s := dbObjstoreStore(t, dbObjstoreName)
			_, err := o.Open(s)
			var keyErr *ObjstoreTenantKeyError
			if !errors.As(err, &keyErr) || keyErr.TenantID != dbObjstoreTenant {
				t.Fatalf("err = %v; want *ObjstoreTenantKeyError for %s", err, dbObjstoreTenant)
			}
			assertNothingCreated(t, nodeDirs[name], s)
		})
	}
}

func TestDatabaseObjstore_NodeKeyTenants(t *testing.T) {
	const n = 10
	node := atrest.New(newObjstoreLSMBarrier(t, false))
	for name, c := range map[string]struct {
		tenantID string
		iso      tenant.IsolationType
	}{
		"system tenant": {tenantID: tenantid.System, iso: tenant.IsolationBarrier},
		"prefix tenant": {tenantID: dbObjstoreTenant, iso: tenant.IsolationPrefix},
	} {
		t.Run(name, func(t *testing.T) {
			f := newDBObjstoreFixture(t, node)
			o := tenantKeyOpener(f.nodeDir, node, c.iso, func(string) (*seal.TenantBarrier, error) {
				t.Fatal("a node-key tenant's barrier was looked up")
				return nil, nil
			})
			s := dbObjstoreStore(t, dbObjstoreName)
			s.TenantID = c.tenantID
			writeDBObjstore(t, openDBObjstore(t, o, s), n)
			// The node key alone reads it back.
			reopened := openDBObjstore(t, f.opener, s)
			defer func() { _ = reopened.Close() }()
			readBackDBObjstore(t, reopened, n)
		})
	}
}
