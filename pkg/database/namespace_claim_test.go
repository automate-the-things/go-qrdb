package database_test

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// sharedBucket is the namespace key every database of sharedBucketFactory
// names: one cloud bucket, as two members creating databases on one S3
// bucket and prefix see it.
const sharedBucket = "s3\x00shared-bucket\x00"

// sharedBucketFactory opens each database through the real objstoredb
// opener, on its own local directory, while its namespacer reports one
// shared bucket for all of them. The local directories carry no owner
// marker of each other, so the provider never refuses the second database:
// exactly the view of two members whose owner-marker checks on one bucket
// both found it unowned (two provider calls with no conditional put). Only
// the cluster-wide namespace claim can refuse it. before runs once, at the
// first open, before the provider is reached; fail fails that open.
func sharedBucketFactory(before func(), fail error) *database.EmbeddedBackendFactory {
	var once sync.Once
	open := func(cfg database.DatabaseConfig) (storage.Storage, error) {
		if before != nil {
			once.Do(before)
		}
		if fail != nil {
			err := fail
			fail = nil
			return nil, err
		}
		return objstoredb.Open(cfg)
	}
	return database.NewEmbeddedBackendFactory(database.WithObjectStorage(open),
		database.WithObjectStorageValidator(objstoredb.ValidateSettings),
		database.WithObjectStorageNamespace(func(database.DatabaseConfig) (string, error) { return sharedBucket, nil }),
		database.WithObjectStorageMarkerRelease(objstoredb.ReleaseOwnerMarker),
		database.WithObjectStorageMarkerCheck(objstoredb.OwnerMarkerHeld))
}

func newSharedBucketManager(t *testing.T, dataDir string, before func(), fail error) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(sharedBucketFactory(before, fail)))
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// TestManager_NamespaceClaimedByAnotherDatabaseRefused: on one member, a
// second database naming the namespace another database holds is refused
// with *NamespaceClaimedError, and is created once the holder is dropped.
func TestManager_NamespaceClaimedByAnotherDatabaseRefused(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "objects")
	mgr := newSharedBucketManager(t, t.TempDir(), nil, nil)
	if _, err := mgr.Create(localObjstore("first", root)); err != nil {
		t.Fatalf("Create(first): %v", err)
	}
	_, err := mgr.Create(localObjstore("second", root))
	var claimed *database.NamespaceClaimedError
	if !errors.As(err, &claimed) {
		t.Fatalf("Create(second) on the claimed namespace = %v, want *NamespaceClaimedError", err)
	}
	if claimed.HolderName != "first" || claimed.Name != "second" {
		t.Fatalf("NamespaceClaimedError = %+v, want second refused by holder first", claimed)
	}
	if _, err := mgr.Get("second"); err == nil {
		t.Fatal("the refused create left a database registered")
	}
	if err := mgr.Drop(ctx, "first"); err != nil {
		t.Fatalf("Drop(first): %v", err)
	}
	if _, err := mgr.Create(localObjstore("second", root)); err != nil {
		t.Fatalf("Create(second) after the holder's drop: %v", err)
	}
}

// TestManager_NamespaceClaimRefusesAnotherMember: two members on one
// replicated catalog. While the first member's create holds the claim and
// has not yet reached its provider, the second member's create of another
// database on the same bucket is refused; the first create completes.
func TestManager_NamespaceClaimRefusesAnotherMember(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	dataA, dataB := t.TempDir(), t.TempDir()
	mgrB := newSharedBucketManager(t, dataB, nil, nil)
	mgrB.SetCatalog(databasetest.Catalog(dataA))
	var raced error
	ran := false
	mgrA := newSharedBucketManager(t, dataA, func() {
		ran = true
		_, raced = mgrB.Create(localObjstore("on-b", root))
	}, nil)
	if _, err := mgrA.Create(localObjstore("on-a", root)); err != nil {
		t.Fatalf("Create on A: %v", err)
	}
	var claimed *database.NamespaceClaimedError
	if !ran || !errors.As(raced, &claimed) {
		t.Fatalf("B's create during A's = %v (ran %v), want *NamespaceClaimedError", raced, ran)
	}
	if claimed.HolderName != "on-a" {
		t.Fatalf("NamespaceClaimedError holder = %q, want on-a", claimed.HolderName)
	}
	if _, err := mgrB.Create(localObjstore("on-b", root)); !errors.As(err, &claimed) {
		t.Fatalf("B's create after A's = %v, want *NamespaceClaimedError", err)
	}
}

// TestManager_StaleNamespaceClaimTakenOver: a claim whose holder has no
// catalog record (a create that crashed before giving it back) does not
// hold the namespace forever: the next create takes it over.
func TestManager_StaleNamespaceClaimTakenOver(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	mgr := newSharedBucketManager(t, dataDir, nil, nil)
	ghost := database.NamespaceClaim{Namespace: sharedBucket, Name: "ghost", Incarnation: "gone"}
	never := func(database.NamespaceClaim) (bool, error) { return false, nil }
	if err := databasetest.Catalog(dataDir).ClaimNamespace(ctx, ghost, never); err != nil {
		t.Fatalf("ClaimNamespace(ghost): %v", err)
	}
	if _, err := mgr.Create(localObjstore("live", filepath.Join(t.TempDir(), "objects"))); err != nil {
		t.Fatalf("Create over a stale claim: %v", err)
	}
}

// TestManager_FailedCreateGivesBackNamespaceClaim: a create whose provider
// open fails gives its claim back, so the namespace is not left claimed.
func TestManager_FailedCreateGivesBackNamespaceClaim(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	boom := errors.New("provider unavailable")
	mgr := newSharedBucketManager(t, t.TempDir(), nil, boom)
	if _, err := mgr.Create(localObjstore("first", root)); !errors.Is(err, boom) {
		t.Fatalf("Create(first) = %v, want the provider failure", err)
	}
	if _, err := mgr.Create(localObjstore("second", root)); err != nil {
		t.Fatalf("Create(second) after the failed create: %v", err)
	}
}

// TestKVCatalog_NamespaceClaimRules: a holder's claim is idempotent; a
// release by another holder leaves it; a live holder is not taken over.
func TestKVCatalog_NamespaceClaimRules(t *testing.T) {
	ctx := context.Background()
	cat := databasetest.Catalog(t.TempDir())
	never := func(database.NamespaceClaim) (bool, error) { return false, nil }
	a := database.NamespaceClaim{Namespace: "ns", TenantID: "t1", Name: "a", Incarnation: "1"}
	b := database.NamespaceClaim{Namespace: "ns", TenantID: "t2", Name: "b", Incarnation: "2"}
	if err := cat.ClaimNamespace(ctx, a, never); err != nil {
		t.Fatalf("ClaimNamespace(a): %v", err)
	}
	if err := cat.ClaimNamespace(ctx, a, never); err != nil {
		t.Fatalf("ClaimNamespace(a) again: %v", err)
	}
	var claimed *database.NamespaceClaimedError
	if err := cat.ClaimNamespace(ctx, b, never); !errors.As(err, &claimed) || claimed.HolderTenantID != "t1" {
		t.Fatalf("ClaimNamespace(b) = %v, want *NamespaceClaimedError held by t1", err)
	}
	if claimed.Error() == "" {
		t.Fatal("empty NamespaceClaimedError message")
	}
	boom := errors.New("catalog unavailable")
	if err := cat.ClaimNamespace(ctx, b, func(database.NamespaceClaim) (bool, error) { return false, boom }); !errors.Is(err, boom) {
		t.Fatalf("ClaimNamespace(b) with a failing staleness check = %v, want it", err)
	}
	if err := cat.ReleaseNamespace(ctx, b); err != nil {
		t.Fatalf("ReleaseNamespace(b): %v", err)
	}
	if err := cat.ClaimNamespace(ctx, b, never); !errors.As(err, &claimed) {
		t.Fatalf("a release by b removed a's claim: %v", err)
	}
	if err := cat.ReleaseNamespace(ctx, a); err != nil {
		t.Fatalf("ReleaseNamespace(a): %v", err)
	}
	if err := cat.ReleaseNamespace(ctx, a); err != nil {
		t.Fatalf("ReleaseNamespace(a) again: %v", err)
	}
	if err := cat.ClaimNamespace(ctx, b, never); err != nil {
		t.Fatalf("ClaimNamespace(b) after a's release: %v", err)
	}
}

// TestManager_ObjstoreCreateWithoutNamespacerRefused: with no namespacer
// the namespace cannot be claimed, and the create is refused.
func TestManager_ObjstoreCreateWithoutNamespacerRefused(t *testing.T) {
	factory := database.NewEmbeddedBackendFactory(database.WithObjectStorage(objstoredb.Open),
		database.WithObjectStorageValidator(objstoredb.ValidateSettings))
	mgr := databasetest.NewManager(nil, t.TempDir(), database.WithBackendFactory(factory))
	t.Cleanup(func() { _ = mgr.Close() })
	_, err := mgr.Create(localObjstore("blobs", filepath.Join(t.TempDir(), "objects")))
	var unknown *database.NamespaceClaimUnknownError
	if !errors.As(err, &unknown) || !errors.Is(err, database.ErrObjectStorageNamespaceUnknown) || unknown.Error() == "" {
		t.Fatalf("Create with no namespacer = %v, want *NamespaceClaimUnknownError", err)
	}
}
