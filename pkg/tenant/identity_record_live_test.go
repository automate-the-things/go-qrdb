package tenant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// gatedReleaser holds DeleteTenant between its fence (the tombstone) and its
// identity sweep, so a test can land a Record in that window.
type gatedReleaser struct {
	inner   IdentityReleaser
	fenced  chan struct{}
	release chan struct{}
}

func (g *gatedReleaser) RemoveTenantClaims(ctx context.Context, tenantID string) error {
	if g.fenced != nil {
		close(g.fenced)
		g.fenced = nil
		<-g.release
	}
	return g.inner.RemoveTenantClaims(ctx, tenantID)
}

type liveRecordFixture struct {
	svc      identityTeardownService
	index    *kvIdentityIndex
	releaser *gatedReleaser
}

func newLiveRecordFixture(t *testing.T, ctx context.Context, svc identityTeardownService) *liveRecordFixture {
	t.Helper()
	resolver, err := NewStoreResolver(kvstoretest.NewGuardedMemoryStore(), nil, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	index, err := NewResolvedIdentityIndex(resolver)
	if err != nil {
		t.Fatalf("NewResolvedIdentityIndex: %v", err)
	}
	kv := index.(*kvIdentityIndex)
	if kv.live == nil {
		t.Fatalf("the resolved index has no liveness source")
	}
	counter, err := NewIdentityCounter(resolver)
	if err != nil {
		t.Fatalf("NewIdentityCounter: %v", err)
	}
	f := &liveRecordFixture{svc: svc, index: kv, releaser: &gatedReleaser{inner: kv}}
	svc.SetIdentityReleaser(f.releaser)
	svc.SetIdentityCounter(counter)
	if _, err := svc.CreateTenant(ctx, "acme", "acme", IsolationPrefix, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	return f
}

func (f *liveRecordFixture) assertNoClaim(t *testing.T, ctx context.Context, kind IdentityKind, id string) {
	t.Helper()
	assertNoClaimOrEntry(t, ctx, f.index, kind, id, "acme")
}

// assertNoClaimOrEntry fails when the index holds a claim on id, or when the
// per-tenant entry of tenantID's claim on it is still stored: a refused Record
// must take back both, since a teardown that listed the tenant's entries
// before the entry was written cannot remove it (go-qrdb#1787).
func assertNoClaimOrEntry(t *testing.T, ctx context.Context, index *kvIdentityIndex, kind IdentityKind, id, tenantID string) {
	t.Helper()
	claim, held, err := index.Lookup(ctx, kind, id)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if held {
		t.Fatalf("a claim for the deleted tenant survived: %+v", claim)
	}
	store, err := index.store(ctx)
	if err != nil {
		t.Fatalf("index store: %v", err)
	}
	// Exists, not an empty Get: a delete a store turned into an empty put
	// would pass a Get check while the key still lists.
	present, err := store.Exists(ctx, identityTenantEntryKey(tenantID, kind, id))
	if err != nil {
		t.Fatalf("Exists entry: %v", err)
	}
	if present {
		t.Fatalf("the per-tenant entry of a refused claim survived")
	}
}

func assertTenantDeleted(t *testing.T, err error) {
	t.Helper()
	var deleted *TenantDeletedError
	if !errors.As(err, &deleted) || deleted.TenantID != "acme" {
		t.Fatalf("Record err = %v, want a TenantDeletedError for acme", err)
	}
}

// Record racing DeleteTenant leaves no claim for the tenant in any order:
// either the create is refused with TenantDeletedError or the teardown removes
// its claim (go-qrdb#1786). Standalone and raft (ruling 1350).
func TestRecord_RacingDeleteTenantLeavesNoClaim(t *testing.T) {
	kinds := map[string]IdentityKind{"user": IdentityUser, "role": IdentityRole}
	for mode, build := range identityTeardownModes(t) {
		for kname, kind := range kinds {
			t.Run(mode+"/"+kname, func(t *testing.T) {
				t.Run("delete lands between the claim and the check", func(t *testing.T) {
					ctx := adminCtx()
					f := newLiveRecordFixture(t, ctx, build(t))
					claimed, proceed := make(chan struct{}), make(chan struct{})
					f.index.afterClaim = func() {
						close(claimed)
						<-proceed
					}
					recorded := make(chan error, 1)
					go func() {
						_, err := f.index.Record(ctx, kind, "id-1", "acme")
						recorded <- err
					}()
					<-claimed
					if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
						t.Fatalf("DeleteTenant: %v", err)
					}
					close(proceed)
					assertTenantDeleted(t, <-recorded)
					f.assertNoClaim(t, ctx, kind, "id-1")
				})

				t.Run("create lands between the fence and the sweep", func(t *testing.T) {
					ctx := adminCtx()
					f := newLiveRecordFixture(t, ctx, build(t))
					f.releaser.fenced = make(chan struct{})
					f.releaser.release = make(chan struct{})
					fenced := f.releaser.fenced
					deleted := make(chan error, 1)
					go func() { deleted <- f.svc.DeleteTenant(ctx, "acme") }()
					<-fenced
					_, err := f.index.Record(ctx, kind, "id-2", "acme")
					assertTenantDeleted(t, err)
					f.assertNoClaim(t, ctx, kind, "id-2")
					close(f.releaser.release)
					if err := <-deleted; err != nil {
						t.Fatalf("DeleteTenant: %v", err)
					}
					f.assertNoClaim(t, ctx, kind, "id-2")
				})

				t.Run("create before the delete is swept by it", func(t *testing.T) {
					ctx := adminCtx()
					f := newLiveRecordFixture(t, ctx, build(t))
					if _, err := f.index.Record(ctx, kind, "id-3", "acme"); err != nil {
						t.Fatalf("Record of a live tenant: %v", err)
					}
					if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
						t.Fatalf("DeleteTenant: %v", err)
					}
					f.assertNoClaim(t, ctx, kind, "id-3")

					// Gone: a create after the teardown is refused.
					_, err := f.index.Record(ctx, kind, "id-4", "acme")
					assertTenantDeleted(t, err)
					f.assertNoClaim(t, ctx, kind, "id-4")
				})
			})
		}
	}
}

// liveFault fails the tombstone read, so Record fails closed.
type liveFault struct{}

var errLiveFault = errors.New("tombstone read failed")

func (liveFault) deletedAt(context.Context, string) (time.Time, bool, error) {
	return time.Time{}, false, errLiveFault
}

func TestRecord_LivenessReadFailureFailsClosed(t *testing.T) {
	ctx := context.Background()
	idx, err := NewIdentityIndex(kvstoretest.NewGuardedMemoryStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = liveFault{}
	if _, err := kv.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, errLiveFault) {
		t.Fatalf("Record err = %v, want the tombstone read failure", err)
	}
	assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
	// The system tenant is never deleted and takes no liveness read.
	if _, err := kv.Record(ctx, IdentityUser, "u-2", ""); err != nil {
		t.Fatalf("Record for the system tenant: %v", err)
	}
}

// cancelOnCleanupStore refuses every call made on a cancelled context, as a
// store whose request was cancelled does, and counts the cleanup writes a
// refused Record makes: the guarded delete batches that applied and the
// single-key CompareAndDeletes attempted.
type cancelOnCleanupStore struct {
	*kvstoretest.GuardedMemoryStore
	deleteBatches int
	singleDeletes int
}

func (s *cancelOnCleanupStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	s.singleDeletes++
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return s.GuardedMemoryStore.CompareAndDelete(ctx, key, expected)
}

func (s *cancelOnCleanupStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if applied && err == nil && len(writes) > 0 && writes[0].Delete {
		s.deleteBatches++
	}
	return applied, err
}

// tombstoneAfterClaim answers "deleted" once afterClaim has run: the tenant's
// DeleteTenant lands between Record's claim and its liveness check.
type tombstoneAfterClaim struct{ deleted bool }

func (l *tombstoneAfterClaim) deletedAt(context.Context, string) (time.Time, bool, error) {
	return time.Time{}, l.deleted, nil
}

// A refused Record takes its claim and its per-tenant entry back together, on
// a context its caller cannot cancel: the caller cancels after the claim
// committed and before the cleanup runs, and the cleanup still deletes both
// keys in one guarded batch, with no single-key delete (go-qrdb#1787).
func TestRecord_RefusalCleanupSurvivesCancel(t *testing.T) {
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &cancelOnCleanupStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	idx, err := NewIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	live := &tombstoneAfterClaim{}
	kv.live = live
	kv.afterClaim = func() {
		live.deleted = true
		cancel()
	}
	_, err = kv.Record(reqCtx, IdentityUser, "u-1", "acme")
	assertTenantDeleted(t, err)
	if reqCtx.Err() == nil {
		t.Fatalf("the request context was not cancelled before the cleanup")
	}
	assertNoClaimOrEntry(t, context.Background(), kv, IdentityUser, "u-1", "acme")
	if store.deleteBatches != 1 || store.singleDeletes != 0 {
		t.Fatalf("cleanup ran %d guarded delete batches and %d single deletes, want one batch and none",
			store.deleteBatches, store.singleDeletes)
	}
}

var errAmbiguousCommit = errors.New("injected lost reply")

// ambiguousCommitStore applies the next claim batch and then reports an
// error, as a store does whose reply was lost after the write committed;
// with dropWrite set it reports the error without applying.
type ambiguousCommitStore struct {
	*kvstoretest.GuardedMemoryStore
	armed     bool
	dropWrite bool
}

func (s *ambiguousCommitStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !s.armed || (len(writes) > 0 && writes[0].Delete) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	s.armed = false
	if s.dropWrite {
		return false, errAmbiguousCommit
	}
	if _, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes); err != nil {
		return false, err
	}
	return false, errAmbiguousCommit
}

// A claim batch that committed but reported an error is read back, not
// assumed lost: a live tenant's create succeeds with the claim it wrote, and
// a deleted tenant's claim and entry are taken back like any refused claim
// (go-qrdb#1787). A batch that reported an error and wrote nothing returns
// the error.
func TestRecord_AmbiguousCommitIsReadBack(t *testing.T) {
	ctx := context.Background()
	newIndex := func(t *testing.T, store *ambiguousCommitStore) (*kvIdentityIndex, *tombstoneAfterClaim) {
		t.Helper()
		idx, err := NewIdentityIndex(store)
		if err != nil {
			t.Fatalf("NewIdentityIndex: %v", err)
		}
		kv := idx.(*kvIdentityIndex)
		live := &tombstoneAfterClaim{}
		kv.live = live
		return kv, live
	}

	t.Run("live tenant", func(t *testing.T) {
		store := &ambiguousCommitStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
		kv, _ := newIndex(t, store)
		token, err := kv.Record(ctx, IdentityUser, "u-1", "acme")
		if err != nil {
			t.Fatalf("Record after a committed batch reported an error: %v", err)
		}
		claim, held, err := kv.Lookup(ctx, IdentityUser, "u-1")
		if err != nil || !held || claim.Token != token {
			t.Fatalf("claim = %+v held=%v err=%v, want the token Record returned (%q)", claim, held, err, token)
		}
		if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != token {
			t.Fatalf("entry = %q, want %q", got, token)
		}
	})

	t.Run("tombstoned tenant", func(t *testing.T) {
		store := &ambiguousCommitStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
		kv, live := newIndex(t, store)
		kv.afterClaim = func() { live.deleted = true }
		_, err := kv.Record(ctx, IdentityUser, "u-1", "acme")
		assertTenantDeleted(t, err)
		assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
	})

	t.Run("nothing written", func(t *testing.T) {
		store := &ambiguousCommitStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true, dropWrite: true}
		kv, _ := newIndex(t, store)
		if _, err := kv.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, errAmbiguousCommit) {
			t.Fatalf("Record = %v, want the batch error", err)
		}
		assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
	})
}


// A Record that read the tenant's teardown fence, then paused while a whole
// teardown ran (tombstone, fence, entry sweep), cannot commit its batch: the
// fence moved, so the batch is refused before anything is written, and the
// retry finds the tombstone. Without the fence the batch committed after the
// sweep, and a writer that stopped before its liveness check left the claim
// and its entry for good (go-qrdb#1786, Codex round 4 on #2075).
func TestRecord_TeardownFenceRefusesAClaimReadBeforeIt(t *testing.T) {
	for _, kind := range []IdentityKind{IdentityUser, IdentityRole} {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			store := kvstoretest.NewGuardedMemoryStore()
			idx, err := NewIdentityIndex(store)
			if err != nil {
				t.Fatalf("NewIdentityIndex: %v", err)
			}
			kv := idx.(*kvIdentityIndex)
			live := &tombstoneAfterClaim{}
			kv.live = live
			tornDown := false
			kv.afterFence = func() {
				if tornDown {
					return
				}
				tornDown = true
				live.deleted = true
				if err := kv.RemoveTenantClaims(ctx, "acme"); err != nil {
					t.Errorf("RemoveTenantClaims: %v", err)
				}
			}
			committed := false
			kv.afterClaim = func() { committed = true }

			_, err = kv.Record(ctx, kind, "id-1", "acme")
			assertTenantDeleted(t, err)
			if committed {
				t.Fatalf("the claim batch committed after the teardown removed the tenant's entries")
			}
			assertNoClaimOrEntry(t, ctx, kv, kind, "id-1", "acme")
			fence, err := store.Get(ctx, identityFenceKey("acme"))
			if err != nil || len(fence) == 0 {
				t.Fatalf("fence = %q err=%v, want the nonce the teardown wrote", fence, err)
			}
		})
	}
}

// RemoveTenantClaims moves the fence before it lists: a guard taken on the
// fence before the call fails after it, and a second call moves it again.
func TestRemoveTenantClaims_MovesTheFence(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	idx, err := NewIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	guards, err := ClaimFenceGuards(ctx, kv, "acme")
	if err != nil || len(guards) != 1 {
		t.Fatalf("ClaimFenceGuards = %v, %v; want one guard", guards, err)
	}
	if moved, err := ClaimFenceMoved(ctx, store, guards); err != nil || moved {
		t.Fatalf("ClaimFenceMoved before a teardown = %v, %v", moved, err)
	}
	for pass := 0; pass < 2; pass++ {
		if err := kv.RemoveTenantClaims(ctx, "acme"); err != nil {
			t.Fatalf("RemoveTenantClaims: %v", err)
		}
		if moved, err := ClaimFenceMoved(ctx, store, guards); err != nil || !moved {
			t.Fatalf("pass %d: ClaimFenceMoved = %v, %v; want moved", pass, moved, err)
		}
		if guards, err = ClaimFenceGuards(ctx, kv, "acme"); err != nil {
			t.Fatalf("ClaimFenceGuards: %v", err)
		}
	}
	if guards, err := ClaimFenceGuards(ctx, kv, ""); err != nil || len(guards) != 0 {
		t.Fatalf("system tenant fence = %v, %v; want none", guards, err)
	}
	live := &tombstoneAfterClaim{deleted: true}
	kv.live = live
	_, err = ClaimFenceGuards(ctx, kv, "acme")
	assertTenantDeleted(t, err)
}

// cancelAfterCommitStore commits the next claim batch, then cancels the
// request and reports the cancel, as a store does whose reply missed the
// request's deadline.
type cancelAfterCommitStore struct {
	*kvstoretest.GuardedMemoryStore
	cancel context.CancelFunc
}

func (s *cancelAfterCommitStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if s.cancel == nil || (len(writes) > 0 && writes[0].Delete) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	if _, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes); err != nil {
		return false, err
	}
	s.cancel()
	s.cancel = nil
	return false, ctx.Err()
}

// A claim batch that committed while its request was canceled is taken back:
// the caller gets the cancel and no token, so a claim left stored would hold
// the id with nobody able to release it, and a retry of a caller-chosen id
// would report it taken (Codex round 4 on #2075).
func TestRecord_CanceledCommitIsTakenBack(t *testing.T) {
	reqCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &cancelAfterCommitStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), cancel: cancel}
	idx, err := NewIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	token, err := kv.Record(reqCtx, IdentityRole, "r-1", "acme")
	if !errors.Is(err, context.Canceled) || token != "" {
		t.Fatalf("Record = %q, %v; want no token and the cancel", token, err)
	}
	ctx := context.Background()
	assertNoClaimOrEntry(t, ctx, kv, IdentityRole, "r-1", "acme")
	again, err := kv.Record(ctx, IdentityRole, "r-1", "acme")
	if err != nil || again == "" {
		t.Fatalf("a second Record of the same id = %q, %v; want a fresh claim", again, err)
	}
}
