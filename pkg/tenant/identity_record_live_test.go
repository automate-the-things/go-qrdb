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
	idx, err := newLiveIdentityIndex(kvstoretest.NewGuardedMemoryStore())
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
	idx, err := newLiveIdentityIndex(store)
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
// with dropWrite set it reports the error without applying, and with
// persist set as well it does so for every claim batch.
type ambiguousCommitStore struct {
	*kvstoretest.GuardedMemoryStore
	armed     bool
	dropWrite bool
	persist   bool
}

func (s *ambiguousCommitStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !s.armed || (len(writes) > 0 && writes[0].Delete) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	s.armed = s.persist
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
// (go-qrdb#1787). A batch that reported an error and wrote nothing is
// proposed again until its outcome is known (Codex round 2 on #2075); one
// that never lands returns the error once the read-back's bound runs out.
func TestRecord_AmbiguousCommitIsReadBack(t *testing.T) {
	ctx := context.Background()
	newIndex := func(t *testing.T, store *ambiguousCommitStore) (*kvIdentityIndex, *tombstoneAfterClaim) {
		t.Helper()
		idx, err := newLiveIdentityIndex(store)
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
		token, err := kv.Record(ctx, IdentityUser, "u-1", "acme")
		if err != nil {
			t.Fatalf("Record after a batch that wrote nothing reported an error: %v", err)
		}
		claim, held, err := kv.Lookup(ctx, IdentityUser, "u-1")
		if err != nil || !held || claim.Token != token {
			t.Fatalf("claim = %+v held=%v err=%v, want the token Record returned (%q)", claim, held, err, token)
		}
	})

	t.Run("never written", func(t *testing.T) {
		store := &ambiguousCommitStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true, dropWrite: true, persist: true}
		kv, _ := newIndex(t, store)
		if _, err := kv.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, errAmbiguousCommit) {
			t.Fatalf("Record = %v, want the batch error", err)
		}
		assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
	})
}

// lateLandingStore reports an error for the next claim batch without
// applying it, and keeps it to apply later, as a proposal does that is
// still in flight when its caller gives up waiting.
type lateLandingStore struct {
	*kvstoretest.GuardedMemoryStore
	armed   bool
	pending func()
	// onHold, when set, runs once the claim batch is held back, before the
	// error is reported, so a test can land another write in that window.
	onHold func()
}

func (s *lateLandingStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if !s.armed || (len(writes) > 0 && writes[0].Delete) {
		return s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	}
	s.armed = false
	s.pending = func() {
		_, _ = s.GuardedMemoryStore.PutAllIfAllUnchanged(context.Background(), guards, writes)
	}
	if s.onHold != nil {
		s.onHold()
	}
	return false, errAmbiguousCommit
}

// A claim batch whose proposal errored is still pending when Record reads
// the claim back held by another tenant's create, and so reports a conflict.
// The other holder then releases the id and the pending proposal lands: it
// must be refused, or the id stays claimed with no caller holding the token
// and no role record behind it (Codex round 5 on #2075).
func TestRecord_PendingProposalCannotLandAfterAConflict(t *testing.T) {
	ctx := context.Background()
	store := &lateLandingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	var other string
	store.onHold = func() {
		store.onHold = nil
		tok, rerr := idx.Record(ctx, IdentityRole, "r-1", "beta")
		if rerr != nil {
			t.Fatalf("competing Record: %v", rerr)
		}
		other = tok
	}

	_, err = idx.Record(ctx, IdentityRole, "r-1", "acme")
	var conflict *IdentityClaimConflictError
	if !errors.As(err, &conflict) {
		t.Fatalf("Record = %v, want a conflict with the competing claim", err)
	}
	if store.pending == nil || other == "" {
		t.Fatal("the first proposal was never held back behind a competing claim")
	}
	if err := idx.Forget(ctx, IdentityRole, "r-1", other); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	store.pending()

	if c, held, err := idx.Lookup(ctx, IdentityRole, "r-1"); err != nil || held {
		t.Fatalf("claim after the late proposal: %+v held=%v err=%v, want released", c, held, err)
	}
	requireAbsent(t, ctx, store, identityTenantEntryKey("acme", IdentityRole, "r-1"))
}

// A claim batch whose proposal errored and then applied AFTER Record's first
// read-back found nothing is still settled to the claim it wrote: Record
// keeps reconciling until the outcome is known rather than returning the
// error over a claim and entry it wrote (Codex round 2 on #2075).
func TestRecord_AmbiguousProposalLandingAfterTheReadBackIsSettled(t *testing.T) {
	ctx := context.Background()
	store := &lateLandingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = &tombstoneAfterClaim{}
	landed := false
	kv.afterReadBack = func() {
		if store.pending != nil && !landed {
			landed = true
			store.pending()
		}
	}

	token, err := kv.Record(ctx, IdentityUser, "u-1", "acme")
	if !landed {
		t.Fatal("the read-back never ran, so the late proposal never landed")
	}
	if err != nil {
		t.Fatalf("Record over a proposal that landed after the read-back = %v, want its token", err)
	}
	claim, held, err := kv.Lookup(ctx, IdentityUser, "u-1")
	if err != nil || !held || claim.Token != token {
		t.Fatalf("claim = %+v held=%v err=%v, want the token Record returned (%q)", claim, held, err, token)
	}
	if got := getString(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1")); got != token {
		t.Fatalf("entry = %q, want %q", got, token)
	}
}

// A claim settled by its re-proposal while the first proposal is still
// pending: a normal Forget then deletes the claim and entry, and the first
// proposal landing after it must not restore them (Codex round 4 on #2075).
func TestRecord_PendingFirstProposalCannotRestoreAForgottenClaim(t *testing.T) {
	ctx := context.Background()
	store := &lateLandingStore{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore(), armed: true}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}

	token, err := idx.Record(ctx, IdentityUser, "u-1", "acme")
	if err != nil {
		t.Fatalf("Record: %v", err)
	}
	if store.pending == nil {
		t.Fatal("the first proposal was never held back")
	}
	if err := idx.Forget(ctx, IdentityUser, "u-1", token); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	store.pending()

	if _, held, err := idx.Lookup(ctx, IdentityUser, "u-1"); err != nil || held {
		t.Fatalf("claim after the late proposal: held=%v err=%v, want released", held, err)
	}
	requireAbsent(t, ctx, store, identityTenantEntryKey("acme", IdentityUser, "u-1"))
}

// claimBatchCounter counts the claim batches proposed to the store (a
// teardown's deletes aside) and those the store refused.
type claimBatchCounter struct {
	*kvstoretest.GuardedMemoryStore
	proposed int
	refused  int
}

func (s *claimBatchCounter) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	applied, err := s.GuardedMemoryStore.PutAllIfAllUnchanged(ctx, guards, writes)
	if len(writes) > 0 && !writes[0].Delete {
		s.proposed++
		if err == nil && !applied {
			s.refused++
		}
	}
	return applied, err
}

// A Record that read the tenant's teardown fence and passed its liveness
// check, then paused while a whole teardown ran (tombstone, fence, entry
// sweep), cannot commit its batch: the store refuses it on the old fence,
// before anything is written, and Record reports the tenant retiring rather
// than retrying under a fresh fence. Without the fence the batch committed
// after the sweep, and a writer that stopped before its post-claim liveness
// check left the claim and its entry for good (go-qrdb#1786, Codex rounds 4
// and 2 on #2075).
func TestRecord_TeardownFenceRefusesAClaimReadBeforeIt(t *testing.T) {
	for _, kind := range []IdentityKind{IdentityUser, IdentityRole} {
		t.Run(string(kind), func(t *testing.T) {
			ctx := context.Background()
			store := &claimBatchCounter{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
			idx, err := newLiveIdentityIndex(store)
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
			if !tornDown {
				t.Fatal("the teardown never ran between the liveness check and the batch")
			}
			if !errors.Is(err, ErrIdentityTenantRetiring) {
				t.Fatalf("Record err = %v, want ErrIdentityTenantRetiring", err)
			}
			if store.refused != 1 || store.proposed != 1 {
				t.Fatalf("claim batches proposed=%d refused=%d, want the one batch refused on the old fence", store.proposed, store.refused)
			}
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

// A claim batch refused because the fence moved is not retried under a
// fresh read of the fence, even while the tenant still looks live: the
// moved fence means a teardown has begun, and a retry would commit a claim
// and an entry after its sweep listed them (Codex round 2 on #2075).
func TestRecord_MovedFenceRefusesWithoutAFreshFence(t *testing.T) {
	ctx := context.Background()
	store := &claimBatchCounter{GuardedMemoryStore: kvstoretest.NewGuardedMemoryStore()}
	idx, err := newLiveIdentityIndex(store)
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = &tombstoneAfterClaim{}
	moved := false
	kv.afterFence = func() {
		if moved {
			return
		}
		moved = true
		if err := writeFence(ctx, store, "acme"); err != nil {
			t.Errorf("writeFence: %v", err)
		}
	}

	_, err = kv.Record(ctx, IdentityUser, "u-1", "acme")
	if !errors.Is(err, ErrIdentityTenantRetiring) {
		t.Fatalf("Record err = %v, want ErrIdentityTenantRetiring", err)
	}
	if store.proposed != 1 {
		t.Fatalf("claim batches proposed = %d, want 1: no retry under a fresh fence", store.proposed)
	}
	assertNoClaimOrEntry(t, ctx, kv, IdentityUser, "u-1", "acme")
}

// RemoveTenantClaims moves the fence before it lists: a guard taken on the
// fence before the call fails after it, and a second call moves it again.
func TestRemoveTenantClaims_MovesTheFence(t *testing.T) {
	ctx := context.Background()
	store := kvstoretest.NewGuardedMemoryStore()
	idx, err := newLiveIdentityIndex(store)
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
	idx, err := newLiveIdentityIndex(store)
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
