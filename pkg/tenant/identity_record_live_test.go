package tenant

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// gatedReleaser holds DeleteTenant between its fence (the tombstone) and its
// identity sweep, so a test can land a Record in that window.
type gatedReleaser struct {
	inner   IdentityReleaser
	fenced  chan struct{}
	release chan struct{}
}

func (g *gatedReleaser) ReleaseTenantIdentities(ctx context.Context, tenantID string) (IdentityRelease, error) {
	if g.fenced != nil {
		close(g.fenced)
		g.fenced = nil
		<-g.release
	}
	return g.inner.ReleaseTenantIdentities(ctx, tenantID)
}

type liveRecordFixture struct {
	svc      identityTeardownService
	index    *kvIdentityIndex
	releaser *gatedReleaser
}

func newLiveRecordFixture(t *testing.T, ctx context.Context, svc identityTeardownService, reg *seal.BarrierRegistry) *liveRecordFixture {
	t.Helper()
	resolver, err := NewStoreResolver(kvstore.NewMemoryKVStore(), reg, svc)
	if err != nil {
		t.Fatalf("NewStoreResolver: %v", err)
	}
	homes, err := NewLocalHomes(reg)
	if err != nil {
		t.Fatalf("NewLocalHomes: %v", err)
	}
	resolver.(HomeRouter).SetHomeStoreSource(homes)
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
	if _, err := svc.CreateTenant(ctx, "acme", "acme", IsolationBarrier, testFirstAdmin()); err != nil {
		t.Fatalf("CreateTenant: %v", err)
	}
	return f
}

// liveRecordModes builds the seal-backed tenant service of a standalone node
// and of a raft node, each with the barrier registry its tenants resolve
// through: every tenant is isolated (ruling 1897), so a claim is only ever
// recorded for a tenant whose home a real registry backs.
func liveRecordModes() map[string]func(t *testing.T) (identityTeardownService, *seal.BarrierRegistry) {
	return map[string]func(t *testing.T) (identityTeardownService, *seal.BarrierRegistry){
		"standalone": func(t *testing.T) (identityTeardownService, *seal.BarrierRegistry) {
			return newTestService(t)
		},
		"raft": func(t *testing.T) (identityTeardownService, *seal.BarrierRegistry) {
			return newRaftService(t)
		},
	}
}

func (f *liveRecordFixture) assertNoClaim(t *testing.T, ctx context.Context, kind IdentityKind, id string) {
	t.Helper()
	claim, held, err := f.index.Lookup(ctx, kind, id)
	if err != nil {
		t.Fatalf("Lookup: %v", err)
	}
	if held {
		t.Fatalf("a claim for the deleted tenant survived: %+v", claim)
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
	for mode, build := range liveRecordModes() {
		for kname, kind := range kinds {
			t.Run(mode+"/"+kname, func(t *testing.T) {
				// Every tenant is isolated (ruling 1897): a live tenant's
				// records live in its home store, so Record writes no claim
				// and never enters the claim-then-check window a delete
				// could land in. The window is reached only once the
				// tenant's record is gone, which the two subtests below
				// drive.
				t.Run("live tenant's record takes no claim to race", func(t *testing.T) {
					ctx := adminCtx()
					svc, reg := build(t)
					f := newLiveRecordFixture(t, ctx, svc, reg)
					f.index.afterClaim = func() {
						t.Errorf("Record of a live isolated tenant entered the claim window")
					}
					token, err := f.index.Record(ctx, kind, "id-1", "acme")
					if err != nil {
						t.Fatalf("Record of a live tenant: %v", err)
					}
					if token != "" {
						t.Fatalf("Record of a live isolated tenant returned claim token %q, want none", token)
					}
					f.assertNoClaim(t, ctx, kind, "id-1")
					if err := f.svc.DeleteTenant(ctx, "acme"); err != nil {
						t.Fatalf("DeleteTenant: %v", err)
					}
					f.assertNoClaim(t, ctx, kind, "id-1")
				})

				t.Run("create lands between the fence and the sweep", func(t *testing.T) {
					ctx := adminCtx()
					svc, reg := build(t)
					f := newLiveRecordFixture(t, ctx, svc, reg)
					f.releaser.fenced = make(chan struct{})
					f.releaser.release = make(chan struct{})
					fenced := f.releaser.fenced
					deleted := make(chan error, 1)
					go func() { deleted <- f.svc.DeleteTenant(ctx, "acme") }()
					select {
					case <-fenced:
					case err := <-deleted:
						t.Fatalf("DeleteTenant returned before it fenced: %v", err)
					}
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
					svc, reg := build(t)
					f := newLiveRecordFixture(t, ctx, svc, reg)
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
	idx, err := NewIdentityIndex(kvstore.NewMemoryKVStore())
	if err != nil {
		t.Fatalf("NewIdentityIndex: %v", err)
	}
	kv := idx.(*kvIdentityIndex)
	kv.live = liveFault{}
	if _, err := kv.Record(ctx, IdentityUser, "u-1", "acme"); !errors.Is(err, errLiveFault) {
		t.Fatalf("Record err = %v, want the tombstone read failure", err)
	}
	if _, held, _ := kv.Lookup(ctx, IdentityUser, "u-1"); held {
		t.Fatalf("a claim survived a failed liveness check")
	}
	// The system tenant is never deleted and takes no liveness read.
	if _, err := kv.Record(ctx, IdentityUser, "u-2", ""); err != nil {
		t.Fatalf("Record for the system tenant: %v", err)
	}
}
