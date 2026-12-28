package tenant

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// TestProvisioningClaim_TombstoneTransferNeedsTheOwningTeardown: a pass
// that never committed its claim on the record does not take over an
// undone tombstone of the incarnation it read, nor does a pass whose token
// the tombstone does not carry; and a claim that was transferred is lost
// once the tombstone is released, so a stale pass's teardown fence refuses
// after the id is free again.
func TestProvisioningClaim_TombstoneTransferNeedsTheOwningTeardown(t *testing.T) {
	ctx := context.Background()
	store := seal.NewMemoryBackend()
	svc := undoneService(t, store, "node-a")
	created := time.Now().UTC().Add(-2 * ProvisioningReconcileAge)
	info := &TenantInfo{ID: "acme", Name: "acme", Status: StatusProvisioning, CreatedAt: created,
		cleanupClaim: &ProvisioningCleanupClaim{Holder: "owner", Until: time.Now().Add(time.Minute)}}
	ts := newUndoneTombstone(info, time.Now().UTC())
	require.Equal(t, "owner", ts.CleanupHolder, "the undo records the claim it ran under")
	require.NoError(t, putTombstone(ctx, store, "acme", ts))

	stale := &provisioningClaim{swap: svc.swapRecord, tombstones: svc.store.Get, id: "acme", created: created}
	assert.ErrorIs(t, stale.renew(ctx), errProvisioningImportInFlight, "a pass that never held the claim takes no tombstone over")
	assert.False(t, stale.transferred)

	other := &provisioningClaim{swap: svc.swapRecord, tombstones: svc.store.Get, id: "acme", created: created,
		token: "other", held: time.Now()}
	assert.ErrorIs(t, other.renew(ctx), errProvisioningImportInFlight, "another pass's undo is no claim of this pass")

	owner := &provisioningClaim{swap: svc.swapRecord, tombstones: svc.store.Get, id: "acme", created: created,
		token: "owner", held: time.Now()}
	require.NoError(t, owner.renew(ctx), "the owning teardown's claim passes to its tombstone")
	require.True(t, owner.transferred)
	require.NoError(t, owner.renew(ctx))

	page, err := svc.ListDeletedTenants(ctx, "", 0)
	require.NoError(t, err)
	require.Len(t, page.Tombstones, 1)
	assert.Empty(t, page.Tombstones[0].CleanupHolder, "the listing does not show a teardown's claim token")
	require.NoError(t, owner.renew(ctx), "listing leaves the stored claim in place")

	require.NoError(t, store.Delete(ctx, tombstoneKey("acme")))
	assert.ErrorIs(t, owner.renew(ctx), errProvisioningImportInFlight, "a released tombstone ends the transferred claim")
}
