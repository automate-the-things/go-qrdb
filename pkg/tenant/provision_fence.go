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
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// A provision fence marks a tenant whose create is still filling it: a tenant
// import creates the tenant, restores its databases while the record is
// StatusProvisioning, and only then activates it. The fence is one record
// beside the tenant record. It is committed in the same batch as the tenant
// record and deleted in the same batch that activates it, so a provisioning
// record of such a create never exists without its fence. While it exists no
// cleanup removes anything of the tenant: what the create restored may be the
// only thing the operator has, and a writer that is merely slow must not have
// its tenant removed under it.

// provisionFencePrefix is the keyspace of the provision fences. Like
// tombstonePrefix it is a sibling of metadataPrefix, so no scan of the tenant
// records returns a fence.
const provisionFencePrefix = "__sys:tenants-provision-fence/"

// provisionBeatPrefix is the keyspace of the beats of the creates that hold a
// fence.
const provisionBeatPrefix = "__sys:tenants-provision-beat/"

// ProvisionBeatInterval is how often a create made with WithProvisionFence
// advances its beat while it fills the tenant. It is well inside
// ProvisioningReconcileAge, so a create that is alive has always moved its
// beat within that bound.
const ProvisionBeatInterval = time.Minute

// provisionFenceKey is the key of tenantID's provision fence.
func provisionFenceKey(tenantID string) string { return provisionFencePrefix + tenantID }

// provisionBeatKey is the key of the beat of the create that holds tenantID's
// provision fence. Its value is a decimal counter.
func provisionBeatKey(tenantID string) string { return provisionBeatPrefix + tenantID }

// provisionHolder names who holds a provision fence.
type provisionHolder string

// provisionHolderImport is the holder of a fence its create committed.
const provisionHolderImport provisionHolder = "import"

// provisionFence is the value of a provision fence. What a write is compared
// against is the record's exact stored bytes, never a re-encoding of it.
type provisionFence struct {
	// Incarnation is minted once per create.
	Incarnation string `json:"incarnation"`

	// Holder is who holds the fence.
	Holder provisionHolder `json:"holder"`

	// Claim is the holder's own random token.
	Claim string `json:"claim"`
}

// WithProvisionFence makes the create commit a provision fence with the
// tenant record, in one batch. While the fence exists every undo and delete
// of the tenant is refused with *ProvisionCleanupRefusedError and removes
// nothing, including the undo CreateTenant itself runs when the first admin
// cannot be bound: the tenant then stays StatusProvisioning. The swap that
// ends the create, active or held (WithCreateSuspended), deletes the fence, after which the tenant is like any other.
//
// The create is refused with *ProvisionFenceUnavailableError, before it
// changes anything, when the metadata store cannot apply a guarded batch. It
// needs a first-admin binder (WithFirstAdmin) for every id: the fence ends
// with the swap that follows the bind.
func WithProvisionFence() CreateTenantOption {
	return func(c *createTenantConfig) { c.provisionFence = true }
}

// ProvisionFenceHeldError refuses a create of an id whose tenant another
// create is still filling under a provision fence.
type ProvisionFenceHeldError struct {
	TenantID string
}

func (e *ProvisionFenceHeldError) Error() string {
	return "tenant: tenant " + strconv.Quote(e.TenantID) + " is still being provisioned under a provision fence"
}

// ProvisionFenceUnavailableError refuses a create with WithProvisionFence on
// a metadata store that cannot make the fence part of a write.
type ProvisionFenceUnavailableError struct {
	TenantID string
}

func (e *ProvisionFenceUnavailableError) Error() string {
	return "tenant: tenant " + strconv.Quote(e.TenantID) + " cannot be created with a provision fence: the metadata store has no guarded batch"
}

// ProvisionSupersededError refuses a write of a create whose provision fence
// no longer holds the bytes that create committed. The write changed nothing.
type ProvisionSupersededError struct {
	TenantID string
}

func (e *ProvisionSupersededError) Error() string {
	return "tenant: the create of tenant " + strconv.Quote(e.TenantID) + " no longer holds its provision fence"
}

// ProvisionCleanupRefusedError refuses an undo or a delete of a tenant that
// carries a provision fence. Nothing of the tenant was removed.
type ProvisionCleanupRefusedError struct {
	TenantID string
}

func (e *ProvisionCleanupRefusedError) Error() string {
	return "tenant: tenant " + strconv.Quote(e.TenantID) + " carries a provision fence: its cleanup is refused and nothing was removed"
}

// ImportTargetNotEmptyError refuses an import into a tenant id that already
// has databases in the catalog.
type ImportTargetNotEmptyError struct {
	TenantID string

	// Databases are the names the catalog lists for the tenant, sorted.
	Databases []string
}

func (e *ImportTargetNotEmptyError) Error() string {
	return "tenant: tenant " + strconv.Quote(e.TenantID) + " cannot be imported: it already has databases: " + strings.Join(e.Databases, ", ")
}

// provisionBatcher is the guarded batch every write of a fence commits
// through: kvstore.MultiGuardedBatchKVStore's, or a seal backend's.
type provisionBatcher interface {
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (applied bool, err error)
}

// readProvisionFence returns the exact stored bytes of tenantID's provision
// fence, nil when there is none.
func readProvisionFence(ctx context.Context, read tombstoneReader, tenantID string) ([]byte, error) {
	data, err := read(ctx, provisionFenceKey(tenantID))
	if err != nil {
		if isAbsent(err) {
			return nil, nil
		}
		return nil, newStoreError("provision-fence-get", err)
	}
	return data, nil
}

// refuseFencedCleanup is the check every cleanup of a tenant makes after it
// has read the tenant's record and before it writes: it returns
// *ProvisionCleanupRefusedError when the tenant carries a provision fence.
// The fence commits with the record, so a record read without one is not
// fenced and never becomes so. A fence that cannot be read refuses too.
func refuseFencedCleanup(ctx context.Context, read tombstoneReader, tenantID string) error {
	fence, err := readProvisionFence(ctx, read, tenantID)
	if err != nil {
		return err
	}
	if fence != nil {
		return &ProvisionCleanupRefusedError{TenantID: tenantID}
	}
	return nil
}

// ProvisionCleanupRefused reports whether a cleanup of tenantID must leave it
// alone: *ProvisionCleanupRefusedError while the tenant carries a provision
// fence, the store's error when that cannot be read, else nil. A caller that
// undoes records of its own for a failed create asks it first.
func (s *TenantService) ProvisionCleanupRefused(ctx context.Context, tenantID string) error {
	return refuseFencedCleanup(ctx, s.store.Get, tenantID)
}

// ProvisionCleanupRefused reports whether a cleanup of tenantID must leave it
// alone. See TenantService.ProvisionCleanupRefused.
func (s *kvTenantService) ProvisionCleanupRefused(ctx context.Context, tenantID string) error {
	return refuseFencedCleanup(ctx, s.store.Get, tenantID)
}

// existsOrFenced returns err, the refusal of a create of tenantID, as
// *ProvisionFenceHeldError when it says the id is taken and the tenant that
// has it carries a provision fence. A caller that treats an existing tenant
// as success must not go on to write into one still being filled. The id is
// taken too when its volume pool assignment names another pool than the one
// this create asked for.
func existsOrFenced(ctx context.Context, read tombstoneReader, tenantID string, err error) error {
	var assigned *volume.TenantAlreadyAssignedError
	if !errors.Is(err, ErrTenantAlreadyExists) && !errors.As(err, &assigned) {
		return err
	}
	fence, rerr := readProvisionFence(ctx, read, tenantID)
	if rerr != nil {
		return rerr
	}
	if fence != nil {
		return &ProvisionFenceHeldError{TenantID: tenantID}
	}
	return err
}

// fencedCreate is one create made with WithProvisionFence.
type fencedCreate struct {
	id     string
	batch  provisionBatcher
	read   tombstoneReader
	logger *slog.Logger

	// fence is the exact bytes this create commits as its fence.
	fence []byte
}

// newFencedCreate prepares the fenced create of id in store, which read
// reads. It is called before the create has any side effect and refuses a
// store without a guarded batch: a read followed by a write is no substitute,
// since the write could land after another holder took the fence.
func newFencedCreate(store any, read tombstoneReader, id string, cfg createTenantConfig, logger *slog.Logger) (*fencedCreate, error) {
	if cfg.firstAdmin == nil {
		return nil, &FirstAdminRequiredError{TenantID: id}
	}
	batch, ok := store.(provisionBatcher)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return nil, &ProvisionFenceUnavailableError{TenantID: id}
	}
	fence, err := json.Marshal(provisionFence{
		Incarnation: rand.Text(),
		Holder:      provisionHolderImport,
		Claim:       rand.Text(),
	})
	if err != nil {
		return nil, &StoreError{Op: "marshal", Err: err}
	}
	return &fencedCreate{id: id, batch: batch, read: read, logger: logger, fence: fence}, nil
}

// commit writes record and the fence in one batch, only while the tenant's
// record, its tombstone and its fence are all absent. It is commitCreate for
// a fenced create: the same refusals, the same single retry after release
// freed an undone id, and the same *StoreError{Op: "put"} for an unknown
// outcome.
func (c *fencedCreate) commit(ctx context.Context, record []byte, release undoReleaser) error {
	put := func() (bool, error) {
		created, err := c.batch.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{
				{Key: metadataPrefix + c.id},
				{Key: tombstoneKey(c.id)},
				{Key: provisionFenceKey(c.id)},
			},
			[]kvstore.KV{
				{Key: metadataPrefix + c.id, Value: record},
				{Key: provisionFenceKey(c.id), Value: c.fence},
			})
		if err != nil {
			return false, &StoreError{Op: "put", Err: err}
		}
		return created, nil
	}
	created, err := put()
	if err != nil || created {
		return err
	}
	if release != nil {
		released, err := release(ctx, c.id)
		if err != nil {
			return err
		}
		if released {
			// Once, as in commitCreate.
			if created, err := put(); err != nil || created {
				return err
			}
		}
	}
	if err := checkTombstone(ctx, c.read, c.id, false); err != nil {
		return err
	}
	return existsOrFenced(ctx, c.read, c.id, ErrTenantAlreadyExists)
}

// bindFirstAdmin is bindFirstAdmin for a fenced create: the beat runs while
// the binder does, the swap that moves the record to end compares the fence,
// and a failure undoes nothing. The undo is refused without asking the store:
// a swap whose outcome is unknown may have landed, and its fence is then gone
// with it. What the binder bound stays too: beating has no UndoFirstAdmin.
func (c *fencedCreate) bindFirstAdmin(ctx context.Context, records tenantRecordReader, binder FirstAdminBinder, info *TenantInfo, end Status) error {
	beating := FirstAdminBinderFunc(func(ctx context.Context, info *TenantInfo) error {
		stop := c.startBeat(ctx)
		defer stop()
		return binder.BindFirstAdmin(ctx, info)
	})
	refuse := func(context.Context, string) error {
		return c.cleanupRefused()
	}
	endCreate := func(ctx context.Context, tenantID string) (*TenantInfo, error) {
		return swapTenantRecord(ctx, records, fencedActivation{c}, tenantID, endProvisioning(end))
	}
	return bindFirstAdmin(ctx, c.logger, beating, info, refuse, endCreate)
}

// cleanupRefused is the refusal of this create's own undo.
func (c *fencedCreate) cleanupRefused() error {
	return &ProvisionCleanupRefusedError{TenantID: c.id}
}

// fencedActivation is the swap a fenced create ends through: the active
// record, or the suspended one of a held create, is written, and the fence and its beat deleted, only
// while the record is the one read and the fence the one the create
// committed.
type fencedActivation struct{ *fencedCreate }

// CompareAndSwap implements tenantRecordSwapper. A swap lost to a write of
// the record alone reports false, so swapTenantRecord re-reads it; one lost
// to the fence is *ProvisionSupersededError.
func (a fencedActivation) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	swapped, err := a.batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{
			{Key: provisionFenceKey(a.id), Value: a.fence},
			{Key: key, Value: expected},
		},
		[]kvstore.KV{
			{Key: key, Value: next},
			{Key: provisionFenceKey(a.id), Delete: true},
			{Key: provisionBeatKey(a.id), Delete: true},
		})
	if err != nil || swapped {
		return swapped, err
	}
	fence, err := readProvisionFence(ctx, a.read, a.id)
	if err != nil {
		return false, err
	}
	if !bytes.Equal(fence, a.fence) {
		return false, &ProvisionSupersededError{TenantID: a.id}
	}
	return false, nil
}

// startBeat advances the create's beat every ProvisionBeatInterval until the
// returned stop is called, which waits for a beat being written. Each beat is
// guarded on the fence, so a create that lost it writes none.
func (c *fencedCreate) startBeat(ctx context.Context) (stop func()) {
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(ProvisionBeatInterval)
		defer ticker.Stop()
		for n := uint64(1); ; n++ {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
			applied, err := c.batch.PutAllIfAllUnchanged(ctx,
				[]kvstore.Guard{{Key: provisionFenceKey(c.id), Value: c.fence}},
				[]kvstore.KV{{Key: provisionBeatKey(c.id), Value: strconv.AppendUint(nil, n, 10)}})
			if err != nil {
				// The next beat tries again; a missed one only makes this
				// create look idle for longer.
				c.logger.Warn("tenant create: writing its provision beat failed",
					slog.String("tenant_id", c.id), slog.Any("error", err))
				continue
			}
			if !applied {
				c.logger.Warn("tenant create: its provision fence is held by another; no further beat",
					slog.String("tenant_id", c.id))
				return
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
