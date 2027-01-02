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

const (
	// provisionHolderImport is the holder of a fence its create committed.
	provisionHolderImport provisionHolder = "import"

	// provisionHolderCleanup is the holder of a fence a cleanup took over.
	provisionHolderCleanup provisionHolder = "cleanup"

	// provisionHolderReleased marks the stamps of a cleanup that is over. No
	// fence has it: the fence is deleted.
	provisionHolderReleased provisionHolder = "released"
)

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
// cannot be bound: the tenant then stays StatusProvisioning. Activation
// deletes the fence, after which the tenant is like any other.
//
// The create is refused with *ProvisionFenceUnavailableError, before it
// changes anything, when the metadata store cannot apply a guarded batch. It
// needs a first-admin binder (WithFirstAdmin) for every id: the fence ends
// with the activation that follows the bind.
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

// ProvisionFenceUnavailableError refuses a create with WithProvisionFence, or
// a cleanup of such a create, on a store that cannot make the fence part of a
// write. The refused call changed nothing in that store.
type ProvisionFenceUnavailableError struct {
	TenantID string
}

func (e *ProvisionFenceUnavailableError) Error() string {
	return "tenant: tenant " + strconv.Quote(e.TenantID) + " cannot be created or cleaned up under a provision fence: the store has no guarded write"
}

// ProvisionSupersededError refuses a write made under a provision fence that
// no longer holds the bytes the writer read or committed: the create's, once
// a cleanup took its fence over, or a cleanup's, once the create finished or
// another cleanup took over. The write changed nothing.
type ProvisionSupersededError struct {
	TenantID string
}

func (e *ProvisionSupersededError) Error() string {
	return "tenant: the provision fence of tenant " + strconv.Quote(e.TenantID) + " is no longer held by this caller"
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

// requireProvisionFence returns *ProvisionSupersededError unless fence is
// still the exact stored bytes of tenantID's provision fence.
func requireProvisionFence(ctx context.Context, read tombstoneReader, tenantID string, fence []byte) error {
	current, err := readProvisionFence(ctx, read, tenantID)
	if err != nil {
		return err
	}
	if !bytes.Equal(current, fence) {
		return &ProvisionSupersededError{TenantID: tenantID}
	}
	return nil
}

// provisionBatch returns the guarded batch of tenantID's metadata store. A
// store without one is refused with *ProvisionFenceUnavailableError: a read
// followed by a write is no substitute, since the write could land after
// another holder took the fence.
func provisionBatch(store any, tenantID string) (provisionBatcher, error) {
	batch, ok := store.(provisionBatcher)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return nil, &ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	return batch, nil
}

// takeOverProvision makes a cleanup the holder of tenantID's provision fence
// and returns the exact bytes of its claim. judged are the fence's bytes the
// caller decided on: they are compared in the batch that writes the claim,
// with the tenant's record as it is read here or its absence. An activation
// compares the same bytes, so of the two only the one that commits first
// does, and once a claim is committed nothing activates the tenant.
//
// A fence that holds other bytes by now is *ProvisionSupersededError. After a
// *StoreError the claim may still have been written; the next cleanup then
// finds it and takes it over like any other.
func takeOverProvision(ctx context.Context, store any, read tombstoneReader, tenantID string, judged []byte) ([]byte, error) {
	batch, err := provisionBatch(store, tenantID)
	if err != nil {
		return nil, err
	}
	var fence provisionFence
	if err := json.Unmarshal(judged, &fence); err != nil {
		return nil, &StoreError{Op: "provision-fence-unmarshal", Err: err}
	}
	fence.Holder, fence.Claim = provisionHolderCleanup, rand.Text()
	claim, err := json.Marshal(fence)
	if err != nil {
		return nil, &StoreError{Op: "marshal", Err: err}
	}
	for range maxTenantUpdateAttempts {
		record, err := read(ctx, metadataPrefix+tenantID)
		if err != nil && !isAbsent(err) {
			return nil, newStoreError("get", err)
		}
		taken, err := batch.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{
				{Key: provisionFenceKey(tenantID), Value: judged},
				{Key: metadataPrefix + tenantID, Value: record},
			},
			[]kvstore.KV{{Key: provisionFenceKey(tenantID), Value: claim}})
		if err != nil {
			return nil, &StoreError{Op: "put", Err: err}
		}
		if taken {
			return claim, nil
		}
		// Only the record changed when the fence is still the one judged.
		if err := requireProvisionFence(ctx, read, tenantID, judged); err != nil {
			return nil, err
		}
	}
	return nil, &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxTenantUpdateAttempts}
}

// releasedProvision returns the value that replaces claim, the exact bytes of
// a cleanup's fence, in every stamp once the cleanup has nothing left to
// write there. It names the same claim, so each cleanup leaves its own value.
func releasedProvision(claim []byte) ([]byte, error) {
	var fence provisionFence
	if err := json.Unmarshal(claim, &fence); err != nil {
		return nil, &StoreError{Op: "provision-fence-unmarshal", Err: err}
	}
	fence.Holder = provisionHolderReleased
	released, err := json.Marshal(fence)
	if err != nil {
		return nil, &StoreError{Op: "marshal", Err: err}
	}
	return released, nil
}

// relinquishProvision ends a cleanup: in one batch it marks tenantID's undone
// tombstone torn down, which lets its nodes acknowledge the undo, and deletes
// the fence with its beat, only while the fence holds claim. The tombstone
// stays. Until this commits the id cannot be created again, so it is called
// only after every stamp was released.
//
// A fence that holds other bytes by now is *ProvisionSupersededError. After a
// *StoreError the batch may still have been applied: the tenant then has no
// fence, and a cleanup finds nothing to do.
func relinquishProvision(ctx context.Context, store any, read tombstoneReader, tenantID string, claim []byte) error {
	batch, err := provisionBatch(store, tenantID)
	if err != nil {
		return err
	}
	for range maxTenantUpdateAttempts {
		if err := requireProvisionFence(ctx, read, tenantID, claim); err != nil {
			return err
		}
		tomb, stored, err := undoneTombstone(ctx, read, tenantID)
		if err != nil {
			return err
		}
		if tomb == nil {
			return ErrTenantNotFound
		}
		tomb.TornDown = true
		tornDown, err := json.Marshal(tomb)
		if err != nil {
			return &StoreError{Op: "marshal-tombstone", Err: err}
		}
		relinquished, err := batch.PutAllIfAllUnchanged(ctx,
			[]kvstore.Guard{
				{Key: provisionFenceKey(tenantID), Value: claim},
				{Key: tombstoneKey(tenantID), Value: stored},
			},
			[]kvstore.KV{
				{Key: tombstoneKey(tenantID), Value: tornDown},
				{Key: provisionFenceKey(tenantID), Delete: true},
				{Key: provisionBeatKey(tenantID), Delete: true},
			})
		if err != nil {
			return &StoreError{Op: "put", Err: err}
		}
		if relinquished {
			return nil
		}
	}
	return &ConcurrentUpdateError{TenantID: tenantID, Attempts: maxTenantUpdateAttempts}
}

// undoneTombstone returns tenantID's undone tombstone with its exact stored
// bytes, and nil for both when the id has no tombstone. A tombstone that
// retires the id, or does not decode, is *TenantDeletedError.
func undoneTombstone(ctx context.Context, read tombstoneReader, tenantID string) (*Tombstone, []byte, error) {
	stored, err := read(ctx, tombstoneKey(tenantID))
	if err != nil && !isAbsent(err) {
		return nil, nil, newStoreError("tombstone-get", err)
	}
	if err != nil || stored == nil {
		return nil, nil, nil
	}
	var tomb Tombstone
	if err := json.Unmarshal(stored, &tomb); err != nil {
		return nil, nil, &TenantDeletedError{TenantID: tenantID}
	}
	if !tomb.Undone() {
		return nil, nil, &TenantDeletedError{TenantID: tenantID, DeletedAt: tomb.DeletedAt}
	}
	return &tomb, stored, nil
}

// ProvisionStamper copies the claim of a cleanup into every store other than
// the tenant metadata store that the tenant's create writes.
type ProvisionStamper interface {
	// Stamp stamps those stores with fence, the exact bytes of tenantID's
	// provision fence. It calls held between its read of a stamp and the
	// swap that replaces it: held returns *ProvisionSupersededError once the
	// tenant's fence is not fence any more, and nothing is then replaced.
	Stamp(ctx context.Context, tenantID string, fence []byte, held func(context.Context) error) error
}

// provisionUndoStamper is the ProvisionStamper of a cleanup that also undoes
// the create it took over from. UndoCreateTenant asks for it.
type provisionUndoStamper interface {
	ProvisionStamper

	// Guard returns what the undo's writes outside the tenant metadata store
	// are compared with: ctx, which makes every proposal of a replicated
	// store carry the compare, and the same compare as a guard, for a store
	// that is written directly. The guard's value is the claim last stamped,
	// nil when nothing was stamped.
	Guard(ctx context.Context, tenantID string) (context.Context, kvstore.Guard, error)

	// Release replaces claim with released in the stamps of tenantID: those
	// of its home when home is set, else those that outlive the tenant. A
	// stamp that already holds released is left; any other value is
	// *ProvisionSupersededError.
	Release(ctx context.Context, tenantID string, claim, released []byte, home bool) error
}

// cleanUpProvision answers ProvisionCleanupRefused. A context that carries a
// ProvisionStamper, under the key (*ProvisionStamper)(nil), is a cleanup's:
// the fence that is read is then taken over and the claim stamped before the
// refusal is returned.
func cleanUpProvision(ctx context.Context, store any, read tombstoneReader, tenantID string) error {
	stamper, cleanup := ctx.Value((*ProvisionStamper)(nil)).(ProvisionStamper)
	if !cleanup {
		return refuseFencedCleanup(ctx, read, tenantID)
	}
	judged, err := readProvisionFence(ctx, read, tenantID)
	if err != nil || judged == nil {
		return err
	}
	claim, err := takeOverProvision(ctx, store, read, tenantID, judged)
	if err != nil {
		return err
	}
	held := func(ctx context.Context) error {
		return requireProvisionFence(ctx, read, tenantID, claim)
	}
	if err := stamper.Stamp(ctx, tenantID, claim, held); err != nil {
		return err
	}
	return &ProvisionCleanupRefusedError{TenantID: tenantID}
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
//
// It only reads, unless ctx carries the ProvisionStamper of a cleanup, as
// that of service.ProvisionCleanup does: the fence is then taken over from
// its create and the claim stamped, after which every write the create still
// makes is refused. The answer stays the same and nothing is removed.
func (s *TenantService) ProvisionCleanupRefused(ctx context.Context, tenantID string) error {
	return cleanUpProvision(ctx, s.store, s.store.Get, tenantID)
}

// ProvisionCleanupRefused reports whether a cleanup of tenantID must leave it
// alone. See TenantService.ProvisionCleanupRefused.
func (s *kvTenantService) ProvisionCleanupRefused(ctx context.Context, tenantID string) error {
	return cleanUpProvision(ctx, s.store, s.store.Get, tenantID)
}

// existsOrFenced returns err, the refusal of a create of tenantID, as
// *ProvisionFenceHeldError when it says the id is taken and the tenant that
// has it carries a provision fence. A caller that treats an existing tenant
// as success must not go on to write into one still being filled.
func existsOrFenced(ctx context.Context, read tombstoneReader, tenantID string, err error) error {
	if !errors.Is(err, ErrTenantAlreadyExists) {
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

	// end is the status the create ends in (createEndStatus).
	end Status
}

// newFencedCreate prepares the fenced create of id in store, which read
// reads. It is called before the create has any side effect and refuses a
// store without a guarded batch.
func newFencedCreate(store any, read tombstoneReader, id string, cfg createTenantConfig, logger *slog.Logger) (*fencedCreate, error) {
	if cfg.firstAdmin == nil {
		return nil, &FirstAdminRequiredError{TenantID: id}
	}
	batch, err := provisionBatch(store, id)
	if err != nil {
		return nil, err
	}
	fence, err := json.Marshal(provisionFence{
		Incarnation: rand.Text(),
		Holder:      provisionHolderImport,
		Claim:       rand.Text(),
	})
	if err != nil {
		return nil, &StoreError{Op: "marshal", Err: err}
	}
	return &fencedCreate{id: id, batch: batch, read: read, logger: logger, fence: fence, end: createEndStatus(cfg.createSuspended)}, nil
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
// the binder does, the activation compares the fence, and a failure undoes
// nothing. The undo is refused without asking the store: an activation whose
// outcome is unknown may have landed, and its fence is then gone with it.
func (c *fencedCreate) bindFirstAdmin(ctx context.Context, records tenantRecordReader, binder FirstAdminBinder, info *TenantInfo) error {
	beating := FirstAdminBinderFunc(func(ctx context.Context, info *TenantInfo) error {
		stop := c.startBeat(ctx)
		defer stop()
		return binder.BindFirstAdmin(ctx, info)
	})
	refuse := func(context.Context, string) error {
		return c.cleanupRefused()
	}
	activate := func(ctx context.Context, tenantID string) (*TenantInfo, error) {
		return swapTenantRecord(ctx, records, fencedActivation{c}, tenantID, endProvisioning(c.end))
	}
	return bindFirstAdmin(ctx, c.logger, beating, info, refuse, activate)
}

// cleanupRefused is the refusal of this create's own undo.
func (c *fencedCreate) cleanupRefused() error {
	return &ProvisionCleanupRefusedError{TenantID: c.id}
}

// fencedActivation is the swap a fenced create activates its record through:
// the record in the status the create ends in (active, or suspended for a held
// create) is written, and the fence and its beat deleted, only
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
	return false, requireProvisionFence(ctx, a.read, a.id, a.fence)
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
