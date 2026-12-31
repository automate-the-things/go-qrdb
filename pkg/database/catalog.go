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

package database

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// CatalogKeyPrefix is the key prefix of every database catalog record. A
// record's key is CatalogKeyPrefix + <tenant> + "/" + <name> (CatalogKey).
const CatalogKeyPrefix = "__sys:dbcatalog/"

// CatalogKey returns the key of the catalog record of tenantID's database
// name. The system tenant's two spellings ("" and tenantid.System) map to one
// key, so a record written under one is found under the other.
func CatalogKey(tenantID, name string) string {
	return CatalogKeyPrefix + tenantid.Normalize(tenantID) + "/" + name
}

// errEmptyProvisionStamp refuses a provision stamp without a value, which
// would name no holder.
var errEmptyProvisionStamp = errors.New("database: a provision stamp must not be empty")

// catalogGenerationPrefix is the key prefix of the per-name generation
// counters (catalogGenerationKey).
const catalogGenerationPrefix = "__sys:dbgeneration/"

// catalogGenerationKey is the key of the generation counter of tenantID's
// database name: the highest generation any create of the name was given,
// as 8 big-endian bytes. It lives in the same store as the name's record
// and Delete never removes it, so there is one key per name ever created
// and a name created again after a drop counts on from its last create.
func catalogGenerationKey(tenantID, name string) string {
	return catalogGenerationPrefix + tenantid.Normalize(tenantID) + "/" + name
}

// generationCounter is the last generation the counter at key holds:
// zero for an absent counter (nil, kvstore.KVStore.Get's absent value),
// its big-endian value for an 8-byte one. Any other value, a stored empty
// one included, cannot say which generations were issued: restarting it
// would hand a recreated name a generation an earlier create already had,
// so it is refused (*CatalogGenerationCorruptError).
func generationCounter(key string, current []byte) (uint64, error) {
	switch {
	case current == nil:
		return 0, nil
	case len(current) == 8:
		return binary.BigEndian.Uint64(current), nil
	default:
		return 0, &CatalogGenerationCorruptError{Key: key, Size: len(current)}
	}
}

// requireCounterPresent tells, after a write guarded on the counter at
// key being absent (current nil) was refused, a counter another create
// wrote meanwhile, which a retry reads, from one that is present but
// stored empty, which every retry would be refused by again: a store whose
// Get reports a stored empty value as absent. The latter is refused
// (*CatalogGenerationCorruptError) rather than retried until the context
// ends.
func requireCounterPresent(ctx context.Context, store kvstore.KVStore, key string, current []byte) error {
	if current != nil {
		return nil
	}
	// A Get cannot tell an absent counter from a stored empty one; Exists
	// can. An absent counter -- a record written before counters existed,
	// dropped since -- is no fault: the create retries. Only a counter that
	// is present and empty is refused.
	present, err := store.Exists(ctx, key)
	if err != nil {
		return err
	}
	if !present {
		return nil
	}
	again, err := store.Get(ctx, key)
	if err != nil {
		return err
	}
	if len(again) == 0 {
		return &CatalogGenerationCorruptError{Key: key, Size: 0}
	}
	return nil
}

// publishNumbered numbers meta and publishes its record in one atomic
// write, on a store with a multi-key guarded batch: the batch advances the
// name's counter and creates the record, with the extension that holds its
// generation (recordExtension), only while the counter still holds
// what was read and the record is absent. The record is never visible with
// a generation lower than one already issued (invariant D3,
// docs/plans/923.md): there is no window between numbering and publishing
// for a later create to publish, be dropped and be seen in. A counter that
// moved is read again; a record already there is reported as not stored.
// It returns the record's bytes it wrote, or last tried to write. Every error is a
// *CatalogWriteError naming the record, the write the create makes; a
// corrupt counter's cause names the counter.
//
// The batch is applied only while every one of fences holds too
// (WithCatalogGuard). A create whose fence is gone wrote nothing and is
// refused with *tenant.ProvisionSupersededError, and one whose store refuses
// the batch with *tenant.ProvisionFenceUnavailableError; these two are
// returned as they are (provisionRefused).
func publishNumbered(ctx context.Context, store kvstore.MultiGuardedBatchKVStore, key string, meta DatabaseMeta, fences ...kvstore.Guard) ([]byte, bool, error) {
	genKey := catalogGenerationKey(meta.TenantID, meta.Name)
	revKey := catalogRevisionKey(meta.TenantID, meta.Name)
	for {
		current, err := store.Get(ctx, genKey)
		if err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		// The record's revision advances with it (catalogRevisionKey): a
		// name created again counts on from its last record's revision.
		rev, nextRev, err := readRevision(ctx, store, revKey)
		if err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		last, err := generationCounter(genKey, current)
		if err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		next := make([]byte, 8)
		binary.BigEndian.PutUint64(next, last+1)
		meta.Generation = last + 1
		data, extension, err := encodeCatalogRecord(meta)
		if err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		applied, err := store.PutAllIfAllUnchanged(ctx,
			append([]kvstore.Guard{{Key: genKey, Value: current}, {Key: key}, {Key: revKey, Value: rev}}, fences...),
			[]kvstore.KV{{Key: genKey, Value: next}, {Key: key, Value: data}, {Key: catalogExtensionKey(key), Value: extension}, {Key: revKey, Value: nextRev}})
		if err != nil {
			var unsupported *kvstore.GuardedBatchUnsupportedError
			if len(fences) > 0 && errors.As(err, &unsupported) {
				return nil, false, &tenant.ProvisionFenceUnavailableError{TenantID: meta.TenantID}
			}
			// An unmarked batch error is an unknown outcome (kvstore
			// MultiGuardedBatchKVStore): the batch may have committed, so the
			// create settles it by reading back (createOutcomeUnknown). Only
			// kvstore.ErrNotApplied proves nothing was written.
			if !errors.Is(err, kvstore.ErrNotApplied) {
				err = &batchOutcomeUnknownError{Err: err}
			}
			return data, false, &CatalogWriteError{Key: key, Err: err}
		}
		if applied {
			return data, true, nil
		}
		// A caller whose fence is gone must stop whether or not the name is
		// taken too, so the fences are looked at first.
		if err := requireFences(ctx, store, meta.TenantID, fences); err != nil {
			if !provisionRefused(err) {
				err = &CatalogWriteError{Key: key, Err: err}
			}
			return nil, false, err
		}
		existing, err := store.Get(ctx, key)
		if err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		if existing != nil {
			return nil, false, nil
		}
		if err := requireCounterPresent(ctx, store, genKey, current); err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
		if err := ctx.Err(); err != nil {
			return nil, false, &CatalogWriteError{Key: key, Err: err}
		}
	}
}

// catalogExtensionPrefix is the key prefix of the record extensions
// (catalogExtensionKey).
const catalogExtensionPrefix = "__sys:dbrecord/"

// catalogExtensionKey is the key of the extension of the record at
// recordKey, in the record's store: the fields of DatabaseMeta a released
// binary does not know (recordExtension). Every reader of a record refuses a
// field it does not know (decodeCatalogRecord), so a field added to the
// stored record stops each member still on the older binary at the first
// record that holds it; a key beside the record does not disturb it.
func catalogExtensionKey(recordKey string) string {
	return catalogExtensionPrefix + strings.TrimPrefix(recordKey, CatalogKeyPrefix)
}

// recordExtension is the stored form of a record's extension. It is written
// in the guarded batch that writes the record (publishNumbered, swapRecord)
// and removed in the one that deletes it (deleteRecord). An older binary
// writes, moves and deletes the record alone, so the extension names what it
// describes: it says nothing of a record of another incarnation, and its
// DataDirDefault nothing of another DataDir.
type recordExtension struct {
	Incarnation    string `json:"incarnation,omitempty"`
	DataDir        string `json:"data_dir,omitempty"`
	DataDirDefault bool   `json:"data_dir_default,omitempty"`
	Generation     uint64 `json:"generation,omitempty"`
}

// encodeCatalogRecord returns the stored form of meta: the record, holding
// only fields every released reader of it knows, and its extension.
func encodeCatalogRecord(meta DatabaseMeta) (record, extension []byte, err error) {
	extension, err = json.Marshal(recordExtension{
		Incarnation:    meta.Incarnation,
		DataDir:        meta.DataDir,
		DataDirDefault: meta.DataDirDefault,
		Generation:     meta.Generation,
	})
	if err != nil {
		return nil, nil, err
	}
	meta.DataDirDefault, meta.Generation = false, 0
	record, err = json.Marshal(meta)
	if err != nil {
		return nil, nil, err
	}
	return record, extension, nil
}

// extendRecord fills meta, the record at recordKey, from data, the value of
// its extension key (nil when absent). It reports whether the extension was
// written with the record as it is; when it was not, the two may have been
// read across a write, and the caller reads them again (readCatalogRecord).
func extendRecord(recordKey string, meta *DatabaseMeta, data []byte) (bool, error) {
	if data == nil {
		return false, nil
	}
	var ext recordExtension
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ext); err != nil {
		return false, &CatalogReadError{Key: catalogExtensionKey(recordKey), Err: err}
	}
	if ext.Incarnation != meta.Incarnation {
		return false, nil
	}
	meta.Generation = ext.Generation
	if ext.DataDir != meta.DataDir {
		return false, nil
	}
	meta.DataDirDefault = ext.DataDirDefault
	return true, nil
}

// storedRecord is a catalog record as one read found it: its bytes, its
// extension's, and the record both decode to. data is nil when there is no
// record.
type storedRecord struct {
	data, extension []byte
	meta            DatabaseMeta
}

// readCatalogRecord reads the record at key and its extension. The two are
// two reads, so a write may land between them: an extension that was not
// written with the record is believed only once a second read finds both
// unchanged. Then an older binary wrote the record, or it was written before
// extensions existed; until then the record's generation is not settled (D3,
// docs/plans/923.md) and it is not returned.
func readCatalogRecord(ctx context.Context, store kvstore.KVStore, key string) (storedRecord, error) {
	var last storedRecord
	for {
		var rec storedRecord
		var err error
		if rec.data, err = store.Get(ctx, key); err != nil {
			return storedRecord{}, &CatalogReadError{Key: key, Err: err}
		}
		if rec.data == nil {
			return storedRecord{}, nil
		}
		if rec.meta, err = decodeCatalogRecord(key, rec.data); err != nil {
			return storedRecord{}, err
		}
		extKey := catalogExtensionKey(key)
		if rec.extension, err = store.Get(ctx, extKey); err != nil {
			return storedRecord{}, &CatalogReadError{Key: extKey, Err: err}
		}
		written, err := extendRecord(key, &rec.meta, rec.extension)
		if err != nil {
			return storedRecord{}, err
		}
		if written || (bytes.Equal(rec.data, last.data) && bytes.Equal(rec.extension, last.extension)) {
			return rec, nil
		}
		if err := ctx.Err(); err != nil {
			return storedRecord{}, &CatalogReadError{Key: key, Err: err}
		}
		last = rec
	}
}

// deleteRecord deletes the record at key while it still holds data, and its
// extension with it in one guarded batch, so a later create of the name finds
// neither. A store without a multi-key guarded batch holds no extension
// (swapRecord) and deletes the record alone.
func deleteRecord(ctx context.Context, store kvstore.AtomicKVStore, key string, data []byte) (bool, error) {
	batch, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return store.CompareAndDelete(ctx, key, data)
	}
	return batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: key, Value: data}},
		[]kvstore.KV{{Key: key, Delete: true}, {Key: catalogExtensionKey(key), Delete: true}})
}

// batchOutcomeUnknownError marks an error a create's guarded batch returned
// without kvstore.ErrNotApplied: the batch may have committed, and the
// caller must read back before it treats the create as failed.
type batchOutcomeUnknownError struct {
	Err error
}

func (e *batchOutcomeUnknownError) Error() string { return e.Err.Error() }

func (e *batchOutcomeUnknownError) Unwrap() error { return e.Err }

// RootClaimKeyPrefix is the system-store key prefix of the root claims of
// databases whose records live in an isolated tenant's home store. A claim
// holds only a record's placement (tenant, incarnation, backend, protocol,
// mode, data_dir), never its connection, SQL or barrier settings, so the
// store roots a database owns stay readable while its tenant's home is
// sealed: a root-collision check never needs to unseal a tenant to keep
// another tenant's database off its roots. A claim's key is
// RootClaimKeyPrefix + <tenant> + "/" + <incarnation>. Neither the key nor
// the record holds the database's name: the system store never names an
// isolated tenant's database, and the incarnation finds its record in the
// tenant's home. An explicit data_dir is claimed as it is, since the
// collision check compares it.
const RootClaimKeyPrefix = "__sys:dbrootclaim/"

// RootClaimIndexedPrefix marks, per tenant, that the tenant's root claims
// cover every record in its home store: ListAll writes it after it has
// claimed every record it read there. A sealed tenant without the marker
// (records created before claims existed, never listed since, or a record
// with no incarnation to claim it by) cannot be skipped and fails a root
// listing closed.
const RootClaimIndexedPrefix = "__sys:dbrootclaim-indexed/"

func rootClaimKey(tenantID, incarnation string) string {
	return RootClaimKeyPrefix + tenantid.Normalize(tenantID) + "/" + incarnation
}

// rootClaimIncarnationError refuses to claim the root of a record with no
// incarnation: a claim names its record by incarnation alone, so nothing
// could tell whose the claim is.
type rootClaimIncarnationError struct{ TenantID string }

func (e *rootClaimIncarnationError) Error() string {
	return fmt.Sprintf("database: root claim of tenant %q names no database incarnation", tenantid.Normalize(e.TenantID))
}

func rootClaimIndexedKey(tenantID string) string {
	return RootClaimIndexedPrefix + tenantid.Normalize(tenantID)
}

// rootClaim is the placement-only projection of meta a root claim stores.
func rootClaim(meta DatabaseMeta, state string, claimedAt time.Time) ([]byte, error) {
	return json.Marshal(rootClaimRecord{
		DatabaseMeta: claimPlacement(meta),
		State:        state,
		ClaimedAt:    claimedAt.UTC(),
	})
}

// movingRootClaim is the committed claim of an update moving before's root
// to after's: it holds both, so a sealed-tenant root listing sees whichever
// root the record holds until the update's outcome is established
// (updateOnce), and both while it cannot be.
func movingRootClaim(before, after DatabaseMeta, claimedAt time.Time) ([]byte, error) {
	prior := claimPlacement(before)
	return json.Marshal(rootClaimRecord{
		DatabaseMeta: claimPlacement(after),
		Prior:        &prior,
		State:        claimCommitted,
		ClaimedAt:    claimedAt.UTC(),
	})
}

// catalogRevisionPrefix is the key prefix of the per-name record revisions
// (catalogRevisionKey).
const catalogRevisionPrefix = "__sys:dbrevision/"

// catalogRevisionKey is the key of the revision of tenantID's record name:
// a count, as 8 big-endian bytes, that every write of the record advances
// from the value it read, in the same guarded batch as the record write
// (Create, updateOnce -- a drop's fence and its rollback are updates --
// and fenceRecordWriter). It only ever grows, so no later write can bring
// back a (record, revision) pair a paused writer is guarded on, as the
// record's bytes alone can come back (a reverted update, a second fence): a
// writer whose read predates any other write of the record is refused (D3,
// docs/plans/923.md). It lives in the record's store and, like the
// generation counter, Delete never removes it.
func catalogRevisionKey(tenantID, name string) string {
	return catalogRevisionPrefix + tenantid.Normalize(tenantID) + "/" + name
}

// nextRevision is the revision after current, the value read at key: one
// for an absent revision (a record written before revisions existed, or
// none yet), the big-endian successor of an 8-byte one. Any other value
// cannot be advanced past every earlier one and is refused.
func nextRevision(key string, current []byte) ([]byte, error) {
	var last uint64
	switch {
	case current == nil:
	case len(current) == 8:
		last = binary.BigEndian.Uint64(current)
	default:
		return nil, &CatalogReadError{Key: key, Err: fmt.Errorf("record revision holds %d bytes, want 8", len(current))}
	}
	next := make([]byte, 8)
	binary.BigEndian.PutUint64(next, last+1)
	return next, nil
}

// readRevision reads the revision at key and its successor.
func readRevision(ctx context.Context, store kvstore.KVStore, key string) ([]byte, []byte, error) {
	current, err := store.Get(ctx, key)
	if err != nil {
		return nil, nil, &CatalogReadError{Key: key, Err: err}
	}
	if current == nil {
		// A Get cannot tell an absent revision from a stored empty one,
		// which every guard on "absent" is refused by: the write would be
		// retried until its context ends. Exists can (requireCounterPresent);
		// a revision present by then may be one another writer has just
		// written, so it is read again, and only an empty one is refused.
		present, err := store.Exists(ctx, key)
		if err != nil {
			return nil, nil, &CatalogReadError{Key: key, Err: err}
		}
		if present {
			again, err := store.Get(ctx, key)
			if err != nil {
				return nil, nil, &CatalogReadError{Key: key, Err: err}
			}
			if len(again) == 0 {
				return nil, nil, &CatalogReadError{Key: key, Err: errors.New("record revision is stored empty, want 8 bytes")}
			}
			current = again
		}
	}
	next, err := nextRevision(key, current)
	if err != nil {
		return nil, nil, err
	}
	return current, next, nil
}

// errUnfencedClaimMove refuses an update that moves a record's root claim
// on a record store without a multi-key guarded batch (revisionFenced).
var errUnfencedClaimMove = errors.New("the record's store has no multi-key guarded batch to fence a root move by revision")

// revisionFenced reports whether store applies a record write and its
// revision in one multi-key guarded batch (swapRecord), so that any write
// of the record refuses every writer that read it before.
func revisionFenced(store kvstore.KVStore) bool {
	_, ok := store.(kvstore.MultiGuardedBatchKVStore)
	return ok && kvstore.HasGuardedBatch(store)
}

// swapRecord replaces the record at key, read as current with the revision
// rev, by meta, with its extension, and advances the revision, in one guarded
// batch applied only while all three still hold what was read. A store
// without a multi-key guarded batch swaps the record alone: its records are
// never fenced (fenceRecordWriter), and have no extension to keep, since
// Create, the one write that gives a record a generation or a default
// data_dir, is refused there.
func swapRecord(ctx context.Context, store kvstore.AtomicKVStore, key string, current storedRecord, revKey string, rev, next []byte, meta DatabaseMeta) (bool, error) {
	data, extension, err := encodeCatalogRecord(meta)
	if err != nil {
		return false, err
	}
	batch, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return store.CompareAndSwap(ctx, key, current.data, data)
	}
	extKey := catalogExtensionKey(key)
	return batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: key, Value: current.data}, {Key: extKey, Value: current.extension}, {Key: revKey, Value: rev}},
		[]kvstore.KV{{Key: key, Value: data}, {Key: extKey, Value: extension}, {Key: revKey, Value: next}})
}

// fenceRecordWriter advances the revision of tenantID's record name, at key,
// while the record still holds data, so a writer that read the record
// before -- an update paused between moveClaim and its record swap -- has
// its guarded swap refused (swapRecord) and retries from the record as it
// is now. The revision never returns to a value a writer read, whatever
// later fences or updates write (catalogRevisionKey). It reports false when
// the record changed since data was read, or when the store has no
// multi-key guarded batch: the claim then keeps both roots.
func fenceRecordWriter(ctx context.Context, store kvstore.KVStore, tenantID, name, key string, data []byte) (bool, error) {
	batch, ok := store.(kvstore.MultiGuardedBatchKVStore)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return false, nil
	}
	revKey := catalogRevisionKey(tenantID, name)
	rev, next, err := readRevision(ctx, store, revKey)
	if err != nil {
		return false, err
	}
	return batch.PutAllIfAllUnchanged(ctx,
		[]kvstore.Guard{{Key: key, Value: data}, {Key: revKey, Value: rev}},
		[]kvstore.KV{{Key: revKey, Value: next}})
}

// claimPlacement is the placement-only projection of meta a claim holds. It
// carries no name (RootClaimKeyPrefix). A default data_dir ends in the
// database's name, so the claim holds its parent: that covers the default,
// and refuses every root the default itself would refuse.
func claimPlacement(meta DatabaseMeta) DatabaseMeta {
	dataDir := meta.DataDir
	if meta.DataDirDefault && dataDir != "" {
		dataDir = filepath.Dir(filepath.Clean(dataDir))
	}
	return DatabaseMeta{
		TenantID:       meta.TenantID,
		Incarnation:    meta.Incarnation,
		Backend:        meta.Backend,
		Protocol:       meta.Protocol,
		Mode:           meta.Mode,
		DataDir:        dataDir,
		DataDirDefault: meta.DataDirDefault,
	}
}

// claimMatches reports whether claim names exactly meta's placement: a
// committed claim of meta's root alone, with no prior root a move left.
func claimMatches(claim rootClaimRecord, meta DatabaseMeta) bool {
	if claim.Prior != nil || claim.State != claimCommitted {
		return false
	}
	have, err := json.Marshal(claim.DatabaseMeta)
	if err != nil {
		return false
	}
	want, err := json.Marshal(claimPlacement(meta))
	return err == nil && bytes.Equal(have, want)
}

// Root claim states: Create writes a claim pending and marks it committed
// once its record is written; indexRootClaims writes committed claims.
const (
	claimPending   = "pending"
	claimCommitted = "committed"
)

// pendingClaimReapAge is how old a pending claim with no record must be
// before the reaper frees it, so a create in flight in another process
// keeps its claim between its claim put and its record put.
const pendingClaimReapAge = 10 * time.Minute

// rootClaimRecord is the stored form of a root claim: the claimed
// record's root fields, its state and its creation time.
type rootClaimRecord struct {
	DatabaseMeta
	// Prior is the placement an update moving the record's root replaces,
	// kept claimed until the update's outcome is established (updateOnce).
	Prior     *DatabaseMeta `json:"prior,omitempty"`
	State     string        `json:"claim_state"`
	ClaimedAt time.Time     `json:"claimed_at"`
}

func decodeRootClaim(key string, data []byte) (rootClaimRecord, error) {
	var claim rootClaimRecord
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claim); err != nil {
		return rootClaimRecord{}, &CatalogReadError{Key: key, Err: err}
	}
	if claim.State != claimPending && claim.State != claimCommitted {
		return rootClaimRecord{}, &CatalogReadError{Key: key, Err: fmt.Errorf("unknown root claim state %q", claim.State)}
	}
	return claim, nil
}

// scanRootClaims decodes every root claim under prefix in the system store.
func (c *KVCatalog) scanRootClaims(ctx context.Context, prefix string) ([]DatabaseMeta, error) {
	var metas []DatabaseMeta
	err := c.system.Scan(ctx, prefix, func(key string, value []byte) error {
		claim, err := decodeRootClaim(key, value)
		if err != nil {
			return err
		}
		metas = append(metas, claim.DatabaseMeta)
		if claim.Prior != nil {
			metas = append(metas, *claim.Prior)
		}
		return nil
	})
	if err != nil {
		var readErr *CatalogReadError
		if errors.As(err, &readErr) {
			return nil, err
		}
		return nil, &CatalogReadError{Key: prefix, Err: err}
	}
	return metas, nil
}

// Catalog is the replicated record of every database: what Manager reads to
// open a database and writes when one is created, reconfigured or dropped.
// It replaces any record on a node's own disk, so every node sees the
// databases every other node created.
type Catalog interface {
	// Create records meta. It returns *AlreadyExistsError when a record of
	// the same tenant and name exists, so two nodes creating one name cannot
	// both succeed. The record it writes carries the create's generation
	// (DatabaseMeta.Generation), one higher than any earlier create of the
	// tenant's name, whatever meta.Generation holds; a drop does not reset
	// the count.
	Create(ctx context.Context, meta DatabaseMeta) error

	// Update applies mutate to the record of tenantID's database name and
	// writes the result, only while that record carries incarnation. mutate
	// is applied to the record as the catalog holds it, never to the
	// caller's copy of it, so a field mutate does not set keeps what the
	// record holds: another node's configuration change, or the drop fence
	// another node set. It returns *NotFoundError when there is no record,
	// or when the record is of another incarnation: the database the caller
	// holds was dropped, or dropped and created again, and writing its
	// configuration would bring it back or overwrite its successor's. An
	// error mutate returns is returned as it is, with nothing written.
	// mutate may run more than once, and must not change the record's
	// tenant, name or incarnation.
	Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error

	// Get returns the record of tenantID's database name, or
	// *NotFoundError when there is none.
	Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error)

	// Delete removes the record of tenantID's database name, only while it
	// carries incarnation and dropClaim (DatabaseMeta.DropClaim; empty for a
	// record no drop has claimed). A record of another incarnation -- the
	// database was dropped and created again -- is left, with
	// *NotFoundError; a record another drop has claimed since is left, with
	// *DropInProgressError, for that drop to finish. Removing an absent
	// record is not an error, except under a dropClaim: a claimed record
	// that is gone was deleted by the drop that took the claim over, and
	// this delete gets *NotFoundError, so only the drop that removed the
	// record reports success.
	Delete(ctx context.Context, tenantID, name, incarnation, dropClaim string) error

	// List returns every record held in the system store: the system
	// tenant's and every shared tenant's. An isolated tenant's records are
	// in its home store and are listed by ListTenant.
	List(ctx context.Context) ([]DatabaseMeta, error)

	// ListTenant returns every record of tenantID's databases, from
	// whichever store holds them.
	ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error)

	// ClaimNamespace records claim as the holder of its object-storage
	// namespace, cluster-wide (in the store every member shares, whatever
	// the tenant), with the store's own compare-and-set. A claim of the
	// same holder is not an error. A claim of another holder is replaced
	// only when stale reports it stale and the store still holds it;
	// otherwise *NamespaceClaimedError.
	ClaimNamespace(ctx context.Context, claim NamespaceClaim, stale func(holder NamespaceClaim) (bool, error)) error

	// ReleaseNamespace removes claim, only while the store holds that
	// holder's claim. Releasing an absent claim, or one another holder
	// took over, is not an error.
	ReleaseNamespace(ctx context.Context, claim NamespaceClaim) error
}

// catalogRef boxes a Catalog for an atomic.Pointer.
type catalogRef struct{ Catalog }

// SetCatalog attaches the catalog the Manager reads and writes every
// database record through. It is late-bound, like SetShardIDClaimer: the
// Manager exists before the replicated store the catalog lives in. A nil c
// detaches it, after which every operation that needs it fails with
// *CatalogRequiredError.
func (m *Manager) SetCatalog(c Catalog) {
	if c == nil {
		m.catalogRef.Store(nil)
		return
	}
	m.catalogRef.Store(&catalogRef{c})
}

// catalog returns the attached catalog, or *CatalogRequiredError naming op
// when there is none. There is no fallback: a record the Manager kept itself
// would be node-local.
func (m *Manager) catalog(op string) (Catalog, error) {
	ref := m.catalogRef.Load()
	if ref == nil {
		return nil, &CatalogRequiredError{Operation: op}
	}
	return ref.Catalog, nil
}

// CatalogHomes locates and resolves an isolated tenant's home store. The
// tenant package's store resolver implements it.
type CatalogHomes interface {
	tenant.StoreResolver
	tenant.HomeLocator
}

// KVCatalog is the Catalog over the replicated key-value store. The system
// tenant's and every shared tenant's records live in the system store; an
// isolated tenant's live in its home store, never in the system store.
type KVCatalog struct {
	system kvstore.AtomicKVStore
	homes  CatalogHomes

	// claimLocks holds one mutex per tenant, serializing this process's
	// creates and reaps of a tenant. Across processes a create's claim is
	// pending until its record is written, and the reaper re-reads a
	// claim's record before freeing it, so no reaper frees the claim of a
	// create in flight elsewhere.
	claimMu    sync.Mutex
	claimLocks map[string]*sync.Mutex
}

// claimReleaseTimeout bounds the best-effort root claim release of a create
// whose record write failed.
const claimReleaseTimeout = 10 * time.Second

// lockClaims locks tenantID's root claims and returns the unlock.
func (c *KVCatalog) lockClaims(tenantID string) func() {
	id := tenantid.Normalize(tenantID)
	c.claimMu.Lock()
	if c.claimLocks == nil {
		c.claimLocks = make(map[string]*sync.Mutex)
	}
	mu, ok := c.claimLocks[id]
	if !ok {
		mu = &sync.Mutex{}
		c.claimLocks[id] = mu
	}
	c.claimMu.Unlock()
	mu.Lock()
	return mu.Unlock
}

// releaseClaim deletes the root claim of a create whose record write did
// not land. It runs on a fresh bounded context, so a cancelled create still
// frees its root.
func (c *KVCatalog) releaseClaim(ctx context.Context, claimKey string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), claimReleaseTimeout)
	defer cancel()
	if err := c.system.Delete(ctx, claimKey); err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	return nil
}

// reapStaleClaims deletes each of tenantID's root claims that no record in
// records backs (same incarnation): the claim of a failed create,
// or of a delete that crashed between its record delete and its claim
// delete. records must be the tenant home's records read under the claim
// lock, which the caller holds. A sealed tenant is never reaped: its home
// is unreadable.
func (c *KVCatalog) reapStaleClaims(ctx context.Context, tenantID string, store kvstore.KVStore, records []DatabaseMeta) error {
	live := make(map[string]DatabaseMeta, len(records))
	for _, meta := range records {
		live[meta.Incarnation] = meta
	}
	// name is the name of the record that backs a drifted claim: the claim
	// itself holds none.
	type staleClaim struct {
		key   string
		value []byte
		claim rootClaimRecord
		name  string
	}
	var stale, drifted []staleClaim
	now := time.Now()
	prefix := RootClaimKeyPrefix + tenantid.Normalize(tenantID) + "/"
	err := c.system.Scan(ctx, prefix, func(key string, value []byte) error {
		claim, err := decodeRootClaim(key, value)
		if err != nil {
			return err
		}
		if rec, ok := live[claim.Incarnation]; ok {
			// A committed claim that names another root than its record,
			// or a prior root too, is what an update of unknown outcome
			// left (updateOnce): it is settled to the record's root. A
			// claim holding a prior root is also what an update in flight
			// writes before its record swap (moveClaim), in this process or
			// another, whose claim lock does not reach here: it keeps both
			// roots until it is older than pendingClaimReapAge, as a
			// pending create's claim does, so no reaper narrows it to the
			// root the record is about to stop naming.
			if claim.Prior != nil && now.Sub(claim.ClaimedAt) < pendingClaimReapAge {
				return nil
			}
			if claim.State == claimCommitted && !claimMatches(claim, rec) {
				drifted = append(drifted, staleClaim{key: key, value: bytes.Clone(value), claim: claim, name: rec.Name})
			}
			return nil
		}
		if claim.State == claimPending && now.Sub(claim.ClaimedAt) < pendingClaimReapAge {
			return nil
		}
		stale = append(stale, staleClaim{key: key, value: bytes.Clone(value), claim: claim})
		return nil
	})
	if err != nil {
		var readErr *CatalogReadError
		if errors.As(err, &readErr) {
			return &CatalogWriteError{Key: readErr.Key, Err: readErr}
		}
		return &CatalogWriteError{Key: prefix, Err: err}
	}
	for _, s := range stale {
		// The records snapshot may predate a record another process wrote
		// since; re-read the home before freeing its claim. The claim names
		// no key to read, only the incarnation a record of it carries.
		backed, err := homeHoldsIncarnation(ctx, store, tenantID, s.claim.Incarnation)
		if err != nil {
			return &CatalogWriteError{Key: s.key, Err: err}
		}
		if backed {
			continue
		}
		if _, err := c.system.CompareAndDelete(ctx, s.key, s.value); err != nil {
			return &CatalogWriteError{Key: s.key, Err: err}
		}
	}
	for _, s := range drifted {
		// Settled against the record as it is now, not the snapshot.
		recordKey := CatalogKey(tenantID, s.name)
		current, err := readCatalogRecord(ctx, store, recordKey)
		if err != nil {
			return &CatalogWriteError{Key: s.key, Err: err}
		}
		if current.data == nil {
			continue
		}
		recorded := current.meta
		if recorded.Incarnation != s.claim.Incarnation {
			continue
		}
		// A moving claim may still be an update in flight that paused
		// between moveClaim and its record swap: narrowed now, the swap
		// could still commit the root the claim stopped reserving. The
		// writer is fenced first, by an advance of the record's revision
		// that refuses the paused writer's swap (fenceRecordWriter), which
		// no later fence or update can undo; the reservation is
		// narrowed only when the fence holds (D3, docs/plans/923.md).
		if s.claim.Prior != nil {
			fenced, err := fenceRecordWriter(ctx, store, tenantID, s.name, recordKey, current.data)
			if err != nil {
				return &CatalogWriteError{Key: recordKey, Err: err}
			}
			if !fenced {
				continue
			}
		}
		settled, err := rootClaim(recorded, claimCommitted, now)
		if err != nil {
			return &CatalogWriteError{Key: s.key, Err: err}
		}
		if _, err := c.system.CompareAndSwap(ctx, s.key, s.value, settled); err != nil {
			return &CatalogWriteError{Key: s.key, Err: err}
		}
	}
	return nil
}

// homeHoldsIncarnation reports whether a record of incarnation is in store,
// tenantID's home, now.
func homeHoldsIncarnation(ctx context.Context, store kvstore.KVStore, tenantID, incarnation string) (bool, error) {
	records, err := scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(tenantID)+"/")
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(records, func(meta DatabaseMeta) bool { return meta.Incarnation == incarnation }), nil
}

// reapTenantHome reads tenantID's records from its home store under the
// claim lock and reaps the claims none of them backs.
func (c *KVCatalog) reapTenantHome(ctx context.Context, tenantID string, store kvstore.KVStore) error {
	unlock := c.lockClaims(tenantID)
	defer unlock()
	records, err := scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(tenantID)+"/")
	if err != nil {
		return err
	}
	return c.reapStaleClaims(ctx, tenantID, store, records)
}

// readAndReapTenant lists an isolated tenant's records from its readable
// home, reaps the root claims none of them backs, then indexes the claims
// of the records it holds. The record read and the reap share the claim
// lock, so a create in flight in this process keeps its claim.
func (c *KVCatalog) readAndReapTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	unlock := c.lockClaims(tenantID)
	defer unlock()
	store, err := c.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	metas, err := scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(tenantID)+"/")
	if err != nil {
		return nil, err
	}
	if err := c.reapStaleClaims(ctx, tenantID, store, metas); err != nil {
		return nil, err
	}
	read := func() ([]DatabaseMeta, error) { return metas, nil }
	if err := c.indexRootClaims(ctx, tenantID, read); err != nil {
		return nil, err
	}
	return metas, nil
}

var _ Catalog = (*KVCatalog)(nil)

// NewKVCatalog returns the catalog over system, the un-namespaced system
// store, routing an isolated tenant's records through homes. A nil homes
// is a composition with no tenant registry, in which no tenant is isolated
// and every record is in the system store.
func NewKVCatalog(system kvstore.AtomicKVStore, homes CatalogHomes) (*KVCatalog, error) {
	if system == nil {
		return nil, &CatalogStoreRequiredError{}
	}
	return &KVCatalog{system: system, homes: homes}, nil
}

// store returns the store holding tenantID's records.
func (c *KVCatalog) store(ctx context.Context, tenantID string) (kvstore.AtomicKVStore, error) {
	store, _, err := c.storeFor(ctx, tenantID)
	return store, err
}

// storeFor is store, and whether the store is the tenant's home (not the
// system store).
// createClaimReleaser is implemented by a catalog whose Create keeps a root
// claim when the record write's outcome is unknown. The manager calls it once
// settlement finds no record of that create, so the claim is released only
// when the record is definitively absent.
type createClaimReleaser interface {
	ReleaseCreateClaim(ctx context.Context, meta DatabaseMeta) error
}

// ReleaseCreateClaim deletes the root claim a Create with an unknown outcome
// kept, after the caller has settled that no record of meta's incarnation
// survives. A record of meta's incarnation still in the tenant's home keeps
// the claim. It is a no-op for a tenant whose records are not in its home.
func (c *KVCatalog) ReleaseCreateClaim(ctx context.Context, meta DatabaseMeta) error {
	store, inHome, err := c.storeFor(ctx, meta.TenantID)
	if err != nil {
		return err
	}
	if !inHome {
		return nil
	}
	unlock := c.lockClaims(meta.TenantID)
	defer unlock()
	data, err := store.Get(ctx, CatalogKey(meta.TenantID, meta.Name))
	if err != nil {
		return err
	}
	if data != nil {
		var stored DatabaseMeta
		if err := json.Unmarshal(data, &stored); err != nil {
			return err
		}
		if stored.Incarnation == meta.Incarnation {
			return nil
		}
	}
	return c.releaseClaim(ctx, rootClaimKey(meta.TenantID, meta.Incarnation))
}

func (c *KVCatalog) storeFor(ctx context.Context, tenantID string) (kvstore.AtomicKVStore, bool, error) {
	if c.homes == nil || tenantid.IsSystem(tenantID) {
		return c.system, false, nil
	}
	inHome, err := c.homes.InHome(ctx, tenantID)
	if err != nil {
		return nil, false, &CatalogStoreError{TenantID: tenantID, Err: err}
	}
	if !inHome {
		return c.system, false, nil
	}
	home, err := c.homes.Resolve(ctx, tenantID)
	if err != nil {
		return nil, false, &CatalogStoreError{TenantID: tenantID, Err: err}
	}
	atomicHome, ok := home.(kvstore.AtomicKVStore)
	if !ok {
		return nil, false, &CatalogStoreNotAtomicError{TenantID: tenantID}
	}
	return atomicHome, true, nil
}

// Create implements Catalog.
func (c *KVCatalog) Create(ctx context.Context, meta DatabaseMeta) error {
	key := CatalogKey(meta.TenantID, meta.Name)
	store, inHome, err := c.storeFor(ctx, meta.TenantID)
	if err != nil {
		return err
	}
	// Under WithCatalogGuard the guard is compared in that same write, and a
	// store that cannot compare it is refused with the fence's own error.
	var fences []kvstore.Guard
	if guard, ok := ctx.Value(catalogGuardKey{}).(kvstore.Guard); ok {
		if _, err := catalogBatch(store, meta.TenantID); err != nil {
			return err
		}
		fences = append(fences, guard)
	}
	// The record is numbered and published in one write on a store with a
	// multi-key guarded batch (publishNumbered), so no reader ever sees it
	// with a generation that is not final (invariant D3,
	// docs/plans/923.md). A store without one could only number and
	// publish in two writes, which exposes, and after a crash leaves, an
	// unsettled generation: it is refused before anything is written.
	batch, numberedAtomically := store.(kvstore.MultiGuardedBatchKVStore)
	if !numberedAtomically || !kvstore.HasGuardedBatch(store) {
		return &kvstore.GuardedBatchUnsupportedError{
			Err: fmt.Errorf("database: the catalog store of tenant %q cannot number and publish a record in one write", meta.TenantID),
		}
	}
	// A record in an isolated tenant's home is claimed in the system store
	// first, so no instant exists in which the record holds a root that a
	// sealed-tenant root listing cannot see. A failed record write releases
	// the claim; a claim a crash leaves is reaped by the next read of the
	// tenant's records (reapStaleClaims).
	claimKey := ""
	var claimValue []byte
	if inHome {
		if meta.Incarnation == "" {
			return &CatalogWriteError{Key: key, Err: &rootClaimIncarnationError{TenantID: meta.TenantID}}
		}
		// The home is readable now: claim the records it already holds
		// (once per tenant), so the tenant is indexed when it seals.
		existing := func() ([]DatabaseMeta, error) {
			return scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(meta.TenantID)+"/")
		}
		if err := c.indexRootClaims(ctx, meta.TenantID, existing); err != nil {
			return err
		}
		pending, err := rootClaim(meta, claimPending, time.Now())
		if err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
		// The claim is written pending: a reaper in any process keeps a
		// pending claim with no record until pendingClaimReapAge passes.
		unlock := c.lockClaims(meta.TenantID)
		defer unlock()
		claimKey = rootClaimKey(meta.TenantID, meta.Incarnation)
		if err := c.system.Put(ctx, claimKey, pending); err != nil {
			return &CatalogWriteError{Key: claimKey, Err: err}
		}
		claimValue = pending
	}
	data, stored, err := publishNumbered(ctx, batch, key, meta, fences...)
	if err != nil {
		if provisionRefused(err) {
			// Nothing was written, so the claim has no record to cover.
			if claimKey != "" {
				if releaseErr := c.releaseClaim(ctx, claimKey); releaseErr != nil {
					return errors.Join(err, releaseErr)
				}
			}
			return err
		}
		var writeErr *CatalogWriteError
		if !errors.As(err, &writeErr) {
			writeErr = &CatalogWriteError{Key: key, Err: err}
		}
		// A write that may have committed keeps its claim: the record
		// it may have left must stay visible to a sealed-tenant root
		// listing. The manager releases the claim once settlement finds
		// the record definitively absent (ReleaseCreateClaim); a crash
		// before that leaves a claim the reaper frees.
		if claimKey != "" && !createOutcomeUnknown(writeErr) {
			if releaseErr := c.releaseClaim(ctx, claimKey); releaseErr != nil {
				return errors.Join(writeErr, releaseErr)
			}
		}
		return writeErr
	}
	if !stored {
		if claimKey != "" {
			if err := c.releaseClaim(ctx, claimKey); err != nil {
				return err
			}
		}
		return &AlreadyExistsError{Name: meta.Name}
	}
	if claimKey != "" {
		if err := c.commitClaim(ctx, meta, claimKey, claimValue); err != nil {
			return c.rollbackCreate(ctx, store, key, data, claimKey, err)
		}
	}
	return nil
}

// rollbackCreate undoes a Create whose record write committed but whose
// claim commit failed: the record is deleted only if it is still the one
// this create wrote (its incarnation), so a failed create
// leaves no live catalog record and a retry of the name is not refused as
// AlreadyExists. With the record gone the claim is released. A record the
// delete cannot remove keeps its claim, so a sealed-tenant root listing
// still sees it.
func (c *KVCatalog) rollbackCreate(ctx context.Context, store kvstore.AtomicKVStore, key string, data []byte, claimKey string, cause error) error {
	// The claim commit may have failed because ctx ended; the rollback
	// gets its own bound regardless.
	rbCtx, cancel := DropRollbackContext(ctx)
	defer cancel()
	deleted, err := deleteRecord(rbCtx, store, key, data)
	if err != nil {
		return errors.Join(cause, &CatalogWriteError{Key: key, Err: err})
	}
	if !deleted || claimKey == "" {
		return cause
	}
	if err := c.releaseClaim(rbCtx, claimKey); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

// commitClaim marks the pending claim of a written record committed. A
// claim a reaper freed meanwhile is written again, committed, since the
// record now holds its root.
func (c *KVCatalog) commitClaim(ctx context.Context, meta DatabaseMeta, claimKey string, pending []byte) error {
	committed, err := rootClaim(meta, claimCommitted, time.Now())
	if err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	swapped, err := c.system.CompareAndSwap(ctx, claimKey, pending, committed)
	if err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	if swapped {
		return nil
	}
	if _, err := c.system.PutIfAbsent(ctx, claimKey, committed); err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	return nil
}

// catalogGuardKey is the context key of the guard WithCatalogGuard attaches.
type catalogGuardKey struct{}

// WithCatalogGuard returns a context under which KVCatalog.Create records a
// database only while guard holds in the store the record goes to, compared
// in the same write. An import passes the stamp it wrote with
// KVCatalog.StampProvision, so a create that arrives after another holder has
// swapped the stamp is refused. Such a create is refused with
// *tenant.ProvisionSupersededError when guard does not hold, and with
// *tenant.ProvisionFenceUnavailableError, before anything is written, when
// the store has no guarded batch.
//
// Only Create reads the guard. It checks no permission: the caller authorises
// the access first.
func WithCatalogGuard(ctx context.Context, guard kvstore.Guard) context.Context {
	return context.WithValue(ctx, catalogGuardKey{}, guard)
}

// catalogBatcher is the guarded batch a create under WithCatalogGuard commits
// through.
type catalogBatcher interface {
	PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (applied bool, err error)
}

// catalogBatch returns store's guarded batch, or
// *tenant.ProvisionFenceUnavailableError when it has none. A read followed by
// a write is no substitute: the write could land after the guard changed.
func catalogBatch(store kvstore.AtomicKVStore, tenantID string) (catalogBatcher, error) {
	batch, ok := store.(catalogBatcher)
	if !ok || !kvstore.HasGuardedBatch(store) {
		return nil, &tenant.ProvisionFenceUnavailableError{TenantID: tenantID}
	}
	return batch, nil
}

// requireFences reads fences after a write compared with them was refused. It
// returns *tenant.ProvisionSupersededError when one no longer holds.
func requireFences(ctx context.Context, store kvstore.KVStore, tenantID string, fences []kvstore.Guard) error {
	for _, fence := range fences {
		current, err := store.Get(ctx, fence.Key)
		if err != nil {
			return &CatalogReadError{Key: fence.Key, Err: err}
		}
		if (current == nil) != (fence.Value == nil) || !bytes.Equal(current, fence.Value) {
			return &tenant.ProvisionSupersededError{TenantID: tenantID}
		}
	}
	return nil
}

// provisionRefused reports whether err refuses a create for its fence: the
// fence no longer holds, or its store cannot compare it. Such a create wrote
// no record.
func provisionRefused(err error) bool {
	var superseded *tenant.ProvisionSupersededError
	var unavailable *tenant.ProvisionFenceUnavailableError
	return errors.As(err, &superseded) || errors.As(err, &unavailable)
}

// StampProvision writes stamp into the store that holds tenantID's catalog
// records: stamp.Key is the key of the tenant's provision stamp and
// stamp.Value the exact bytes of its provision fence. The same stamp is then
// the guard of the holder's creates (WithCatalogGuard). It replaces the stamp
// it reads and no other: when another holder stamps the store in between,
// that stamp stays and the call returns *tenant.ProvisionSupersededError.
// Stamping the same bytes again succeeds.
//
// It returns *tenant.ProvisionFenceUnavailableError, and writes nothing, when
// the store has no guarded batch, since no create could then compare the
// stamp. It checks no permission: the caller authorises the access first.
func (c *KVCatalog) StampProvision(ctx context.Context, tenantID string, stamp kvstore.Guard) error {
	if len(stamp.Value) == 0 {
		return &CatalogWriteError{Key: stamp.Key, Err: errEmptyProvisionStamp}
	}
	store, err := c.store(ctx, tenantID)
	if err != nil {
		return err
	}
	if _, err := catalogBatch(store, tenantID); err != nil {
		return err
	}
	current, err := store.Get(ctx, stamp.Key)
	if err != nil {
		return &CatalogReadError{Key: stamp.Key, Err: err}
	}
	if bytes.Equal(current, stamp.Value) {
		return nil
	}
	var stamped bool
	if current == nil {
		stamped, err = store.PutIfAbsent(ctx, stamp.Key, stamp.Value)
	} else {
		stamped, err = store.CompareAndSwap(ctx, stamp.Key, current, stamp.Value)
	}
	if err != nil {
		return &CatalogWriteError{Key: stamp.Key, Err: err}
	}
	if !stamped {
		return &tenant.ProvisionSupersededError{TenantID: tenantID}
	}
	return nil
}

// Update implements Catalog. It is read, mutate, compare-and-swap against
// the bytes read: a write landing between the read and the swap -- another
// node's update, a drop fence, a drop and re-create -- makes the swap fail,
// and the loop reads the record again and applies mutate to what it now
// holds. Nothing the caller held before the read is ever written back.
func (c *KVCatalog) Update(ctx context.Context, tenantID, name, incarnation string, mutate func(*DatabaseMeta) error) error {
	key := CatalogKey(tenantID, name)
	store, inHome, err := c.storeFor(ctx, tenantID)
	if err != nil {
		return err
	}
	if inHome {
		// The record's root claim follows the record (a relocation moves
		// DataDir): claim the home's records first, once per tenant, so
		// the claim this update rewrites exists to be rewritten.
		existing := func() ([]DatabaseMeta, error) {
			return scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(tenantID)+"/")
		}
		if err := c.indexRootClaims(ctx, tenantID, existing); err != nil {
			return err
		}
	}
	for {
		swapped, err := c.updateOnce(ctx, store, inHome, key, name, incarnation, mutate)
		if err != nil || swapped {
			return err
		}
		if err := ctx.Err(); err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
	}
}

// updateOnce is one read, mutate and compare-and-swap of Update. A record
// in an isolated tenant's home whose claimed fields change has its root
// claim in the system store rewritten first, under the tenant's claim
// lock, so a sealed-tenant root listing never misses the root the record
// names; a swap that loses the race puts the claim back.
func (c *KVCatalog) updateOnce(ctx context.Context, store kvstore.AtomicKVStore, inHome bool, key, name, incarnation string, mutate func(*DatabaseMeta) error) (bool, error) {
	current, err := readCatalogRecord(ctx, store, key)
	if err != nil {
		return false, err
	}
	if current.data == nil {
		return false, &NotFoundError{Name: name}
	}
	recorded := current.meta
	if recorded.Incarnation != incarnation {
		return false, &NotFoundError{Name: name}
	}
	// The revision read with the record guards the swap: a fence or any
	// other write of the record since this read refuses it, even one that
	// left the record's bytes as they were (catalogRevisionKey).
	revKey := catalogRevisionKey(recorded.TenantID, name)
	rev, nextRev, err := readRevision(ctx, store, revKey)
	if err != nil {
		return false, err
	}
	before := recorded
	if err := mutate(&recorded); err != nil {
		return false, err
	}
	claimKey := ""
	var previous []byte
	if inHome {
		unlock := c.lockClaims(recorded.TenantID)
		defer unlock()
		claimKey, previous, err = c.moveClaim(ctx, before, recorded, revisionFenced(store))
		if err != nil {
			return false, err
		}
	}
	swapped, err := swapRecord(ctx, store, key, current, revKey, rev, nextRev, recorded)
	if err != nil {
		// The record may hold either value: the claim keeps both roots
		// (movingRootClaim), and the next update of the record, or the
		// next read of the tenant's records (reapStaleClaims), settles it
		// to the root the record holds.
		return false, &CatalogWriteError{Key: key, Err: err}
	}
	if !swapped {
		if claimKey != "" {
			if err := c.system.Put(ctx, claimKey, previous); err != nil {
				return false, &CatalogWriteError{Key: claimKey, Err: err}
			}
		}
		return false, nil
	}
	if inHome {
		// The record now holds recorded's root: the claim names it alone,
		// whether this update moved it or an earlier one whose outcome
		// was unknown left both roots claimed.
		if err := c.settleClaim(ctx, recorded, revisionFenced(store)); err != nil {
			return true, err
		}
	}
	return true, nil
}

// settleClaim rewrites the root claim of the committed record meta to name
// meta's placement alone, when it names anything else: a prior root an
// update of unknown outcome kept, or another root. An absent claim is
// written. The caller holds the tenant's claim lock.
//
// A moving claim (one with a Prior) may belong to another writer paused
// between its moveClaim and its record swap. It is narrowed only when
// fenced reports that the record's store refuses that swap once the record
// was written since the writer read it (a revision in a multi-key guarded
// batch, swapRecord): on a store that compares the record's bytes alone, a
// write that left them as they were does not stop the paused swap, which
// would commit a root the claim no longer reserves (D3, docs/plans/923.md).
// There the claim keeps both roots, as a reap leaves it (fenceRecordWriter).
//
// A record with no incarnation has no claim to settle: its tenant is never
// marked indexed (indexRootClaims).
func (c *KVCatalog) settleClaim(ctx context.Context, meta DatabaseMeta, fenced bool) error {
	if meta.Incarnation == "" {
		return nil
	}
	claimKey := rootClaimKey(meta.TenantID, meta.Incarnation)
	current, err := c.system.Get(ctx, claimKey)
	if err != nil {
		return &CatalogWriteError{Key: claimKey, Err: &CatalogReadError{Key: claimKey, Err: err}}
	}
	settled, err := rootClaim(meta, claimCommitted, time.Now())
	if err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	if current == nil {
		if _, err := c.system.PutIfAbsent(ctx, claimKey, settled); err != nil {
			return &CatalogWriteError{Key: claimKey, Err: err}
		}
		return nil
	}
	claim, err := decodeRootClaim(claimKey, current)
	if err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	if claimMatches(claim, meta) {
		return nil
	}
	if claim.Prior != nil && !fenced {
		return nil
	}
	// A claim another process rewrote since the read is that process's
	// to settle.
	if _, err := c.system.CompareAndSwap(ctx, claimKey, current, settled); err != nil {
		return &CatalogWriteError{Key: claimKey, Err: err}
	}
	return nil
}

// moveClaim rewrites the committed root claim of before to name after's
// root when an update changes a claimed field. It returns the claim's key
// and its earlier value, or an empty key when nothing changed. The root of a
// record with no incarnation moves unclaimed while its tenant is not marked
// indexed, since a root listing then never serves the tenant from its claims
// (ListRoots); under a marker the move is refused.
func (c *KVCatalog) moveClaim(ctx context.Context, before, after DatabaseMeta, fenced bool) (string, []byte, error) {
	was, err := rootClaim(before, claimCommitted, time.Time{})
	if err != nil {
		return "", nil, &CatalogWriteError{Key: rootClaimKey(before.TenantID, before.Incarnation), Err: err}
	}
	now, err := rootClaim(after, claimCommitted, time.Time{})
	if err != nil {
		return "", nil, &CatalogWriteError{Key: rootClaimKey(after.TenantID, after.Incarnation), Err: err}
	}
	if bytes.Equal(was, now) {
		return "", nil, nil
	}
	if after.Incarnation == "" {
		marker := rootClaimIndexedKey(after.TenantID)
		indexed, err := c.system.Exists(ctx, marker)
		if err != nil {
			return "", nil, &CatalogReadError{Key: marker, Err: err}
		}
		if indexed {
			return "", nil, &CatalogWriteError{Key: marker, Err: &rootClaimIncarnationError{TenantID: after.TenantID}}
		}
		return "", nil, nil
	}
	claimKey := rootClaimKey(after.TenantID, after.Incarnation)
	if !fenced {
		// The claim is changed only by a write its record's store fences
		// by revision (swapRecord): every writer of a record whose root
		// moves then sees every other's write, so no settle narrows a
		// claim a paused writer's swap still depends on (D3).
		return "", nil, &CatalogWriteError{Key: claimKey, Err: errUnfencedClaimMove}
	}
	previous, err := c.system.Get(ctx, claimKey)
	if err != nil {
		return "", nil, &CatalogReadError{Key: claimKey, Err: err}
	}
	if previous == nil {
		if previous, err = rootClaim(before, claimCommitted, time.Now()); err != nil {
			return "", nil, &CatalogWriteError{Key: claimKey, Err: err}
		}
	}
	next, err := movingRootClaim(before, after, time.Now())
	if err != nil {
		return "", nil, &CatalogWriteError{Key: claimKey, Err: err}
	}
	if err := c.system.Put(ctx, claimKey, next); err != nil {
		return "", nil, &CatalogWriteError{Key: claimKey, Err: err}
	}
	return claimKey, previous, nil
}

// Get implements Catalog.
func (c *KVCatalog) Get(ctx context.Context, tenantID, name string) (DatabaseMeta, error) {
	key := CatalogKey(tenantID, name)
	store, err := c.store(ctx, tenantID)
	if err != nil {
		return DatabaseMeta{}, err
	}
	rec, err := readCatalogRecord(ctx, store, key)
	if err != nil {
		return DatabaseMeta{}, err
	}
	if rec.data == nil {
		return DatabaseMeta{}, &NotFoundError{Name: name}
	}
	return rec.meta, nil
}

// Delete implements Catalog. It is read, compare, compare-and-delete against
// the bytes read, never an unconditional delete: a drop paused between its
// read and its delete cannot remove a record written after the read -- a
// successor's, or a claim another drop took over.
func (c *KVCatalog) Delete(ctx context.Context, tenantID, name, incarnation, dropClaim string) error {
	key := CatalogKey(tenantID, name)
	store, inHome, err := c.storeFor(ctx, tenantID)
	if err != nil {
		return err
	}
	for {
		current, err := store.Get(ctx, key)
		if err != nil {
			return &CatalogReadError{Key: key, Err: err}
		}
		if current == nil {
			if dropClaim != "" {
				return &NotFoundError{Name: name}
			}
			return nil
		}
		recorded, err := decodeCatalogRecord(key, current)
		if err != nil {
			return err
		}
		if recorded.Incarnation != incarnation {
			return &NotFoundError{Name: name}
		}
		if recorded.DropClaim != dropClaim {
			return &DropInProgressError{Name: name}
		}
		deleted, err := deleteRecord(ctx, store, key, current)
		if err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
		if deleted {
			if !inHome {
				return nil
			}
			// The record is gone: release its root claim. A crash before
			// this leaves a claim the next reap of this tenant frees.
			claimKey := rootClaimKey(tenantID, incarnation)
			if err := c.system.Delete(ctx, claimKey); err != nil {
				return &CatalogWriteError{Key: claimKey, Err: err}
			}
			return c.reapTenantHome(ctx, tenantID, store)
		}
		if err := ctx.Err(); err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
	}
}

// List implements Catalog.
func (c *KVCatalog) List(ctx context.Context) ([]DatabaseMeta, error) {
	return scanCatalog(ctx, c.system, CatalogKeyPrefix)
}

// ListTenant implements Catalog.
func (c *KVCatalog) ListTenant(ctx context.Context, tenantID string) ([]DatabaseMeta, error) {
	store, err := c.store(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	return scanCatalog(ctx, store, CatalogKeyPrefix+tenantid.Normalize(tenantID)+"/")
}

// CatalogTenantLister lists the id of every tenant the registry holds. A
// CatalogHomes that implements it lets ListAll reach the records held in
// every isolated tenant's home store, opened here or not.
type CatalogTenantLister interface {
	TenantIDs(ctx context.Context) ([]string, error)
}

// AllTenantsCatalog is a Catalog that can list the records of every tenant,
// those in isolated tenants' home stores included, not only those List
// returns from the system store.
type AllTenantsCatalog interface {
	ListAll(ctx context.Context) ([]DatabaseMeta, error)
}

// RootListingCatalog is a Catalog that lists the placement of every record,
// a sealed tenant's included (from its root claims), for root-collision
// checks.
type RootListingCatalog interface {
	ListRoots(ctx context.Context) ([]DatabaseMeta, error)
}

var (
	_ AllTenantsCatalog  = (*KVCatalog)(nil)
	_ RootListingCatalog = (*KVCatalog)(nil)
)

// ListAll returns every record the catalog holds: List's, and those of
// every isolated tenant in its home store. A catalog whose homes cannot
// list tenants has no isolated tenant to reach, and returns List's. A
// tenant whose home is sealed is skipped: the records read are returned
// with a *TenantsSkippedError naming it, so one sealed tenant does not hide
// every other tenant's databases. Any other failure fails the listing. A
// caller guarding store roots uses ListRoots, which never skips a root.
func (c *KVCatalog) ListAll(ctx context.Context) ([]DatabaseMeta, error) {
	metas, sealed, err := c.listAll(ctx)
	if err != nil {
		return nil, err
	}
	if len(sealed) > 0 {
		return metas, &TenantsSkippedError{Tenants: sealed}
	}
	return metas, nil
}

// ListRoots returns the placement of every record the catalog holds: ListAll's
// records, and for a tenant whose home is sealed, the root claims the system
// store holds for it (RootClaimKeyPrefix). A sealed tenant whose claims were
// never indexed (RootClaimIndexedPrefix) fails the listing closed, so a
// root-collision check guarded on it never misses a root.
func (c *KVCatalog) ListRoots(ctx context.Context) ([]DatabaseMeta, error) {
	metas, sealed, err := c.listAll(ctx)
	if err != nil {
		return nil, err
	}
	for _, skipped := range sealed {
		indexed, err := c.system.Exists(ctx, rootClaimIndexedKey(skipped.TenantID))
		if err != nil {
			return nil, &CatalogReadError{Key: rootClaimIndexedKey(skipped.TenantID), Err: err}
		}
		if !indexed {
			return nil, &CatalogStoreError{TenantID: skipped.TenantID, Err: skipped.Err}
		}
		claims, err := c.scanRootClaims(ctx, RootClaimKeyPrefix+tenantid.Normalize(skipped.TenantID)+"/")
		if err != nil {
			return nil, err
		}
		metas = append(metas, claims...)
	}
	return metas, nil
}

// listAll is ListAll's records and the tenants skipped because their home is
// sealed (tenant.ErrTenantSealed). Every other failure is returned. Each
// readable home's records are claimed in the system store and the tenant is
// marked indexed, so ListRoots can serve its roots once it seals.
func (c *KVCatalog) listAll(ctx context.Context) ([]DatabaseMeta, []SkippedTenant, error) {
	metas, err := c.List(ctx)
	if err != nil {
		return nil, nil, err
	}
	lister, ok := c.homes.(CatalogTenantLister)
	if !ok {
		return metas, nil, nil
	}
	ids, err := lister.TenantIDs(ctx)
	if err != nil {
		return nil, nil, &CatalogStoreError{Err: err}
	}
	var sealed []SkippedTenant
	for _, id := range ids {
		if tenantid.IsSystem(id) {
			continue
		}
		inHome, err := c.homes.InHome(ctx, id)
		if err != nil {
			if errors.Is(err, tenant.ErrTenantSealed) {
				sealed = append(sealed, SkippedTenant{TenantID: id, Err: err})
				continue
			}
			return nil, nil, &CatalogStoreError{TenantID: id, Err: err}
		}
		if !inHome {
			// A shared tenant's records are in the system store List read.
			continue
		}
		tenantMetas, err := c.readAndReapTenant(ctx, id)
		if err != nil {
			if errors.Is(err, tenant.ErrTenantSealed) {
				sealed = append(sealed, SkippedTenant{TenantID: id, Err: err})
				continue
			}
			return nil, nil, err
		}
		metas = append(metas, tenantMetas...)
	}
	return metas, sealed, nil
}

// indexRootClaims claims, in the system store, every record of tenantID its
// home holds (records reads them) and marks the tenant indexed, unless it is
// already. It only adds claims: a claim
// without a record is a create in flight or a delete a crash interrupted,
// and over-reserves a root rather than freeing one a record still holds. A
// record with no incarnation (written before incarnations existed) cannot be
// claimed, and leaves the tenant unmarked: its databases are still listed,
// updated and dropped, and once it seals ListRoots fails closed rather than
// miss that record's root.
func (c *KVCatalog) indexRootClaims(ctx context.Context, tenantID string, records func() ([]DatabaseMeta, error)) error {
	marker := rootClaimIndexedKey(tenantID)
	indexed, err := c.system.Exists(ctx, marker)
	if err != nil {
		return &CatalogReadError{Key: marker, Err: err}
	}
	if indexed {
		// Create claims every record made since the marker was written.
		return nil
	}
	metas, err := records()
	if err != nil {
		return err
	}
	unclaimed := false
	for _, meta := range metas {
		if meta.Incarnation == "" {
			unclaimed = true
			continue
		}
		claim, err := rootClaim(meta, claimCommitted, time.Now())
		if err != nil {
			return &CatalogWriteError{Key: CatalogKey(meta.TenantID, meta.Name), Err: err}
		}
		key := rootClaimKey(meta.TenantID, meta.Incarnation)
		if _, err := c.system.PutIfAbsent(ctx, key, claim); err != nil {
			return &CatalogWriteError{Key: key, Err: err}
		}
	}
	if unclaimed {
		return nil
	}
	if err := c.system.Put(ctx, marker, []byte("1")); err != nil {
		return &CatalogWriteError{Key: marker, Err: err}
	}
	return nil
}

// scanCatalog decodes every record under prefix in store, each with its
// extension. A record that does not decode fails the whole scan: skipping it
// would hide a database. A record whose extension the scan did not find
// written with it is read again on its own (readCatalogRecord), and left out
// when it was deleted meanwhile.
func scanCatalog(ctx context.Context, store kvstore.KVStore, prefix string) ([]DatabaseMeta, error) {
	var keys []string
	var scanned []DatabaseMeta
	err := store.Scan(ctx, prefix, func(key string, value []byte) error {
		meta, err := decodeCatalogRecord(key, value)
		if err != nil {
			return err
		}
		keys = append(keys, key)
		scanned = append(scanned, meta)
		return nil
	})
	if err != nil {
		var readErr *CatalogReadError
		if errors.As(err, &readErr) {
			return nil, readErr
		}
		return nil, &CatalogReadError{Key: prefix, Err: err}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	extensions := make(map[string][]byte, len(keys))
	extPrefix := catalogExtensionKey(prefix)
	if err := store.Scan(ctx, extPrefix, func(key string, value []byte) error {
		extensions[key] = bytes.Clone(value)
		return nil
	}); err != nil {
		return nil, &CatalogReadError{Key: extPrefix, Err: err}
	}
	metas := make([]DatabaseMeta, 0, len(keys))
	for i, key := range keys {
		written, err := extendRecord(key, &scanned[i], extensions[catalogExtensionKey(key)])
		if err != nil {
			return nil, err
		}
		if written {
			metas = append(metas, scanned[i])
			continue
		}
		rec, err := readCatalogRecord(ctx, store, key)
		if err != nil {
			return nil, err
		}
		if rec.data != nil {
			metas = append(metas, rec.meta)
		}
	}
	return metas, nil
}

// decodeCatalogRecord decodes the record stored under key, without its
// extension (extendRecord). A field this
// build does not know is refused rather than dropped, so a record written
// by a newer node is not rewritten without it.
func decodeCatalogRecord(key string, data []byte) (DatabaseMeta, error) {
	var meta DatabaseMeta
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&meta); err != nil {
		return DatabaseMeta{}, &CatalogReadError{Key: key, Err: err}
	}
	return meta, nil
}

// SkippedTenant is a tenant a listing skipped because its home store is
// sealed on this node; Err matches tenant.ErrTenantSealed.
type SkippedTenant struct {
	TenantID string
	Err      error
}

// TenantsSkippedError is the partial result of ListAll: the records it
// returns alongside it are every readable tenant's, and Tenants are the
// tenants whose sealed homes it could not read. It matches
// tenant.ErrTenantSealed.
type TenantsSkippedError struct {
	Tenants []SkippedTenant
}

func (e *TenantsSkippedError) Error() string {
	msg := "database catalog: listing skipped sealed tenants:"
	for i, t := range e.Tenants {
		if i > 0 {
			msg += ","
		}
		msg += " " + t.TenantID
	}
	return msg
}

// Unwrap returns tenant.ErrTenantSealed.
func (e *TenantsSkippedError) Unwrap() error {
	return tenant.ErrTenantSealed
}
