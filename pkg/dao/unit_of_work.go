// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

package dao

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// Default unit of work timeout.
const defaultUnitOfWorkTimeout = 30 * time.Second

// unitOp represents a single queued key-value operation within a UnitOfWork.
type unitOp struct {
	key      string
	value    []byte // serialized entity value; nil for delete operations
	isDelete bool
	// deterministic is non-nil for a save whose ID came from a
	// DeterministicIDGenerator (EntityID() == 0 at RegisterSave time). It
	// carries what Commit needs to decide -- against the record actually at
	// this key when the batch is built, not against whatever RegisterSave
	// observed -- whether this write is a create (the key is absent), an
	// update of the SAME logical entity (the existing record's natural key
	// matches), or a genuine collision with a DIFFERENT one. See
	// deterministicSaveInfo.
	deterministic *deterministicSaveInfo
	// guard is non-nil for an operation queued by RegisterSaveIfAbsent,
	// RegisterCompareAndSwap or RegisterDeleteIfMatch: the condition the
	// store evaluates in the same proposal as the batch's writes.
	guard *unitGuard
	// restoreID is non-nil for a save whose ID RegisterSave derived, or
	// whose ID RegisterSaveIfAbsent generated: it gives the entity back the
	// ID it was registered with when the batch is
	// known not to have been written (a refused or failed commit, a
	// rollback), so a caller that retries with the same entity derives the
	// ID again and keeps the collision check instead of reading as an
	// explicit-ID update.
	restoreID func()
}

// Conditions a guarded UnitOfWork operation can carry, as named in
// GuardRefusedError.Condition.
const (
	guardConditionAbsent  = "absent"
	guardConditionMatches = "matches"
)

// unitGuard is the condition one guarded UnitOfWork operation carries, and
// what GuardRefusedError needs to name the operation when it is refused.
type unitGuard struct {
	entityType string
	id         uint64
	// condition is guardConditionAbsent (the key must hold no record) or
	// guardConditionMatches (the key must hold exactly expected).
	condition string
	// expected is nil for guardConditionAbsent, else the marshaled record
	// the key must still hold.
	expected []byte
}

// deterministicSaveInfo captures what Commit needs to resolve one
// deterministic-ID save's guard against the store, and to name the
// entity/ID in a refusal. Captured as a closure rather than a field holding
// the entity's own type, because UnitOfWork queues operations from many
// different GenericDAO[E] instantiations into one untyped slice.
type deterministicSaveInfo struct {
	entityType string
	id         uint64

	// sameNaturalKey decodes existingData with the owning DAO's codec and
	// entity type and reports whether it carries the SAME natural-key value
	// the entity being saved carries -- the coordinator ruling (go-qrdb#589
	// review): the SAME logical entity is an update, a DIFFERENT one is a
	// collision. same is false, with a nil error, when the entity being
	// saved has no natural-key value of its own to compare (nothing to
	// verify sameness against, so the occupied key is treated as a
	// collision candidate). A non-nil error means existingData itself could
	// not be decoded at all -- a real failure, not a mismatch -- and is
	// propagated rather than silently treated as either outcome.
	sameNaturalKey func(existingData []byte) (same bool, err error)
}

// UnitOfWork coordinates operations across multiple DAOs, collecting
// serialized operations from multiple DAOs at the raw key-value level and
// applying them in a single, genuinely atomic batch at Commit.
//
// Commit requires the store to implement kvstore.MultiGuardedBatchKVStore and
// refuses with *AtomicBatchUnsupportedError otherwise (go-qrdb#589's
// coordinator ruling): there is no sequential-apply-and-compensate fallback.
// An earlier version of this type had one, applying operations one at a time
// and best-effort rolling back already-applied operations on failure; that
// path was NOT atomic against a concurrent reader -- a mid-batch failure
// could leave a move half-applied for exactly as long as compensation takes
// to run, which is precisely the non-atomic window a unit of work exists to
// close. A store that genuinely cannot do atomic batches must say so, not
// emulate one.
//
// Example:
//
//	uow := dao.NewUnitOfWork(store)
//	dao.RegisterSave(uow, userDAO, user)
//	dao.RegisterSave(uow, orderDAO, order)
//	dao.RegisterDelete(uow, sessionDAO, expiredSession)
//	err := uow.Commit(ctx)
type UnitOfWork struct {
	store kvstore.KVStore
	ops   []unitOp
	// guarded holds the key of every queued operation that carries a
	// condition; a second operation on such a key is refused when it is
	// registered.
	guarded map[string]struct{}
	closed  atomic.Bool
	timeout time.Duration
}

// UnitOfWorkOption configures a UnitOfWork.
type UnitOfWorkOption func(*UnitOfWork)

// WithUnitOfWorkTimeout sets the timeout for the UnitOfWork commit operation.
func WithUnitOfWorkTimeout(d time.Duration) UnitOfWorkOption {
	return func(uow *UnitOfWork) {
		uow.timeout = d
	}
}

// NewUnitOfWork creates a new UnitOfWork backed by the given KVStore. The
// UnitOfWork collects operations from multiple DAOs and commits them in one
// atomic batch; see Commit's doc for what store supports that.
func NewUnitOfWork(store kvstore.KVStore, opts ...UnitOfWorkOption) *UnitOfWork {
	uow := &UnitOfWork{
		store:   store,
		ops:     make([]unitOp, 0, 8),
		timeout: defaultUnitOfWorkTimeout,
	}
	for _, opt := range opts {
		opt(uow)
	}
	return uow
}

// RegisterSave queues a typed entity save operation within the UnitOfWork.
// The entity is serialized immediately and the resulting key-value pair is
// queued for batch commit. If the entity has no ID, one is auto-generated.
//
// When the DAO's configured IDGenerator is a DeterministicIDGenerator
// (FieldHashGenerator, CryptoFieldHashGenerator, DynamicFieldHashGenerator,
// CryptoDynamicFieldHashGenerator) and entity has no ID, the derived ID can
// already name a record -- a hash-derived ID is drawn from a 64-bit space
// shared by every natural-key value the generator ever hashes
// (go-qrdb#589). RegisterSave captures what Commit needs to apply the
// coordinator ruling for this save at commit time: a record at that ID
// carrying the SAME natural-key value is the SAME logical entity (an
// update), a DIFFERENT one is a genuine collision (refused with
// *IDCollisionError, nothing in the batch applies). See Commit. That save
// carries a condition, so any later operation registered on its key is
// refused with InvalidConditionError and not queued.
func RegisterSave[E Entity](uow *UnitOfWork, dao GenericDAO[E], entity E) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "RegisterSave"}
	}

	gDAO, err := extractGenericDAO(dao)
	if err != nil {
		return err
	}

	// A save that is refused is not queued, so the entity gets back the ID
	// it was registered with: one that kept a derived ID would read as an
	// explicit-ID update when retried, and skip the collision check.
	originalID := entity.EntityID()
	det := assignSaveID(gDAO, entity)

	key := gDAO.makeKey(entity.EntityID())
	if err := uow.refuseGuardedKey("RegisterSave", gDAO.entityType, entity.EntityID(), key); err != nil {
		entity.SetEntityID(originalID)
		return err
	}

	// Serialize the entity
	data, marshalErr := gDAO.codec.Marshal(entity)
	if marshalErr != nil {
		entity.SetEntityID(originalID)
		return SerializationFailedError{EntityType: gDAO.entityType, Cause: marshalErr}
	}

	uow.ops = append(uow.ops, unitOp{
		key:           key,
		value:         data,
		isDelete:      false,
		deterministic: det,
		restoreID:     derivedIDRestore(det, entity, originalID),
	})
	if det != nil {
		// A derived save carries a condition of its own (see
		// deterministicSaveInfo), evaluated against the record stored
		// before the batch: any later operation on this key is refused at
		// registration, as one on a guarded key is.
		uow.markGuarded(key)
	}

	return nil
}

// derivedIDRestore returns the restoreID of a queued save: nil unless the
// save's ID was derived (det non-nil), else a func that sets the entity's ID
// back to originalID.
func derivedIDRestore[E Entity](det *deterministicSaveInfo, entity E, originalID uint64) func() {
	if det == nil {
		return nil
	}
	return func() { entity.SetEntityID(originalID) }
}

// assignSaveID gives entity its ID when EntityID() is 0, from gDAO's
// IDGenerator, exactly as genericDAO.Save does. For a
// DeterministicIDGenerator it returns the deterministicSaveInfo
// commitGuardedOps needs to guard the write as a create, an update of the
// SAME logical entity, or a refused collision; otherwise it returns nil.
func assignSaveID[E Entity](gDAO *genericDAO[E], entity E) *deterministicSaveInfo {
	if entity.EntityID() != 0 {
		return nil
	}
	gen, deterministic := gDAO.idGen.(DeterministicIDGenerator)
	if !deterministic {
		entity.SetEntityID(gDAO.idGen.NextID(entity))
		return nil
	}
	entity.SetEntityID(gen.NextID(entity))
	expectedValue, hasNaturalKey := extractNaturalKeyValue(entity, gen.FieldName())
	return &deterministicSaveInfo{
		entityType: gDAO.entityType,
		id:         entity.EntityID(),
		sameNaturalKey: func(existingData []byte) (bool, error) {
			if !hasNaturalKey {
				return false, nil
			}
			existing := gDAO.newEntity()
			if unmarshalErr := gDAO.codec.Unmarshal(existingData, &existing); unmarshalErr != nil {
				return false, DeserializationFailedError{EntityType: gDAO.entityType, Cause: unmarshalErr}
			}
			mismatch := VerifyNaturalKey(existing, gDAO.entityType, gen.FieldName(), expectedValue)
			gDAO.discard(existing)
			return mismatch == nil, nil
		},
	}
}

// RegisterDelete queues a typed entity delete operation within the UnitOfWork.
// The entity's key is computed immediately and queued for batch deletion.
func RegisterDelete[E Entity](uow *UnitOfWork, dao GenericDAO[E], entity E) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "RegisterDelete"}
	}

	if entity.EntityID() == 0 {
		return InvalidEntityIDError{
			EntityType: dao.EntityType(),
			Reason:     "cannot delete entity with ID 0",
		}
	}

	gDAO, err := extractGenericDAO(dao)
	if err != nil {
		return err
	}

	key := gDAO.makeKey(entity.EntityID())
	if err := uow.refuseGuardedKey("RegisterDelete", gDAO.entityType, entity.EntityID(), key); err != nil {
		return err
	}
	uow.ops = append(uow.ops, unitOp{
		key:      key,
		isDelete: true,
	})

	return nil
}

// RegisterSaveIfAbsent queues a save of entity that applies only while its
// key holds no record. If the entity has no ID, one is generated exactly as
// RegisterSave does; unlike RegisterSave, a record already at that key is
// refused even when it carries the same natural-key value, which
// RegisterSave treats as an update. The condition is evaluated by the store
// in the same proposal as every write of the batch: when it fails, Commit
// writes nothing and returns *GuardRefusedError. An ID it generated is given
// back to the entity (set to 0 again) when the registration is refused, on
// Rollback, and when Commit knows nothing was written, as RegisterSave does
// for a derived ID.
func RegisterSaveIfAbsent[E Entity](uow *UnitOfWork, dao GenericDAO[E], entity E) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "RegisterSaveIfAbsent"}
	}

	gDAO, err := extractGenericDAO(dao)
	if err != nil {
		return err
	}

	// As in RegisterSave, a refused save gives the entity back its ID, and
	// so do a Rollback and a Commit known to have written nothing
	// (restoreID): a retry with the same entity, perhaps after its natural
	// key changed, generates its ID again instead of keeping one derived
	// from the old key.
	originalID := entity.EntityID()
	var restoreID func()
	if originalID == 0 {
		entity.SetEntityID(gDAO.idGen.NextID(entity))
		restoreID = func() { entity.SetEntityID(originalID) }
	}

	data, marshalErr := gDAO.codec.Marshal(entity)
	if marshalErr != nil {
		entity.SetEntityID(originalID)
		return SerializationFailedError{EntityType: gDAO.entityType, Cause: marshalErr}
	}

	if err := uow.queueGuarded("RegisterSaveIfAbsent", unitOp{
		key:       gDAO.makeKey(entity.EntityID()),
		value:     data,
		guard:     &unitGuard{entityType: gDAO.entityType, id: entity.EntityID(), condition: guardConditionAbsent},
		restoreID: restoreID,
	}); err != nil {
		entity.SetEntityID(originalID)
		return err
	}
	return nil
}

// RegisterCompareAndSwap queues a save of next that applies only while the
// record stored under its ID still equals expected (their marshaled bytes,
// as GenericDAO.CompareAndSwap compares them). expected and next must share
// a non-zero EntityID. When the condition fails, Commit writes nothing and
// returns *GuardRefusedError.
func RegisterCompareAndSwap[E Entity](uow *UnitOfWork, dao GenericDAO[E], expected, next E) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "RegisterCompareAndSwap"}
	}
	if expected.EntityID() != next.EntityID() {
		return InvalidEntityIDError{
			EntityType: dao.EntityType(),
			Reason:     "RegisterCompareAndSwap requires expected and next to share an EntityID",
		}
	}
	if next.EntityID() == 0 {
		return InvalidEntityIDError{EntityType: dao.EntityType(), Reason: "cannot RegisterCompareAndSwap entity with ID 0"}
	}

	gDAO, err := extractGenericDAO(dao)
	if err != nil {
		return err
	}

	expectedData, marshalErr := gDAO.codec.Marshal(expected)
	if marshalErr != nil {
		return SerializationFailedError{EntityType: gDAO.entityType, Cause: marshalErr}
	}
	nextData, marshalErr := gDAO.codec.Marshal(next)
	if marshalErr != nil {
		return SerializationFailedError{EntityType: gDAO.entityType, Cause: marshalErr}
	}

	return uow.queueGuarded("RegisterCompareAndSwap", unitOp{
		key:   gDAO.makeKey(next.EntityID()),
		value: nextData,
		guard: &unitGuard{
			entityType: gDAO.entityType,
			id:         next.EntityID(),
			condition:  guardConditionMatches,
			expected:   expectedData,
		},
	})
}

// RegisterDeleteIfMatch queues a delete of entity that applies only while
// the record stored under its ID still equals entity (their marshaled
// bytes, as GenericDAO.DeleteIfMatch compares them). When the condition
// fails, Commit writes nothing and returns *GuardRefusedError.
func RegisterDeleteIfMatch[E Entity](uow *UnitOfWork, dao GenericDAO[E], entity E) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "RegisterDeleteIfMatch"}
	}
	if entity.EntityID() == 0 {
		return InvalidEntityIDError{EntityType: dao.EntityType(), Reason: "cannot RegisterDeleteIfMatch entity with ID 0"}
	}

	gDAO, err := extractGenericDAO(dao)
	if err != nil {
		return err
	}

	expectedData, marshalErr := gDAO.codec.Marshal(entity)
	if marshalErr != nil {
		return SerializationFailedError{EntityType: gDAO.entityType, Cause: marshalErr}
	}

	return uow.queueGuarded("RegisterDeleteIfMatch", unitOp{
		key:      gDAO.makeKey(entity.EntityID()),
		isDelete: true,
		guard: &unitGuard{
			entityType: gDAO.entityType,
			id:         entity.EntityID(),
			condition:  guardConditionMatches,
			expected:   expectedData,
		},
	})
}

// queueGuarded queues op, which carries a condition, and records its key so
// that any later operation on the same key is refused at registration.
func (uow *UnitOfWork) queueGuarded(op string, uop unitOp) error {
	if err := uow.refuseGuardedKey(op, uop.guard.entityType, uop.guard.id, uop.key); err != nil {
		return err
	}
	uow.markGuarded(uop.key)
	uow.ops = append(uow.ops, uop)
	return nil
}

// markGuarded records that key carries a condition in this unit of work: a
// guarded registration's, or a RegisterSave's whose ID was derived.
func (uow *UnitOfWork) markGuarded(key string) {
	if uow.guarded == nil {
		uow.guarded = make(map[string]struct{})
	}
	uow.guarded[key] = struct{}{}
}

// refuseGuardedKey refuses a second operation on a key that already carries
// a condition: the condition is evaluated against the record stored before
// the batch, so a later write to the same key in the same batch would make
// it say something other than what the caller registered.
func (uow *UnitOfWork) refuseGuardedKey(op, entityType string, id uint64, key string) error {
	if _, guarded := uow.guarded[key]; !guarded {
		return nil
	}
	return guardedKeyError(op, entityType, id)
}

// guardedKeyError is the refusal of an operation registered on a key that
// already carries a condition in this unit of work.
func guardedKeyError(op, entityType string, id uint64) error {
	return InvalidConditionError{
		Reason: fmt.Sprintf("%s: %s %d already carries a condition in this unit of work", op, entityType, id),
	}
}

// Commit applies all queued operations to the underlying KVStore as ONE
// atomic batch, in registration order within that batch.
//
// The store MUST implement kvstore.MultiGuardedBatchKVStore; Commit refuses
// with *AtomicBatchUnsupportedError otherwise -- there is no sequential,
// non-atomic fallback (go-qrdb#589's coordinator ruling; see the type doc).
// Every operation is applied as one guarded batch write
// (PutAllIfAllUnchanged): no reader can observe the batch partially
// applied, which matters for a move/rename that deletes one key and puts
// another and must never be visible with the delete done and the put not
// yet landed, or the reverse.
//
// A RegisterSave whose ID came from a DeterministicIDGenerator carries its
// own guard into this batch (go-qrdb#589 review, the coordinator ruling on
// re-saving the same natural key -- see RegisterSave): Commit reads the
// record actually at that key when the batch is built and decides whether
// it is absent (guarded on absence: a create), the SAME logical entity
// (guarded on the exact bytes read: an update via CompareAndSwap), or a
// DIFFERENT one (guarded on absence too, so the server's own evaluation --
// not this read -- is what refuses it). Every OTHER queued operation
// (a non-deterministic save, a delete) carries no guard and is applied
// unconditionally within the same atomic proposal -- except one queued by
// RegisterSaveIfAbsent, RegisterCompareAndSwap or RegisterDeleteIfMatch,
// whose own condition the store evaluates in that same proposal. If any
// such condition fails, Commit returns *GuardRefusedError and NOTHING in
// the batch applies. If the batch is refused
// because of a confirmed collision, Commit returns *IDCollisionError and
// NOTHING in the batch applies -- not even the operations that carried no
// guard of their own. A confirmed collision in a batch whose condition
// also failed is still reported as *IDCollisionError alone: no retry
// clears a collision.
//
// The store reports only that a batch was refused, not which guard refused
// it, so the error type follows what the batch carried: a refused batch
// that carried one of the three conditions, and met no confirmed
// collision, is always *GuardRefusedError. It names the condition a read
// after the refusal shows failing, and names none when no read shows one
// failing; one that names none can also stand for a refusal a deterministic
// save's own guard caused (a concurrent writer changed that record), which
// no read can tell from a condition restored before the read. A batch that
// carried none of the three conditions and was refused by a deterministic
// save's own guard is kvstore.ErrNotApplied.
//
// When Commit knows nothing was written (every error except a failed write
// whose outcome is unknown; a write error matching kvstore.ErrNotApplied
// proves nothing was written), each save whose ID RegisterSave derived, or
// RegisterSaveIfAbsent generated, gets back the ID it was registered with,
// so a retry with the same entity derives it again and is checked for a
// collision.
//
// After Commit (success or failure), the UnitOfWork is closed and cannot
// be reused.
func (uow *UnitOfWork) Commit(ctx context.Context) error {
	if uow.closed.Load() {
		return UnitOfWorkClosedError{Op: "Commit"}
	}
	uow.closed.Store(true)

	// Empty UnitOfWork is a no-op.
	if len(uow.ops) == 0 {
		return nil
	}

	multi, ok := uow.store.(kvstore.MultiGuardedBatchKVStore)
	if !ok {
		uow.restoreDerivedIDs()
		return &AtomicBatchUnsupportedError{}
	}

	// Apply timeout if the context has no deadline.
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, uow.timeout)
		defer cancel()
	}

	return uow.commitAtomic(ctx, multi)
}

// commitAtomic applies every queued operation as one guarded batch write.
// See Commit's doc for how a deterministic-ID save's own guard is decided,
// and for why an empty guard list still means atomic, not
// unconditional-and-unordered: PutAllIfAllUnchanged proposes the whole batch
// as a single state-machine transaction regardless of how many guards it
// carries.
func (uow *UnitOfWork) commitAtomic(ctx context.Context, store kvstore.MultiGuardedBatchKVStore) error {
	outcomeUnknown, err := commitGuardedOps(ctx, store, uow.ops, nil)
	if err != nil && !outcomeUnknown {
		uow.restoreDerivedIDs()
	}
	return err
}

// restoreDerivedIDs gives every queued save whose ID RegisterSave derived,
// or RegisterSaveIfAbsent generated, back the ID it was registered with. It
// is called only when the batch is known not to have been written: every
// such path (a Rollback, a refused or unsupported Commit, a write proven not
// applied) goes through here.
func (uow *UnitOfWork) restoreDerivedIDs() {
	for _, op := range uow.ops {
		if op.restoreID != nil {
			op.restoreID()
		}
	}
}

// commitGuardedOps applies ops as ONE PutAllIfAllUnchanged batch: every
// write lands, or none does. extraGuards are the caller's own guards (a
// TransactionalDAO SaveWithCondition guards on the bytes its condition was
// evaluated against); each deterministic save adds the create/update/
// collision guard described on deterministicSaveInfo. A refused batch
// reports *IDCollisionError when a deterministic save met a DIFFERENT
// entity (alone, even when a RegisterSaveIfAbsent, RegisterCompareAndSwap
// or RegisterDeleteIfMatch condition failed too), *GuardRefusedError when
// the batch carried such a condition (see detectGuardRefusal), and
// kvstore.ErrNotApplied otherwise (a deterministic save's own guard lost to
// a concurrent writer in a batch carrying no such condition); a store that
// turns the batch away reports *AtomicBatchUnsupportedError. outcomeUnknown
// is true only when the store's write itself failed with an error that does
// not match kvstore.ErrNotApplied, so the batch may have been applied; every
// other error means nothing was written. UnitOfWork.Commit and
// daoTransaction.Commit both commit through here.
func commitGuardedOps(ctx context.Context, store kvstore.MultiGuardedBatchKVStore, ops []unitOp, extraGuards []kvstore.Guard) (outcomeUnknown bool, err error) {
	writes := make([]kvstore.KV, len(ops))
	guards := append([]kvstore.Guard(nil), extraGuards...)

	for i, op := range ops {
		writes[i] = kvstore.KV{Key: op.key, Value: op.value, Delete: op.isDelete}
		if op.guard != nil {
			guards = append(guards, kvstore.Guard{Key: op.key, Value: op.guard.expected})
			continue
		}
		if op.deterministic == nil {
			continue
		}

		existingData, getErr := store.Get(ctx, op.key)
		if getErr != nil && !isNotFoundError(getErr) {
			return false, getErr
		}
		// Still absent: a create, guarded on absence so a concurrent create
		// landing between this read and the commit is caught by the
		// server's own evaluation, not assumed away. A DIFFERENT entity at
		// the key (a collision candidate) is guarded on absence too, which
		// the server refuses unless the collision has since resolved itself
		// (the other record was deleted before this batch commits) -- the
		// guard the server evaluates, not this read, is the one that
		// actually decides.
		guard := kvstore.Guard{Key: op.key, Value: nil}
		if existingData != nil {
			same, verifyErr := op.deterministic.sameNaturalKey(existingData)
			if verifyErr != nil {
				return false, verifyErr
			}
			if same {
				// The SAME logical entity: an update, guarded on the exact
				// bytes just read so the write stays atomic against a
				// concurrent writer instead of blindly overwriting whatever
				// is there by the time the batch commits.
				guard.Value = existingData
			}
		}
		guards = append(guards, guard)
	}

	applied, err := store.PutAllIfAllUnchanged(ctx, guards, writes)
	if err != nil {
		if errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
			return false, &AtomicBatchUnsupportedError{Err: err}
		}
		// A store that proves the proposal was refused before it could
		// commit (kvstore.NotAppliedError: no leader to propose it during a
		// leadership change, say) wrote nothing.
		if errors.Is(err, kvstore.ErrNotApplied) {
			return false, err
		}
		// The proposal's outcome is not known: it may have been applied.
		return true, err
	}
	if !applied {
		// A confirmed collision is reported alone, even when a condition the
		// batch carried failed too: no retry clears a collision, so a caller
		// that matched *GuardRefusedError and retried would only meet it
		// again (docs/SPEC.md, dao-guarded-unit-of-work).
		if collisionErr := detectDeterministicCollision(ctx, store, ops); collisionErr != nil {
			return false, collisionErr
		}
		if refusal := detectGuardRefusal(ctx, store, ops); refusal != nil {
			return false, refusal
		}
		// A batch carrying none of the three conditions refused by
		// contention alone (a concurrent writer winning the race on what
		// would otherwise have been a same-key update, or a create whose
		// absence guard lost to a concurrent create) -- not a confirmed
		// collision. Reported honestly as outcome-unknown-refused
		// rather than guessed at.
		return false, kvstore.ErrNotApplied
	}
	return false, nil
}

// detectDeterministicCollision runs after a refused batch to decide whether
// the refusal was caused by a CONFIRMED collision on one of the batch's
// deterministic-ID saves. It is best-effort, exactly as
// kvstore.CompareAndSwapWithCurrent's follow-up read is: the batch's own
// refusal is already final, and this only decides which typed error to
// report for it. Returns the first confirmed collision found, or nil when
// none of the deterministic saves' keys currently hold a different entity
// -- in which case the refusal was contention alone, not a collision.
func detectDeterministicCollision(ctx context.Context, store kvstore.KVStore, ops []unitOp) error {
	for _, op := range ops {
		if op.deterministic == nil {
			continue
		}
		data, err := store.Get(ctx, op.key)
		if err != nil || data == nil {
			continue
		}
		same, verifyErr := op.deterministic.sameNaturalKey(data)
		if verifyErr != nil || !same {
			return &IDCollisionError{EntityType: op.deterministic.entityType, ID: op.deterministic.id}
		}
	}
	return nil
}

// detectGuardRefusal runs after a refused batch that carried at least one
// RegisterSaveIfAbsent, RegisterCompareAndSwap or RegisterDeleteIfMatch
// condition, and returns the *GuardRefusedError Commit reports for it, or
// nil when the batch carried no such condition, or when every condition
// reads as holding and a deterministic save's own guard (derivedGuards)
// reads as failing: that contention alone is reported as
// kvstore.ErrNotApplied, not as a refused condition. Like
// detectDeterministicCollision it is best-effort: the refusal is already
// final, and the read only decides which condition to name. When no read
// shows a condition failing (a concurrent writer has since restored the
// record, or a read failed), the error names none.
// detectGuardRefusal runs after a refused batch, once no collision is
// confirmed, and returns the *GuardRefusedError Commit reports for it, or
// nil when the batch carried no RegisterSaveIfAbsent, RegisterCompareAndSwap
// or RegisterDeleteIfMatch condition.
//
// Which guard the store's evaluation refused is not knowable: the store
// reports only that the batch was not applied, and a read after the refusal
// can see a record a concurrent writer has changed since. So a batch that
// carried one of the three conditions is always reported as
// *GuardRefusedError, decided by what the batch carried and not by a read,
// and the reads only decide which condition to name: the first one a read
// shows failing, or none when no read shows one failing (every condition
// reads as holding, or a read failed). An error that names none can also
// stand for a refusal a deterministic save's own guard caused (a concurrent
// writer changed that record): no read can tell that refusal from a
// condition that failed and was restored before the read.
func detectGuardRefusal(ctx context.Context, store kvstore.KVStore, ops []unitOp) error {
	carried := false
	for _, op := range ops {
		if op.guard == nil {
			continue
		}
		carried = true
		held, readable := guardHolds(ctx, store, kvstore.Guard{Key: op.key, Value: op.guard.expected})
		if readable && !held {
			return &GuardRefusedError{EntityType: op.guard.entityType, ID: op.guard.id, Condition: op.guard.condition}
		}
	}
	if !carried {
		return nil
	}
	return &GuardRefusedError{}
}

// guardHolds reads g's key and reports whether the stored record satisfies
// g (absent when g.Value is nil, else exactly g.Value). readable is false
// when the read fails, in which case held means nothing.
func guardHolds(ctx context.Context, store kvstore.KVStore, g kvstore.Guard) (held, readable bool) {
	data, err := store.Get(ctx, g.Key)
	if err != nil {
		if !isNotFoundError(err) {
			return false, false
		}
		data = nil
	}
	if g.Value == nil {
		return data == nil, true
	}
	return data != nil && bytes.Equal(data, g.Value), true
}

// Rollback discards all queued operations without applying them, and gives
// every queued save whose ID RegisterSave derived, or RegisterSaveIfAbsent
// generated, back the ID it was registered with.
// After Rollback, the UnitOfWork is closed and cannot be reused.
// It is safe to call Rollback multiple times or after Commit.
func (uow *UnitOfWork) Rollback() {
	// Only a rollback that closes the unit of work discards its batch: one
	// after Commit leaves the IDs as Commit left them (written, or already
	// restored when the batch was known not to be written).
	if uow.closed.CompareAndSwap(false, true) {
		uow.restoreDerivedIDs()
	}
	uow.ops = nil
}

// Len returns the number of queued operations.
func (uow *UnitOfWork) Len() int {
	return len(uow.ops)
}

// IsClosed returns true if the UnitOfWork has been committed or rolled back.
func (uow *UnitOfWork) IsClosed() bool {
	return uow.closed.Load()
}

// extractGenericDAO extracts the underlying *genericDAO from a GenericDAO interface.
// It handles direct genericDAO and transactionalDAO wrapper types.
func extractGenericDAO[E Entity](dao GenericDAO[E]) (*genericDAO[E], error) {
	switch d := dao.(type) {
	case *genericDAO[E]:
		return d, nil
	case *transactionalDAO[E]:
		return d.genericDAO, nil
	default:
		return nil, InvalidConfigError{
			Field:  "dao",
			Reason: fmt.Sprintf("unsupported DAO type %T for UnitOfWork", dao),
		}
	}
}
