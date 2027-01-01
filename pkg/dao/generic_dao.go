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
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/entityindex"
	entitypkg "github.com/jeremyhahn/go-qrdb/pkg/entity"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/planner"
)

// genericDAO implements GenericDAO using kvstore.KVStore.
// It works transparently with all QRDB storage backends.
// Every KVStore implementation provides index methods uniformly.
type genericDAO[E Entity] struct {
	store      kvstore.KVStore
	entityType string
	newEntity  func() E
	codec      Codec[E]
	timeout    time.Duration
	idGen      IDGenerator
	// database is the optional database namespace prefix used to scope
	// secondary index lookups. When non-empty, index names are resolved
	// as "{database}.{entityType}.{fieldName}".
	database string
	// indexesUnsupported records that the store refused index registration
	// with kvstore.ErrIndexUnsupported. It is set once at construction and
	// read-only thereafter.
	//
	// It exists because the query planner used to derive its index catalog
	// purely from the entity's struct tags, never asking the store. A field
	// tagged `index:"true"` therefore routed to KVStore.QueryIndex on stores
	// that maintain no indexes, which answered (nil, nil) — so adding an
	// index is what BROKE the query, and it failed toward "nothing found"
	// with no error. When this is true buildCatalog advertises nothing, the
	// planner falls back to full scans, and results are correct.
	indexesUnsupported bool
	// compoundIndexesUnsupported records the same for COMPOUND indexes,
	// tracked separately because a store can serve one kind and not the
	// other: lifecycle.kvStoreAdapter maintains real single-field indexes
	// through the engine but has no compound verb at all.
	compoundIndexesUnsupported bool
	// holdsSecrets records that E can contain a SecretBytes, so discard
	// walks only entities that can hold protected memory.
	holdsSecrets bool
}

// Ensure genericDAO implements GenericDAO.
var _ GenericDAO[Entity] = (*genericDAO[Entity])(nil)

// New creates a new GenericDAO for the given entity type.
//
// Parameters:
//   - store: The underlying KVStore (from server.GetKVStore(shardID))
//   - entityType: The namespace/partition for this entity type (e.g., "users", "sessions")
//   - newEntity: Factory function that creates new empty entity instances
//   - opts: Optional configuration (codec, timeout, IDGenerator)
//
// Example:
//
//	kvStore := server.GetKVStore(1)
//	userDAO, err := dao.New(kvStore, "users", func() *User { return &User{} })
func New[E Entity](
	store kvstore.KVStore,
	entityType string,
	newEntity func() E,
	opts ...Option,
) (GenericDAO[E], error) {
	if store == nil {
		return nil, InvalidConfigError{Field: "store", Reason: "cannot be nil"}
	}
	if entityType == "" {
		return nil, InvalidConfigError{Field: "entityType", Reason: "cannot be empty"}
	}
	if newEntity == nil {
		return nil, InvalidConfigError{Field: "newEntity", Reason: "cannot be nil"}
	}

	cfg := ParseOptions(opts...)

	codec, err := NewCodec[E](cfg.CodecType)
	if err != nil {
		return nil, err
	}

	idGen := cfg.IDGen
	if idGen == nil {
		idGen = &UnixNanoGenerator{}
	}

	dao := &genericDAO[E]{
		store:        store,
		entityType:   entityType,
		newEntity:    newEntity,
		codec:        codec,
		timeout:      cfg.Timeout,
		idGen:        idGen,
		database:     cfg.Database,
		holdsSecrets: holdsSecretBytes(reflect.TypeFor[E]()),
	}

	// Parse struct tags for index definitions and register them.
	entity := newEntity()
	eType := reflect.TypeOf(entity)
	if eType.Kind() == reflect.Pointer {
		eType = eType.Elem()
	}

	// A malformed index tag fails construction. It used to be swallowed: the
	// error was bound and then read only as a CONDITION, so a bad tag skipped
	// registration and New returned a working DAO with none of the indexes the
	// author wrote. That is the same fail-silent shape as `index:""` itself —
	// the tag exists, nothing tells you it did nothing — so fixing one without
	// the other would move the silence rather than remove it (go-qrdb#57).
	indexMeta, err := index.ParseIndexTags(eType)
	if err != nil {
		return nil, err
	}
	hasCompoundIndexes := false
	var indexedFields []string
	for fieldName := range indexMeta {
		indexedFields = append(indexedFields, fieldName)
	}
	if cr, ok := any(entity).(index.CompoundIndexRegisterer); ok {
		hasCompoundIndexes = len(cr.CompoundIndexes()) > 0
		for _, def := range cr.CompoundIndexes() {
			indexedFields = append(indexedFields, def.Fields...)
		}
	}
	if err := refuseSecretIndexes(entityType, eType, indexedFields); err != nil {
		return nil, err
	}
	if len(indexMeta) > 0 || hasCompoundIndexes {
		// Convert IndexMetadata to EntityIndex definitions. IndexName is set
		// to the name THIS DAO will look the index up by, which is
		// database-qualified when WithDatabase is in play. Leaving the store
		// to compose the name is how a WithDatabase DAO ends up creating
		// "member.Team" and querying "tenantdb.member.Team".
		singleIndexes := make([]kvstore.EntityIndex, 0, len(indexMeta))
		for fieldName, meta := range indexMeta {
			jsonName := jsonFieldName(eType, fieldName)
			sf, _ := eType.FieldByName(fieldName)
			singleIndexes = append(singleIndexes, kvstore.EntityIndex{
				IndexName:     dao.indexName(fieldName),
				FieldName:     fieldName,
				JSONFieldName: jsonName,
				Unique:        meta.Config.Unique || meta.Config.Type == index.IndexTypeUnique,
				Sparse:        meta.Config.Sparse,
				CaseSensitive: meta.Config.CaseSensitive,
				Numeric:       hasNumericTerms(sf.Type),
			})
		}
		// Compound indexes from the CompoundIndexRegisterer interface.
		var compoundIndexes []kvstore.EntityIndex
		if cr, ok := any(entity).(index.CompoundIndexRegisterer); ok {
			for _, def := range cr.CompoundIndexes() {
				jsonNames := make([]string, len(def.Fields))
				for i, fieldName := range def.Fields {
					jsonNames[i] = jsonFieldName(eType, fieldName)
				}
				compoundIndexes = append(compoundIndexes, kvstore.EntityIndex{
					IndexName:      dao.compoundIndexName(def.Fields),
					FieldNames:     def.Fields,
					JSONFieldNames: jsonNames,
					Unique:         def.Unique,
					Sparse:         def.Sparse,
					CaseSensitive:  def.CaseSensitive,
				})
			}
		}

		// Register each KIND separately, because a store can serve one and
		// not the other: the lifecycle adapter maintains real single-field
		// indexes through the engine but has no compound verb at all.
		// Registering them together would let one kind's refusal disable the
		// other — or, worse, let a store accept the batch and silently drop
		// the compound definitions, which is what it used to do. The DAO
		// would then advertise compound indexes to the planner, route a query
		// to QueryCompoundIndex, and get a refusal where a full scan was
		// correct.
		//
		// Neither result is discarded. ErrIndexUnsupported is a capability
		// statement and downgrades that kind to full scans; any other error
		// is a real failure and fails construction, because continuing would
		// leave the DAO believing it has indexes the store never created.
		if len(singleIndexes) > 0 {
			if regErr := store.RegisterEntityIndexes(entityType, singleIndexes); regErr != nil {
				if !errors.Is(regErr, kvstore.ErrIndexUnsupported) {
					return nil, regErr
				}
				dao.indexesUnsupported = true
			}
		}
		if len(compoundIndexes) > 0 {
			if regErr := store.RegisterEntityIndexes(entityType, compoundIndexes); regErr != nil {
				if !errors.Is(regErr, kvstore.ErrIndexUnsupported) {
					return nil, regErr
				}
				dao.compoundIndexesUnsupported = true
			}
		}
	}

	// Register entity type in global entity registry for SQL bridge.
	// The MarshalFunc/UnmarshalFunc closures capture the DAO's codec
	// so the EntityTable serializes/deserializes identically regardless
	// of which codec was selected (JSON, MsgPack, CBOR, etc.).
	idJSON, idGo := detectIDField(newEntity, eType)
	regFields := buildRegistrationFields(eType, indexMeta, idGo)
	_ = entitypkg.Global().Register(&entitypkg.Registration{
		EntityType:  entityType,
		StructType:  eType,
		Fields:      regFields,
		IDFieldJSON: idJSON,
		IDFieldGo:   idGo,
		Database:    cfg.Database,
		CodecType:   string(cfg.CodecType),
		NewFunc:     func() any { return newEntity() },
		MarshalFunc: func(v any) ([]byte, error) {
			e, ok := v.(E)
			if !ok {
				return nil, InvalidEntityError{Reason: "type mismatch"}
			}
			return codec.Marshal(e)
		},
		// The SQL bridge reads an entity's columns and drops it, and a
		// SecretBytes field is never a column (buildRegistrationFields),
		// so the secrets of an entity decoded for it are destroyed here
		// rather than held in locked memory nothing releases.
		UnmarshalFunc: func(data []byte) (any, error) {
			e := newEntity()
			if err := codec.Unmarshal(data, &e); err != nil {
				return nil, err
			}
			dao.discard(e)
			return e, nil
		},
	})

	return dao, nil
}

// discard destroys the secrets of entities the DAO decoded for its own use
// and does not return to its caller: a natural-key check, a record a query
// filters out or pages past, what a call collected before it failed. Only an
// entity handed to the caller may hold protected memory, since nothing else
// would ever destroy it. It is a no-op for an entity type holding no
// SecretBytes.
func (d *genericDAO[E]) discard(entities ...E) {
	if !d.holdsSecrets {
		return
	}
	for _, e := range entities {
		destroySecrets(e)
	}
}

// Save persists an entity to storage.
//
// When EntityID() is 0 and the configured IDGenerator is a
// DeterministicIDGenerator (FieldHashGenerator, CryptoFieldHashGenerator,
// DynamicFieldHashGenerator, CryptoDynamicFieldHashGenerator), the generated
// ID can already name a record -- a hash-derived ID is drawn from a 64-bit
// space shared by every natural-key value the generator ever hashes
// (go-qrdb#589). Save decides what that means (the coordinator ruling from
// the go-qrdb#589 review): a record at that ID carrying the SAME
// natural-key value is the SAME logical entity, so the write proceeds as an
// atomic update (CompareAndSwap against the record just read); a record
// carrying a DIFFERENT natural-key value is a genuine collision, refused
// with *IDCollisionError rather than silently overwritten. See
// saveDeterministic.
//
// A caller with EntityID() already set (an update, or a non-deterministic
// generator) takes the unconditional Put path unchanged.
func (d *genericDAO[E]) Save(ctx context.Context, entity E) error {
	if entity.EntityID() == 0 {
		if gen, deterministic := d.idGen.(DeterministicIDGenerator); deterministic {
			return d.saveDeterministic(ctx, entity, gen)
		}
		entity.SetEntityID(d.idGen.NextID(entity))
	}

	// Serialize entity
	data, err := d.codec.Marshal(entity)
	if err != nil {
		return SerializationFailedError{EntityType: d.entityType, Cause: err}
	}

	// Apply timeout if not already set
	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	// Store in KVStore
	key := d.makeKey(entity.EntityID())
	return d.store.Put(ctx, key, data)
}

// maxSaveDeterministicAttempts bounds saveDeterministic's read-compare-swap
// retry loop for the update case: a concurrent writer can win the
// CompareAndSwap between the read that confirmed the same natural key and
// the swap, and retrying re-reads the new value rather than giving up after
// the first lost race. Bounded for the same reason every CAS retry loop in
// this codebase is -- unbounded retry under sustained concurrent writes
// would starve the caller instead of reporting an outcome.
const maxSaveDeterministicAttempts = 8

// saveDeterministic implements Save's contract for a DeterministicIDGenerator
// and EntityID() == 0: the generator's own ID is assigned, then an atomic
// create-if-absent write (PutIfAbsent) is attempted. When the key is already
// occupied, the coordinator ruling decides what happens next:
//
//   - The occupying record carries the SAME natural-key value as entity:
//     the same logical entity, so this is an UPDATE. Applied with
//     CompareAndSwap against the exact bytes just read, so the write stays
//     atomic against a concurrent writer -- a lost race retries, bounded by
//     maxSaveDeterministicAttempts, rather than silently skipping the write
//     or reporting a false collision.
//   - The occupying record carries a DIFFERENT natural-key value (or
//     entity's own natural-key field cannot be read at all, so there is
//     nothing to compare): a genuine collision, refused with
//     *IDCollisionError. Nothing is overwritten.
func (d *genericDAO[E]) saveDeterministic(ctx context.Context, entity E, gen DeterministicIDGenerator) error {
	entity.SetEntityID(gen.NextID(entity))

	atomicStore, ok := d.store.(kvstore.AtomicKVStore)
	if !ok {
		return &AtomicWriteUnsupportedError{EntityType: d.entityType}
	}

	expectedValue, hasNaturalKey := extractNaturalKeyValue(entity, gen.FieldName())

	data, err := d.codec.Marshal(entity)
	if err != nil {
		return SerializationFailedError{EntityType: d.entityType, Cause: err}
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	key := d.makeKey(entity.EntityID())

	for attempt := 0; attempt < maxSaveDeterministicAttempts; attempt++ {
		stored, putErr := atomicStore.PutIfAbsent(ctx, key, data)
		if putErr != nil {
			if errors.Is(putErr, kvstore.ErrAtomicWriteUnsupported) {
				return &AtomicWriteUnsupportedError{EntityType: d.entityType, Err: putErr}
			}
			return putErr
		}
		if stored {
			return nil
		}

		// The key is occupied. Read it back to decide whether this is the
		// same logical entity (an update) or a different one (a collision).
		existingData, getErr := d.store.Get(ctx, key)
		if getErr != nil {
			return getErr
		}
		if existingData == nil {
			// Raced a delete between PutIfAbsent and Get; the key is absent
			// again, so retry the create.
			continue
		}

		if !hasNaturalKey {
			// entity carries no comparable natural-key value of its own (the
			// configured field is absent from this entity), so there is
			// nothing to verify sameness against: the occupied key is a
			// collision.
			return &IDCollisionError{EntityType: d.entityType, ID: entity.EntityID()}
		}

		existing := d.newEntity()
		if unmarshalErr := d.codec.Unmarshal(existingData, &existing); unmarshalErr != nil {
			return DeserializationFailedError{EntityType: d.entityType, Cause: unmarshalErr}
		}
		mismatch := VerifyNaturalKey(existing, d.entityType, gen.FieldName(), expectedValue)
		d.discard(existing)
		if mismatch != nil {
			return &IDCollisionError{EntityType: d.entityType, ID: entity.EntityID()}
		}

		// Same natural key: an update. CompareAndSwap from the bytes just
		// read, so the write stays atomic against a concurrent writer
		// instead of blindly overwriting whatever is there now.
		swapped, swapErr := atomicStore.CompareAndSwap(ctx, key, existingData, data)
		if swapErr != nil {
			if errors.Is(swapErr, kvstore.ErrAtomicWriteUnsupported) {
				return &AtomicWriteUnsupportedError{EntityType: d.entityType, Err: swapErr}
			}
			return swapErr
		}
		if swapped {
			return nil
		}
		// Lost the race to a concurrent writer; retry from PutIfAbsent so a
		// delete in between is handled too.
	}
	return &SaveContentionExhaustedError{EntityType: d.entityType, ID: entity.EntityID(), Attempts: maxSaveDeterministicAttempts}
}

// SaveIfAbsent persists an entity only when its key is absent.
//
// The condition is delegated to the KVStore's atomic primitive rather than
// evaluated here. Checking with Get and then calling Put would reintroduce the
// window the operation exists to close: two callers would both observe the key
// missing and both write, so a single-use record could be created twice.
//
// A store that cannot perform an atomic conditional write is refused rather
// than emulated — see kvstore.AtomicKVStore for why that capability is optional
// and why silently degrading would be worse than failing.
func (d *genericDAO[E]) SaveIfAbsent(ctx context.Context, entity E) (bool, error) {
	atomicStore, ok := d.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType}
	}

	if entity.EntityID() == 0 {
		entity.SetEntityID(d.idGen.NextID(entity))
	}

	data, err := d.codec.Marshal(entity)
	if err != nil {
		return false, SerializationFailedError{EntityType: d.entityType, Cause: err}
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	stored, err := atomicStore.PutIfAbsent(ctx, d.makeKey(entity.EntityID()), data)
	if err != nil && errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		// The store has the method but not the capability. That is the same
		// condition as having neither, so it is the same typed refusal.
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType, Err: err}
	}
	return stored, err
}

// CompareAndSwap persists next only while the stored bytes under next's ID
// still equal expected's marshaled bytes. See the GenericDAO interface for
// the contract: this is a single guarded store operation, not a read
// followed by a write, and is refused on a non-atomic store rather than
// emulated.
func (d *genericDAO[E]) CompareAndSwap(ctx context.Context, expected, next E) (bool, error) {
	if expected.EntityID() != next.EntityID() {
		return false, InvalidEntityIDError{
			EntityType: d.entityType,
			Reason:     "CompareAndSwap requires expected and next to share an EntityID",
		}
	}
	if next.EntityID() == 0 {
		return false, InvalidEntityIDError{EntityType: d.entityType, Reason: "cannot CompareAndSwap entity with ID 0"}
	}

	atomicStore, ok := d.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType}
	}

	expectedData, err := d.codec.Marshal(expected)
	if err != nil {
		return false, SerializationFailedError{EntityType: d.entityType, Cause: err}
	}
	nextData, err := d.codec.Marshal(next)
	if err != nil {
		return false, SerializationFailedError{EntityType: d.entityType, Cause: err}
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	swapped, err := atomicStore.CompareAndSwap(ctx, d.makeKey(next.EntityID()), expectedData, nextData)
	if err != nil && errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		// Same distinction SaveIfAbsent draws: the store has the method but
		// not the capability, which is the identical refusal as having
		// neither.
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType, Err: err}
	}
	return swapped, err
}

// DeleteIfMatch removes entity only while the stored bytes under its ID
// still equal entity's own marshaled bytes. See the GenericDAO interface for
// the contract.
func (d *genericDAO[E]) DeleteIfMatch(ctx context.Context, entity E) (bool, error) {
	id := entity.EntityID()
	if id == 0 {
		return false, InvalidEntityIDError{EntityType: d.entityType, Reason: "cannot DeleteIfMatch entity with ID 0"}
	}

	atomicStore, ok := d.store.(kvstore.AtomicKVStore)
	if !ok {
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType}
	}

	expectedData, err := d.codec.Marshal(entity)
	if err != nil {
		return false, SerializationFailedError{EntityType: d.entityType, Cause: err}
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	deleted, err := atomicStore.CompareAndDelete(ctx, d.makeKey(id), expectedData)
	if err != nil && errors.Is(err, kvstore.ErrAtomicWriteUnsupported) {
		return false, &AtomicWriteUnsupportedError{EntityType: d.entityType, Err: err}
	}
	return deleted, err
}

// SaveWithCondition persists an entity only if the given condition is
// satisfied. See the GenericDAO interface for the contract: the condition is
// evaluated with a read followed by a write, so the single-operation
// transaction below sequences the two but does not make them atomic against a
// concurrent caller (go-qrdb#59).
func (d *genericDAO[E]) SaveWithCondition(ctx context.Context, entity E, cond Condition) error {
	tx, err := d.beginTx(ctx)
	if err != nil {
		return err
	}
	if err := tx.SaveWithCondition(entity, cond); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit(ctx)
}

// beginTx creates a DAOTransaction for this genericDAO.
// This is used internally by SaveWithCondition to wrap single-operation
// conditional saves in a transaction.
func (d *genericDAO[E]) beginTx(_ context.Context) (DAOTransaction[E], error) {
	txDAO := &transactionalDAO[E]{
		genericDAO: d,
	}
	return newDAOTransaction(txDAO), nil
}

// Get retrieves an entity by ID, reporting a missing entity as NotFoundError.
//
// Absence has TWO spellings here, and reading only the error missed the one the
// interface actually documents. kvstore.KVStore.Get answers "(nil, nil) when key
// does not exist", so a miss arrives as no error and no bytes — which used to
// fall through to the codec and surface as DeserializationFailedError, making
// every ordinary absence look like data corruption (go-qrdb#58).
//
// Absence is a NIL slice, not a zero-length one, and the difference is load
// bearing. MemoryKVStore returns `make([]byte, 0)` for a stored empty value —
// non-nil, length zero — and nil only for a key it does not hold, so the two
// ARE distinguishable and testing len() would conflate them. A stored empty
// record is damage, not absence: it reaches the codec and fails there. That is
// the distinction that has to survive, because an absence reported as
// corruption merely cries wolf, while corruption reported as absence lets a
// caller conclude the record must be created and overwrite what was there.
func (d *genericDAO[E]) Get(ctx context.Context, id uint64) (E, error) {
	var zero E

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	key := d.makeKey(id)
	data, err := d.store.Get(ctx, key)
	if err != nil {
		// Check if it's a not found error
		if isNotFoundError(err) {
			return zero, NotFoundError{EntityType: d.entityType, ID: id}
		}
		return zero, err
	}
	if data == nil {
		return zero, NotFoundError{EntityType: d.entityType, ID: id}
	}

	entity := d.newEntity()
	if err := d.codec.Unmarshal(data, &entity); err != nil {
		return zero, DeserializationFailedError{EntityType: d.entityType, Cause: err}
	}

	return entity, nil
}

// GetByNaturalKey retrieves the entity whose natural-key field equals value.
// See the GenericDAO interface for the contract: this is Get(ctx,
// generator.IDForValue(value)) plus the VerifyNaturalKey check Get alone
// cannot perform, in one call a caller cannot split apart and only do half
// of (go-qrdb#589).
func (d *genericDAO[E]) GetByNaturalKey(ctx context.Context, value string) (E, error) {
	var zero E

	namedGen, ok := d.idGen.(DeterministicIDGenerator)
	if !ok {
		return zero, &UnsupportedIDGeneratorError{EntityType: d.entityType}
	}

	entity, err := d.Get(ctx, namedGen.IDForValue(value))
	if err != nil {
		return zero, err
	}

	if err := VerifyNaturalKey(entity, d.entityType, namedGen.FieldName(), value); err != nil {
		d.discard(entity)
		return zero, err
	}

	return entity, nil
}

// Delete removes an entity from storage.
func (d *genericDAO[E]) Delete(ctx context.Context, entity E) error {
	id := entity.EntityID()
	if id == 0 {
		return InvalidEntityIDError{EntityType: d.entityType, Reason: "cannot delete entity with ID 0"}
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	key := d.makeKey(id)
	return d.store.Delete(ctx, key)
}

// Count returns the total number of entities.
func (d *genericDAO[E]) Count(ctx context.Context) (int, error) {
	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	count := 0
	err := d.store.Scan(ctx, d.prefixKey(), func(_ string, _ []byte) error {
		count++
		return nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

// Page retrieves a page of entities.
func (d *genericDAO[E]) Page(ctx context.Context, query PageQuery) (PageResult[E], error) {
	// Normalize query parameters
	if query.Page < 1 {
		query.Page = 1
	}
	if query.PageSize < 1 {
		query.PageSize = 25
	}

	result := PageResult[E]{
		Entities: make([]E, 0, query.PageSize),
		Page:     query.Page,
		PageSize: query.PageSize,
	}

	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	offset := (query.Page - 1) * query.PageSize

	// A SortField request orders the WHOLE entity set before paging. Paging
	// first and sorting only the page that landed from storage-key order
	// would answer with the right-looking shape (a sorted slice of the
	// requested size) over the wrong candidates, silently skipping and
	// repeating entities across the page boundary.
	if query.SortField != "" {
		all := make([]E, 0)
		err := d.store.Scan(ctx, d.prefixKey(), func(_ string, value []byte) error {
			entity := d.newEntity()
			if err := d.codec.Unmarshal(value, &entity); err != nil {
				// Log and skip malformed entities
				return nil
			}
			all = append(all, entity)
			return nil
		})
		if err != nil {
			d.discard(all...)
			return result, err
		}

		sortEntitiesByField(all, query.SortField, query.SortOrder)

		result.Total = len(all)
		if offset >= len(all) {
			d.discard(all...)
			return result, nil
		}

		end := offset + query.PageSize
		if end > len(all) {
			end = len(all)
		}
		d.discard(all[:offset]...)
		d.discard(all[end:]...)
		result.Entities = append(result.Entities, all[offset:end]...)
		result.HasMore = end < len(all)
		return result, nil
	}

	// First, count total entities for pagination metadata
	total, err := d.Count(ctx)
	if err != nil {
		return result, err
	}
	result.Total = total

	current := 0
	collected := 0

	err = d.store.Scan(ctx, d.prefixKey(), func(_ string, value []byte) error {
		// Skip until we reach the offset
		if current < offset {
			current++
			return nil
		}

		// Check if we've collected enough for this page
		if collected >= query.PageSize {
			// We found one more, so there's more data
			result.HasMore = true
			return ErrStopIteration
		}

		entity := d.newEntity()
		if err := d.codec.Unmarshal(value, &entity); err != nil {
			// Log and skip malformed entities
			return nil
		}

		result.Entities = append(result.Entities, entity)
		collected++
		current++
		return nil
	})

	if err != nil && !errors.Is(err, ErrStopIteration) {
		d.discard(result.Entities...)
		result.Entities = result.Entities[:0]
		return result, err
	}

	return result, nil
}

// ForEachPage iterates over all entities page by page.
// The callback receives the full PageResult including pagination metadata.
// The callback is always called at least once, even for empty result sets.
func (d *genericDAO[E]) ForEachPage(ctx context.Context, query PageQuery, fn PagerFunc[E]) error {
	currentPage := query.Page
	if currentPage < 1 {
		currentPage = 1
	}
	if query.PageSize < 1 {
		query.PageSize = 25
	}

	for {
		q := PageQuery{
			Page:      currentPage,
			PageSize:  query.PageSize,
			SortOrder: query.SortOrder,
			SortField: query.SortField,
		}

		result, err := d.Page(ctx, q)
		if err != nil {
			return err
		}

		// Always call the callback, even for empty results
		if err := fn(result); err != nil {
			if errors.Is(err, ErrStopIteration) {
				return nil
			}
			return err
		}

		if !result.HasMore {
			break
		}

		currentPage++
	}

	return nil
}

// EntityType returns the entity type name.
func (d *genericDAO[E]) EntityType() string {
	return d.entityType
}

// makeKey constructs a storage key for an entity ID.
// Format: <entityType>/<id>.
func (d *genericDAO[E]) makeKey(id uint64) string {
	return fmt.Sprintf("%s/%d", d.entityType, id)
}

// prefixKey returns the prefix for scanning all entities of this type.
func (d *genericDAO[E]) prefixKey() string {
	return d.entityType + "/"
}

// indexName constructs the storage index name for a field. When a database
// namespace is configured, the name is "{database}.{entityType}.{fieldName}"
// for per-database isolation; otherwise it uses the legacy
// "{entityType}.{fieldName}" format for backward compatibility. The SQL entity
// tables look the index up by the same rule (entityindex.Name).
func (d *genericDAO[E]) indexName(fieldName string) string {
	return entityindex.Name(d.database, d.entityType, fieldName)
}

// scanBound renders one side of an index range for the store, preserving an
// OPEN bound as nil.
//
// fmt.Sprint(nil) is the string "<nil>", and the planner leaves one side nil
// for every one-sided range — `Team > "alpha"` sets RangeStart only. Rendering
// that as "<nil>" produced the range ["alpha", "<nil>"), and since "<" sorts
// below every lowercase term the range is empty: the query returned NOTHING,
// with a nil error, over an index that held matches.
//
// ScanByCompoundIndex already guarded its bounds this way, which is what makes
// the single-field path an oversight rather than a design.
func scanBound(v interface{}) []byte {
	if isNilValue(v) {
		return nil
	}
	return []byte(fmt.Sprint(v))
}

// isNilValue reports whether v is nil, including a TYPED nil carried in a
// non-nil interface — a (*string)(nil) passed as interface{} is not == nil,
// but fmt.Sprint renders it "<nil>" just the same, so the untyped check alone
// leaves the bug reachable through any nilable typed bound.
func isNilValue(v interface{}) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map,
		reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return rv.IsNil()
	default:
		return false
	}
}

// compoundIndexName constructs the storage index name for a compound index,
// matching the convention buildCatalog advertises to the planner and the
// engine's own naming: the fields joined by "_" in declaration order, under
// the same database qualification single-field indexes use.
func (d *genericDAO[E]) compoundIndexName(fields []string) string {
	if len(fields) == 0 {
		return ""
	}
	joined := fields[0]
	for _, f := range fields[1:] {
		joined += "_" + f
	}
	return d.indexName(joined)
}

// ensureTimeout returns a context with the DAO's timeout applied.
// If the context already has a deadline, it is returned unchanged.
func (d *genericDAO[E]) ensureTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, d.timeout) // #nosec G118 -- cancel returned to caller
}

// QueryByIndex returns all entities matching the given field value.
func (d *genericDAO[E]) QueryByIndex(ctx context.Context, fieldName string, value interface{}) ([]E, error) {
	return d.queryByIndexValues(ctx, fieldName, []interface{}{value})
}

// queryByIndexValues retrieves the entities whose indexed field equals any of
// values. An entity several values select is returned once.
func (d *genericDAO[E]) queryByIndexValues(ctx context.Context, fieldName string, values []interface{}) ([]E, error) {
	keys, err := d.indexKeys(ctx, fieldName, values)
	if err != nil {
		return nil, err
	}
	return d.loadEntities(ctx, keys)
}

// indexKeys returns the storage keys of the entities whose indexed field
// equals any of values, each key once.
func (d *genericDAO[E]) indexKeys(ctx context.Context, fieldName string, values []interface{}) ([][]byte, error) {
	if d.answersByScan(fieldName, values...) {
		return d.scanKeys(ctx, planner.Predicate{Field: fieldName, Op: planner.OpIn, Values: values})
	}

	indexName := d.indexName(fieldName)

	var keys [][]byte
	seen := make(map[string]struct{})
	for _, value := range values {
		found, err := d.store.QueryIndex(ctx, indexName, []byte(fmt.Sprint(value)))
		if err != nil {
			return nil, err
		}
		for _, k := range found {
			if _, dup := seen[string(k)]; dup {
				continue
			}
			seen[string(k)] = struct{}{}
			keys = append(keys, k)
		}
	}

	return keys, nil
}

// QueryOneByIndex returns a single entity matching the given field value.
// Returns NotFoundError if no matching entity exists.
func (d *genericDAO[E]) QueryOneByIndex(ctx context.Context, fieldName string, value interface{}) (E, error) {
	var zero E

	entities, err := d.QueryByIndex(ctx, fieldName, value)
	if err != nil {
		return zero, err
	}

	if len(entities) == 0 {
		return zero, NotFoundError{EntityType: d.entityType, ID: 0}
	}
	d.discard(entities[1:]...)

	return entities[0], nil
}

// ScanByIndex returns all entities with indexed field values in the
// range [start, end).
func (d *genericDAO[E]) ScanByIndex(ctx context.Context, fieldName string, start, end interface{}) ([]E, error) {
	keys, err := d.scanIndexKeys(ctx, fieldName, start, end)
	if err != nil {
		return nil, err
	}
	return d.loadEntities(ctx, keys)
}

// scanIndexKeys returns the storage keys of the entities with indexed field
// values in the range [start, end), each key once.
func (d *genericDAO[E]) scanIndexKeys(ctx context.Context, fieldName string, start, end interface{}) ([][]byte, error) {
	if d.answersByScan(fieldName, start, end) {
		var bounds []planner.Predicate
		if !isNilValue(start) {
			bounds = append(bounds, planner.Predicate{Field: fieldName, Op: planner.OpGte, Value: start})
		}
		if !isNilValue(end) {
			bounds = append(bounds, planner.Predicate{Field: fieldName, Op: planner.OpLt, Value: end})
		}
		return d.scanKeys(ctx, bounds...)
	}

	scanResult, err := d.store.ScanIndex(ctx, d.indexName(fieldName), scanBound(start), scanBound(end))
	if err != nil {
		return nil, err
	}

	var keys [][]byte
	seen := make(map[string]struct{})
	for _, bucket := range scanResult {
		for _, k := range bucket {
			if _, dup := seen[string(k)]; dup {
				continue
			}
			seen[string(k)] = struct{}{}
			keys = append(keys, k)
		}
	}
	return keys, nil
}

// PageByIndex returns a page of entities matching the given index field value.
func (d *genericDAO[E]) PageByIndex(ctx context.Context, fieldName string, value interface{}, query PageQuery) (PageResult[E], error) {
	if query.Page < 1 {
		query.Page = 1
	}
	if query.PageSize < 1 {
		query.PageSize = 25
	}

	result := PageResult[E]{
		Entities: make([]E, 0, query.PageSize),
		Page:     query.Page,
		PageSize: query.PageSize,
	}

	allKeys, err := d.indexKeys(ctx, fieldName, []interface{}{value})
	if err != nil {
		return result, err
	}

	result.Total = len(allKeys)

	offset := (query.Page - 1) * query.PageSize
	if offset >= len(allKeys) {
		return result, nil
	}

	end := offset + query.PageSize
	if end > len(allKeys) {
		end = len(allKeys)
	}
	result.HasMore = end < len(allKeys)

	prefix := d.prefixKey()
	for _, k := range allKeys[offset:end] {
		keyStr := string(k)
		if !strings.HasPrefix(keyStr, prefix) {
			continue
		}
		idStr := keyStr[len(prefix):]
		id, parseErr := strconv.ParseUint(idStr, 10, 64)
		if parseErr != nil {
			continue
		}
		entity, getErr := d.Get(ctx, id)
		if getErr != nil {
			if isNotFoundError(getErr) || IsNotFound(getErr) {
				continue
			}
			d.discard(result.Entities...)
			result.Entities = result.Entities[:0]
			return result, getErr
		}
		result.Entities = append(result.Entities, entity)
	}

	if query.SortField != "" && len(result.Entities) > 1 {
		sortEntitiesByField(result.Entities, query.SortField, query.SortOrder)
	}

	return result, nil
}

// CountByIndex returns the count of entities matching the given index value
// without loading entities.
func (d *genericDAO[E]) CountByIndex(ctx context.Context, fieldName string, value interface{}) (int, error) {
	keys, err := d.indexKeys(ctx, fieldName, []interface{}{value})
	if err != nil {
		return 0, err
	}
	return len(keys), nil
}

// QueryByCompoundIndex returns all entities matching the given compound
// index field values. All values must match exactly.
func (d *genericDAO[E]) QueryByCompoundIndex(ctx context.Context, indexName string, fieldValues []interface{}) ([]E, error) {
	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	values := make([][]byte, len(fieldValues))
	for i, v := range fieldValues {
		values[i] = []byte(fmt.Sprint(v))
	}

	keys, err := d.store.QueryCompoundIndex(ctx, indexName, values)
	if err != nil {
		return nil, err
	}

	return d.loadEntities(ctx, keys)
}

// ScanByCompoundIndex returns entities matching a prefix of compound index
// fields with an optional range on the next field.
func (d *genericDAO[E]) ScanByCompoundIndex(ctx context.Context, indexName string, prefixValues []interface{}, rangeStart, rangeEnd interface{}) ([]E, error) {
	ctx, cancel := d.ensureTimeout(ctx)
	defer cancel()

	prefix := make([][]byte, len(prefixValues))
	for i, v := range prefixValues {
		prefix[i] = []byte(fmt.Sprint(v))
	}

	// scanBound rather than a bare nil check: a TYPED nil is not == nil but
	// still renders as "<nil>", which would become a bound sorting below
	// every term instead of an open one.
	start, end := scanBound(rangeStart), scanBound(rangeEnd)

	result, err := d.store.ScanCompoundIndex(ctx, indexName, prefix, start, end)
	if err != nil {
		return nil, err
	}

	// Collect all entity keys from the scan result.
	var allKeys [][]byte
	seen := make(map[string]struct{})
	for _, entityKeys := range result {
		for _, key := range entityKeys {
			keyStr := string(key)
			if _, exists := seen[keyStr]; !exists {
				allKeys = append(allKeys, key)
				seen[keyStr] = struct{}{}
			}
		}
	}

	return d.loadEntities(ctx, allKeys)
}

// loadEntities loads entities by their storage keys using the same
// pattern as QueryByIndex: parse the key to extract the entity ID,
// then use Get for type-safe retrieval.
func (d *genericDAO[E]) loadEntities(ctx context.Context, keys [][]byte) ([]E, error) {
	entities := make([]E, 0, len(keys))
	prefix := d.prefixKey()
	for _, k := range keys {
		keyStr := string(k)
		if !strings.HasPrefix(keyStr, prefix) {
			continue
		}
		idStr := keyStr[len(prefix):]
		id, parseErr := strconv.ParseUint(idStr, 10, 64)
		if parseErr != nil {
			continue
		}
		entity, getErr := d.Get(ctx, id)
		if getErr != nil {
			if isNotFoundError(getErr) || IsNotFound(getErr) {
				continue
			}
			d.discard(entities...)
			return nil, getErr
		}
		entities = append(entities, entity)
	}
	return entities, nil
}

// sortEntitiesByField stably sorts a slice of entities by the given struct
// field name; see compareField for the order.
func sortEntitiesByField[E any](entities []E, fieldName string, order int) {
	slices.SortStableFunc(entities, func(a, b E) int {
		if order == SortDescending {
			a, b = b, a
		}
		return compareField(a, b, fieldName)
	})
}

// compareField orders two entities by a struct field: numbers by value (NaN
// before every other number), time.Time in time order, and every other type by
// its text.
func compareField(a, b interface{}, fieldName string) int {
	av, bv := structField(a, fieldName), structField(b, fieldName)
	if av.IsValid() && bv.IsValid() && av.Type() == bv.Type() {
		switch {
		case av.CanInt():
			return cmp.Compare(av.Int(), bv.Int())
		case av.CanUint():
			return cmp.Compare(av.Uint(), bv.Uint())
		case av.CanFloat():
			return cmp.Compare(av.Float(), bv.Float())
		case av.Type() == reflect.TypeFor[time.Time]():
			at, aOK := av.Interface().(time.Time)
			bt, bOK := bv.Interface().(time.Time)
			if aOK && bOK {
				return at.Compare(bt)
			}
		}
	}
	return strings.Compare(fieldValue(a, fieldName), fieldValue(b, fieldName))
}

// structField returns the named field of a struct or pointer to one, or the
// zero reflect.Value when there is none.
func structField(entity interface{}, fieldName string) reflect.Value {
	v := reflect.ValueOf(entity)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct {
		return reflect.Value{}
	}
	return v.FieldByName(fieldName)
}

// fieldValue extracts a string representation of a struct field value via reflection.
func fieldValue(entity interface{}, fieldName string) string {
	f := structField(entity, fieldName)
	if !f.IsValid() {
		return ""
	}
	return fmt.Sprint(f.Interface())
}

// jsonFieldName returns the JSON tag name for a struct field.
// Falls back to the Go field name if no json tag is set.
func jsonFieldName(structType reflect.Type, fieldName string) string {
	field, ok := structType.FieldByName(fieldName)
	if !ok {
		return fieldName
	}
	tag := field.Tag.Get("json")
	if tag == "" || tag == "-" {
		return fieldName
	}
	// Parse the tag; JSON tags can be "name,omitempty".
	if idx := strings.IndexByte(tag, ','); idx != -1 {
		tag = tag[:idx]
	}
	if tag == "" {
		return fieldName
	}
	return tag
}

// isNotFoundError checks if an error indicates "not found".
// Uses errors.As to properly handle wrapped errors.
func isNotFoundError(err error) bool {
	if err == nil {
		return false
	}
	// Check for QRDB's error type using errors.As for wrapped errors
	var dbErr *dberrors.QRDBError
	if errors.As(err, &dbErr) {
		return dbErr.Code == dberrors.ErrNotFound
	}
	return false
}

// buildRegistrationFields converts struct reflection data and index metadata
// into entity.FieldMeta for the entity registry. Each exported field is
// included; index metadata enriches fields that have index tags.
func buildRegistrationFields(eType reflect.Type, indexMeta map[string]*index.IndexMetadata, idFieldGo string) []entitypkg.FieldMeta {
	fields := make([]entitypkg.FieldMeta, 0, eType.NumField())
	for i := 0; i < eType.NumField(); i++ {
		sf := eType.Field(i)
		// A SecretBytes field is no SQL column: the bridge would read the
		// secret out of protected memory into a result row.
		if !sf.IsExported() || holdsSecretBytes(sf.Type) {
			continue
		}
		fm := entitypkg.FieldMeta{
			GoName:       sf.Name,
			JSONName:     jsonFieldName(eType, sf.Name),
			GoType:       sf.Type,
			GoKind:       sf.Type.Kind(),
			IsPrimaryKey: sf.Name == idFieldGo,
		}
		if meta, ok := indexMeta[sf.Name]; ok {
			fm.Indexed = true
			fm.Unique = meta.Config.Unique || meta.Config.Type == index.IndexTypeUnique
			fm.Sparse = meta.Config.Sparse
			fm.CaseSensitive = meta.Config.CaseSensitive
		}
		fields = append(fields, fm)
	}
	return fields
}

// refuseSecretIndexes refuses an index over a field that holds a
// SecretBytes, since the index would keep a copy of the secret as its term.
func refuseSecretIndexes(entityType string, eType reflect.Type, fieldNames []string) error {
	for _, name := range fieldNames {
		if sf, ok := eType.FieldByName(name); ok && holdsSecretBytes(sf.Type) {
			return SecretFieldIndexedError{EntityType: entityType, Field: name}
		}
	}
	return nil
}

// idSentinel is the value used to detect which struct field holds the
// entity ID. SetEntityID sets this value, then we scan all uint64 fields
// to find the one that matches.
const idSentinel = uint64(0xDEADBEEFCAFEBABE)

// detectIDField identifies the Go and JSON names of the entity ID field
// by using a sentinel value. It creates a temporary entity, calls
// SetEntityID with the sentinel, then scans struct fields to find the
// matching uint64 field.
func detectIDField[E Entity](newEntity func() E, eType reflect.Type) (jsonName, goName string) {
	e := newEntity()
	e.SetEntityID(idSentinel)
	v := reflect.ValueOf(e)
	if v.Kind() == reflect.Pointer {
		v = v.Elem()
	}
	for i := 0; i < eType.NumField(); i++ {
		sf := eType.Field(i)
		if !sf.IsExported() {
			continue
		}
		fv := v.Field(i)
		if fv.Kind() == reflect.Uint64 && fv.Uint() == idSentinel {
			return jsonFieldName(eType, sf.Name), sf.Name
		}
	}
	// Fallback: assume first uint64 field or conventional names.
	return "id", "ID"
}
