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

// Package vector provides the storage layer for vector embeddings and metadata.
package vector

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble/v2"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/interfaces"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/quiesce"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector/schema"
	"github.com/jeremyhahn/go-qrdb/pkg/syncwatch"
)

// PebbleVectorStorage implements the Storage interface using PebbleDB.
type PebbleVectorStorage struct {
	db      *pebble.DB
	config  *Config
	logger  interfaces.Logger
	metrics *vectorMetrics

	// nsMu guards nsCache and idAllocators, and the stored records behind
	// them: a namespace is created or deleted with it held exclusively, and
	// an ID is allocated and its counter stored with it held shared.
	nsMu sync.RWMutex

	// Namespace info cache
	nsCache map[string]*NamespaceInfo

	// ID allocation per namespace
	idAllocators map[string]*idAllocator

	// gate admits operations against Close: every method that touches db
	// holds it shared from its closed check to its last DB call (enter,
	// leave), and Close holds it exclusively. Lock order is gate, then nsMu,
	// then an idAllocator's mu.
	gate   sync.RWMutex
	closed atomic.Bool

	// Semaphores for rate limiting
	readSem  chan struct{}
	writeSem chan struct{}

	// syncs times every write committed with pebble.Sync.
	syncs *syncwatch.Observer

	// seals registers the store with its barrier's quiesce gate: every
	// write holds its lease (leased), so a Seal drains the store's writes
	// in flight and refuses new ones with the typed sealed error.
	seals *pebblestore.SealWatch
}

// idAllocator is one namespace's ID counter. mu is held from raising last to
// storing it, so the stored counter never moves backwards.
type idAllocator struct {
	mu   sync.Mutex
	last uint64 // the last ID issued
}

// barrierSealed reports whether err is a sealed barrier's refusal: pkg/seal's
// sentinels, a sealing barrier's closed quiesce gate (the file store's
// *SealedError), or Pebble's sealed at-rest barrier.
func barrierSealed(err error) bool {
	return errors.Is(err, seal.ErrSealed) || errors.Is(err, seal.ErrBarrierSealed) ||
		errors.Is(err, quiesce.ErrSealing) || errors.Is(err, pebblestore.ErrBarrierSealed)
}

// leasedWriteHook, when set by a test, runs inside a write's quiesce lease
// before the write reaches Pebble.
var leasedWriteHook func()

// StorageOption configures a PebbleVectorStorage instance.
type StorageOption func(*pebble.Options)

// WithEncryptor applies enc to the Pebble options, wrapping their FS with
// barrier-driven AES-256-GCM encryption through pkg/storage/pebble's
// adapter. A nil enc or an enc whose barrier is nil is a no-op, so
// plaintext deployments and tests are unaffected.
func WithEncryptor(enc *atrest.Encryptor) StorageOption {
	return func(o *pebble.Options) {
		if enc.Enabled() {
			o.FS = pebblestore.WrapVFS(o.FS, enc.Wrap)
		}
	}
}

// NewPebbleVectorStorage creates a new PebbleDB vector storage instance.
func NewPebbleVectorStorage(config *Config, logger interfaces.Logger, opts ...StorageOption) (*PebbleVectorStorage, error) {
	if config == nil {
		return nil, ErrInvalidConfig
	}
	if logger == nil {
		return nil, ErrInvalidConfig
	}

	// Validate and apply defaults
	if err := config.Validate(); err != nil {
		return nil, err
	}
	config = config.WithDefaults()

	// Convert config to PebbleDB options
	pOpts := config.ToPebbleOptions()

	// Apply storage options (e.g. encryption FS wrapper).
	for _, opt := range opts {
		opt(pOpts)
	}

	// Route Pebble's internal WAL/compaction chatter to slog DEBUG (quiet at the
	// default INFO level) unless an option already supplied a logger.
	if pOpts.Logger == nil {
		pOpts.Logger = pebblestore.NewLogger(nil)
	}

	// Open the database, registered with its barrier's quiesce gate.
	db, seals, err := pebblestore.Open(config.DataDir, pOpts, barrierSealed)
	if err != nil {
		return nil, err
	}

	// Create semaphores for rate limiting
	readSem := make(chan struct{}, config.MaxConcurrentReads)
	writeSem := make(chan struct{}, config.MaxConcurrentWrites)

	s := &PebbleVectorStorage{
		db:           db,
		config:       config,
		logger:       logger.WithField("component", "vector_storage"),
		metrics:      newVectorMetrics(),
		idAllocators: make(map[string]*idAllocator),
		nsCache:      make(map[string]*NamespaceInfo),
		readSem:      readSem,
		writeSem:     writeSem,
		syncs:        syncwatch.ForStorage(syncwatch.BackendPebble, syncwatch.WithAttrs(slog.String("dir", config.DataDir))),
		seals:        seals,
	}

	// Load existing namespaces and initialize ID allocators
	if err := s.loadNamespaces(); err != nil {
		_ = db.Close() //nolint:gosec // G104: Error deliberately ignored - cleanup during error path
		seals.Close()
		return nil, err
	}

	s.logger.Info("PebbleDB vector storage initialized")

	return s, nil
}

// durably runs write with pebble.Sync when the store syncs writes, timing it
// through s.syncs, and with pebble.NoSync otherwise.
func (s *PebbleVectorStorage) durably(write func(*pebble.WriteOptions) error) error {
	return s.leased(func() error {
		if !s.config.SyncWrites {
			return write(pebble.NoSync)
		}
		start := s.syncs.Now()
		err := write(pebble.Sync)
		s.syncs.Since(start)
		return err
	})
}

// leased runs write inside the store's quiesce lease. A write refused by a
// sealing or sealed barrier fails with a *pebblestore.SealedError before it
// reaches Pebble; an admitted write holds the lease until it returns, so a
// Seal waits for it before the key leaves memory.
func (s *PebbleVectorStorage) leased(write func() error) error {
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	if leasedWriteHook != nil {
		leasedWriteHook()
	}
	return write()
}

// newBatch is a batch on s whose Commit runs through s.durably, so a store
// that syncs writes commits its batches with pebble.Sync, timed.
func (s *PebbleVectorStorage) newBatch() *vectorBatch {
	b := newVectorBatch(s.db, s.metrics)
	b.durably = s.durably
	return b
}

// enter admits one operation through the close gate. It reports false,
// holding nothing, once the storage is closed; on true the caller must call
// leave when it has made its last DB call. An admitted method never calls
// another exported method: a nested shared acquisition deadlocks against a
// Close waiting for the gate, so shared bodies live in unexported helpers.
func (s *PebbleVectorStorage) enter() bool {
	s.gate.RLock()
	if s.closed.Load() {
		s.gate.RUnlock()
		return false
	}
	return true
}

// leave releases the close gate taken by a successful enter.
func (s *PebbleVectorStorage) leave() {
	s.gate.RUnlock()
}

// loadNamespaces loads existing namespaces and initializes ID allocators.
func (s *PebbleVectorStorage) loadNamespaces() error {
	prefix := schema.EncodeNamespacesPrefix()
	opts := &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: schema.PrefixSuccessor(prefix),
	}

	iter, err := s.db.NewIter(opts)
	if err != nil {
		return err
	}
	defer func() { _ = iter.Close() }()

	count := 0
	for iter.First(); iter.Valid(); iter.Next() {
		info, err := schema.DecodeNamespaceInfo(iter.Value())
		if err != nil {
			s.logger.Warnf("Failed to decode namespace info: %v", err)
			continue
		}

		s.nsCache[info.Name] = fromSchemaNamespaceInfo(info)

		// Initialize ID allocator
		seqKey := schema.EncodeIDSequenceKey(info.Name)
		seqValue, closer, err := s.db.Get(seqKey)
		if err != nil && !errors.Is(err, pebble.ErrNotFound) {
			return err
		}

		var currentID uint64
		if err == nil {
			if len(seqValue) >= 8 {
				currentID = uint64(seqValue[0]) | uint64(seqValue[1])<<8 |
					uint64(seqValue[2])<<16 | uint64(seqValue[3])<<24 |
					uint64(seqValue[4])<<32 | uint64(seqValue[5])<<40 |
					uint64(seqValue[6])<<48 | uint64(seqValue[7])<<56
			}
			_ = closer.Close() //nolint:gosec // G104: Error deliberately ignored - cleanup during error path
		}

		s.idAllocators[info.Name] = &idAllocator{last: currentID}

		count++
	}

	if count > 0 {
		s.metrics.namespacesCount.Set(float64(count))
	}

	return iter.Error()
}

// UpsertVector inserts or updates a vector.
func (s *PebbleVectorStorage) UpsertVector(ctx context.Context, namespace string, vec *VectorValue) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	// Check context before proceeding
	if err := ctx.Err(); err != nil {
		return ErrContextCanceled
	}

	if vec == nil {
		return ErrInvalidVector
	}

	// Acquire write semaphore
	select {
	case s.writeSem <- struct{}{}:
		defer func() { <-s.writeSem }()
	case <-ctx.Done():
		return ErrContextCanceled
	}

	start := time.Now()
	defer func() {
		s.metrics.upsertLatency.Observe(time.Since(start).Seconds())
	}()

	s.metrics.upsertOps.Inc()

	// Encode vector value
	value, err := schema.EncodeVectorValue(toSchemaVectorValue(vec))
	if err != nil {
		s.metrics.errors.Inc()
		return err
	}

	// Create batch for atomic operation
	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	// Write primary vector key
	vectorKey := schema.EncodeVectorKey(namespace, vec.ID, vec.Version)
	if err := batch.Set(vectorKey, value, pebble.NoSync); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	// Delete the index entries of the record this write replaces, before the
	// new ones are set: a re-write at the same version (UpdateMetadata
	// writes Version 1) would otherwise leave a changed field's old value
	// indexed. Pebble applies batch operations in order, so an unchanged
	// field is deleted and then set again.
	if err := deleteReplacedIndexEntries(s.db, batch, namespace, vec); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	// Create metadata indexes
	for field, fieldValue := range vec.Metadata {
		metaKey := schema.EncodeMetadataKey(namespace, field, fieldValue, vec.ID, vec.Version)
		if err := batch.Set(metaKey, []byte{}, pebble.NoSync); err != nil {
			s.metrics.errors.Inc()
			return err
		}

		// Create reverse index
		reverseKey := schema.EncodeReverseKey(namespace, vec.ID, field, vec.Version)
		reverseValue := []byte(fieldValue)
		if err := batch.Set(reverseKey, reverseValue, pebble.NoSync); err != nil {
			s.metrics.errors.Inc()
			return err
		}
	}

	// Update namespace stats
	statsKey := schema.EncodeStatsKey(namespace, "count")
	_ = batch.Set(statsKey, encodeUint64(vec.ID), pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit

	// Commit batch
	if err := s.durably(batch.Commit); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.metrics.bytesWritten.Add(float64(len(value)))
	s.metrics.vectorsStored.Inc()

	return nil
}

// deleteStoredIndexEntries adds to batch a delete of every metadata index
// key and reverse index key of the vector stored in db under namespace, id
// and version. Nothing is deleted when no such vector is stored or it does
// not decode.
func deleteStoredIndexEntries(r pebble.Reader, batch *pebble.Batch, namespace string, id, version uint64) error {
	if storedRecordReaderHook != nil {
		r = storedRecordReaderHook(r)
	}
	value, closer, err := r.Get(schema.EncodeVectorKey(namespace, id, version))
	if errors.Is(err, pebble.ErrNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read the record version %d of vector %d replaces: %w", version, id, err)
	}
	stored, decodeErr := schema.DecodeVectorValue(value)
	_ = closer.Close() //nolint:gosec // G104: the value is decoded; a close error leaves nothing to undo
	if decodeErr != nil {
		return fmt.Errorf("decode the record version %d of vector %d replaces: %w", version, id, decodeErr)
	}
	for field, fieldValue := range stored.Metadata {
		_ = batch.Delete(schema.EncodeMetadataKey(namespace, field, fieldValue, id, version), pebble.NoSync) //nolint:gosec // G104: batch operation, checked on commit
		_ = batch.Delete(schema.EncodeReverseKey(namespace, id, field, version), pebble.NoSync)              //nolint:gosec // G104: batch operation, checked on commit
	}
	return nil
}

// storedRecordReaderHook, when set by a test, wraps the reader
// deleteStoredIndexEntries reads the replaced record through, so a test
// can fault it.
var storedRecordReaderHook func(pebble.Reader) pebble.Reader

// deleteReplacedIndexEntries deletes the index entries of the records a
// write of vec replaces: the same version and, past version 1, the one
// before it. A record that cannot be read or decoded fails the write, so
// its stale index entries are never left behind a committed upsert.
func deleteReplacedIndexEntries(r pebble.Reader, batch *pebble.Batch, namespace string, vec *VectorValue) error {
	if err := deleteStoredIndexEntries(r, batch, namespace, vec.ID, vec.Version); err != nil {
		return err
	}
	if vec.Version > 1 {
		return deleteStoredIndexEntries(r, batch, namespace, vec.ID, vec.Version-1)
	}
	return nil
}

// GetVector retrieves a vector by ID.
func (s *PebbleVectorStorage) GetVector(ctx context.Context, namespace string, id uint64) (*VectorValue, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()

	// Check context before proceeding
	if err := ctx.Err(); err != nil {
		return nil, ErrContextCanceled
	}

	if id == 0 {
		return nil, ErrInvalidID
	}

	// Acquire read semaphore
	select {
	case s.readSem <- struct{}{}:
		defer func() { <-s.readSem }()
	case <-ctx.Done():
		return nil, ErrContextCanceled
	}

	start := time.Now()
	defer func() {
		s.metrics.getLatency.Observe(time.Since(start).Seconds())
	}()

	s.metrics.getOps.Inc()

	// Find the latest version
	vectorKeyPrefix := schema.EncodeVectorKeyPrefix(namespace, id)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: vectorKeyPrefix,
		UpperBound: schema.PrefixSuccessor(vectorKeyPrefix),
	})
	if err != nil {
		s.metrics.errors.Inc()
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	// Seek to last version. A failed read also ends the iterator, and says
	// nothing about whether the vector exists.
	if !iter.Last() {
		if err := iter.Error(); err != nil {
			s.metrics.errors.Inc()
			return nil, err
		}
		return nil, ErrVectorNotFound
	}

	// Decode value
	value := iter.Value()
	schemaVec, err := schema.DecodeVectorValue(value)
	if err != nil {
		s.metrics.errors.Inc()
		return nil, err
	}

	s.metrics.bytesRead.Add(float64(len(value)))

	return fromSchemaVectorValue(schemaVec), nil
}

// DeleteVector deletes a vector by ID.
func (s *PebbleVectorStorage) DeleteVector(ctx context.Context, namespace string, id uint64) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	// Check context before proceeding
	if err := ctx.Err(); err != nil {
		return ErrContextCanceled
	}

	if id == 0 {
		return ErrInvalidID
	}

	// Acquire write semaphore
	select {
	case s.writeSem <- struct{}{}:
		defer func() { <-s.writeSem }()
	case <-ctx.Done():
		return ErrContextCanceled
	}

	start := time.Now()
	defer func() {
		s.metrics.deleteLatency.Observe(time.Since(start).Seconds())
	}()

	s.metrics.deleteOps.Inc()

	// Create batch for atomic deletion
	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	// Find all versions
	vectorKeyPrefix := schema.EncodeVectorKeyPrefix(namespace, id)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: vectorKeyPrefix,
		UpperBound: schema.PrefixSuccessor(vectorKeyPrefix),
	})
	if err != nil {
		s.metrics.errors.Inc()
		return err
	}

	found := false
	for iter.First(); iter.Valid(); iter.Next() {
		found = true
		key := iter.Key()
		_, _, version, err := schema.DecodeVectorKey(key)
		if err != nil {
			continue
		}

		// Delete vector key
		vectorKey := schema.EncodeVectorKey(namespace, id, version)
		_ = batch.Delete(vectorKey, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit

		// Delete metadata indexes using reverse index
		reversePrefix := schema.EncodeReverseKeyPrefix(namespace, id)
		reverseIter, reverseErr := s.db.NewIter(&pebble.IterOptions{
			LowerBound: reversePrefix,
			UpperBound: schema.PrefixSuccessor(reversePrefix),
		})
		if reverseErr != nil {
			continue
		}

		for reverseIter.First(); reverseIter.Valid(); reverseIter.Next() {
			_, _, field, ver, err := schema.DecodeReverseKey(reverseIter.Key())
			if err != nil {
				continue
			}

			if ver != version {
				continue
			}

			// Get the field value
			fieldValue := string(reverseIter.Value())

			// Delete metadata index
			metaKey := schema.EncodeMetadataKey(namespace, field, fieldValue, id, version)
			_ = batch.Delete(metaKey, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit

			// Delete reverse index
			reverseKey := schema.EncodeReverseKey(namespace, id, field, version)
			_ = batch.Delete(reverseKey, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit
		}
		_ = reverseIter.Close() //nolint:gosec // G104: Error deliberately ignored - iterator cleanup

		// Create tombstone
		tombstoneKey := schema.EncodeTombstoneKey(namespace, id, uint64(time.Now().Unix())) //nolint:gosec // G115: Safe conversion - Unix timestamp always positive
		_ = batch.Set(tombstoneKey, []byte{}, pebble.NoSync)                                //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit
	}
	// Close reports the error a failed read ended the loop with: versions
	// not read are neither absent nor deleted.
	if err := iter.Close(); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	if !found {
		return ErrVectorNotFound
	}

	// Commit batch
	if err := s.durably(batch.Commit); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.metrics.vectorsStored.Dec()

	return nil
}

// BatchUpsertVectors inserts or updates multiple vectors atomically.
func (s *PebbleVectorStorage) BatchUpsertVectors(ctx context.Context, namespace string, vecs []*VectorValue) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	// Check context before proceeding
	if err := ctx.Err(); err != nil {
		return ErrContextCanceled
	}

	if len(vecs) == 0 {
		return ErrEmptyBatch
	}

	// Acquire write semaphore
	select {
	case s.writeSem <- struct{}{}:
		defer func() { <-s.writeSem }()
	case <-ctx.Done():
		return ErrContextCanceled
	}

	start := time.Now()
	defer func() {
		s.metrics.batchLatency.Observe(time.Since(start).Seconds())
	}()

	batch := s.newBatch()
	defer func() { _ = batch.Close() }()

	for _, vec := range vecs {
		if err := batch.UpsertVector(namespace, vec); err != nil {
			s.metrics.errors.Inc()
			return err
		}
	}

	if err := batch.Commit(); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.metrics.vectorsStored.Add(float64(len(vecs)))

	return nil
}

// BatchDeleteVectors deletes multiple vectors atomically.
func (s *PebbleVectorStorage) BatchDeleteVectors(ctx context.Context, namespace string, ids []uint64) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	// Check context before proceeding
	if err := ctx.Err(); err != nil {
		return ErrContextCanceled
	}

	if len(ids) == 0 {
		return ErrEmptyBatch
	}

	// Acquire write semaphore
	select {
	case s.writeSem <- struct{}{}:
		defer func() { <-s.writeSem }()
	case <-ctx.Done():
		return ErrContextCanceled
	}

	start := time.Now()
	defer func() {
		s.metrics.batchLatency.Observe(time.Since(start).Seconds())
	}()

	batch := s.newBatch()
	defer func() { _ = batch.Close() }()

	for _, id := range ids {
		if err := batch.DeleteVector(namespace, id); err != nil {
			s.metrics.errors.Inc()
			return err
		}
	}

	if err := batch.Commit(); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.metrics.vectorsStored.Sub(float64(len(ids)))

	return nil
}

// ScanByMetadata scans vectors by a single metadata field.
func (s *PebbleVectorStorage) ScanByMetadata(ctx context.Context, namespace, field, value string, opts *ScanOptions) ([]*VectorValue, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()
	return s.scanByMetadata(namespace, field, value, opts)
}

// scanByMetadata is ScanByMetadata's body, for a caller already inside the
// close gate.
func (s *PebbleVectorStorage) scanByMetadata(namespace, field, value string, opts *ScanOptions) ([]*VectorValue, error) {
	start := time.Now()
	defer func() {
		s.metrics.scanLatency.Observe(time.Since(start).Seconds())
	}()

	s.metrics.scanOps.Inc()

	prefix := schema.EncodeMetadataKeyPrefix(namespace, field, value)
	iter := newMetadataIterator(s.db, prefix)
	defer func() { _ = iter.Close() }()

	results := make([]*VectorValue, 0)
	limit := -1
	offset := 0

	if opts != nil {
		limit = opts.Limit
		offset = opts.Offset
	}

	count := 0
	for iter.Next() {
		if count < offset {
			count++
			continue
		}

		if limit > 0 && len(results) >= limit {
			break
		}

		schemaVec, err := iter.Value()
		if err != nil {
			continue
		}

		results = append(results, fromSchemaVectorValue(schemaVec))
		count++
	}

	if err := iter.Err(); err != nil {
		s.metrics.errors.Inc()
		return nil, err
	}

	return results, nil
}

// ScanByMultipleFilters scans vectors by multiple metadata filters.
func (s *PebbleVectorStorage) ScanByMultipleFilters(ctx context.Context, namespace string, filters []MetadataFilter, opts *ScanOptions) ([]*VectorValue, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()

	if len(filters) == 0 {
		return s.scanNamespace(namespace, opts)
	}

	// For simplicity, scan by first filter and then filter in memory
	// A production implementation would use a more sophisticated approach
	firstFilter := filters[0] // #nosec G602 -- len(filters) == 0 returned above
	candidates, err := s.scanByMetadata(namespace, firstFilter.Field, firstFilter.Value, nil)
	if err != nil {
		return nil, err
	}

	// Filter by remaining filters
	results := make([]*VectorValue, 0)
	for _, vec := range candidates {
		match := true
		for i := 1; i < len(filters); i++ { //nolint:gosec // G602: Slice bounds checked - iterating from 1 to len
			filter := filters[i] //nolint:gosec // G602: Slice bounds checked - iterating from 1 to len(filters)
			metaValue, exists := vec.Metadata[filter.Field]
			if !exists {
				match = false
				break
			}

			switch filter.Operator {
			case FilterEqual:
				if metaValue != filter.Value {
					match = false
				}
			case FilterNotEqual:
				if metaValue == filter.Value {
					match = false
				}
			}
		}

		if match {
			results = append(results, vec)
		}
	}

	// Apply scan options
	if opts != nil {
		if opts.Offset > 0 && opts.Offset < len(results) {
			results = results[opts.Offset:] //nolint:gosec // Bounds checked
		}
		if opts.Limit > 0 && opts.Limit < len(results) {
			results = results[:opts.Limit] //nolint:gosec // Bounds checked
		}
	}

	return results, nil
}

// ScanNamespace scans all vectors in a namespace.
func (s *PebbleVectorStorage) ScanNamespace(ctx context.Context, namespace string, opts *ScanOptions) ([]*VectorValue, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()
	return s.scanNamespace(namespace, opts)
}

// scanNamespace is ScanNamespace's body, for a caller already inside the
// close gate.
func (s *PebbleVectorStorage) scanNamespace(namespace string, opts *ScanOptions) ([]*VectorValue, error) {
	start := time.Now()
	defer func() {
		s.metrics.scanLatency.Observe(time.Since(start).Seconds())
	}()

	s.metrics.scanOps.Inc()

	var fromID uint64
	skip, limit := 0, 0
	if opts != nil {
		fromID, skip, limit = opts.FromID, opts.Offset, opts.Limit
	}

	// Keys sort by ID and then by version, both big-endian, so the iterator
	// yields ascending IDs and an ID's last key is its latest version.
	prefix := schema.EncodeNamespacePrefix(namespace)
	iter := newVectorIterator(s.db, prefix)
	defer func() { _ = iter.Close() }()
	if fromID > 0 && iter.iter != nil {
		iter.iter.SetBounds(schema.EncodeVectorKeyPrefix(namespace, fromID), schema.PrefixSuccessor(prefix))
	}

	var (
		results  []*VectorValue
		latest   *VectorValue
		latestID uint64
	)
	// emit settles the previous ID's latest version, past the offset, and
	// reports whether the page is full.
	emit := func() bool {
		if latest == nil {
			return false
		}
		if skip > 0 {
			skip--
		} else {
			results = append(results, latest)
		}
		latest = nil
		return limit > 0 && len(results) >= limit
	}

	for iter.Next() {
		schemaVec, err := iter.Value()
		if err != nil {
			continue
		}
		if latest != nil && iter.id != latestID && emit() {
			return results, nil
		}
		latest, latestID = fromSchemaVectorValue(schemaVec), iter.id
	}

	if err := iter.Err(); err != nil {
		s.metrics.errors.Inc()
		return nil, err
	}
	emit()

	return results, nil
}

// CreateNamespace creates a new namespace.
func (s *PebbleVectorStorage) CreateNamespace(ctx context.Context, info *NamespaceInfo) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	if info == nil || info.Name == "" {
		return ErrInvalidNamespace
	}

	s.nsMu.Lock()
	defer s.nsMu.Unlock()

	// Check if namespace already exists
	if _, exists := s.nsCache[info.Name]; exists {
		return ErrNamespaceExists
	}

	// Encode namespace info
	value, err := schema.EncodeNamespaceInfo(toSchemaNamespaceInfo(info))
	if err != nil {
		return err
	}

	// Write namespace metadata and its ID sequence in one leased, atomic
	// commit, so a seal cannot persist one without the other
	b := s.newBatch()
	defer func() { _ = b.Close() }()
	if err := b.batch.Set(schema.EncodeNamespaceMetaKey(info.Name), value, pebble.NoSync); err != nil {
		return err
	}
	if err := b.batch.Set(schema.EncodeIDSequenceKey(info.Name), encodeUint64(0), pebble.NoSync); err != nil {
		return err
	}
	b.count++
	if err := b.Commit(); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	// Install the ID allocator and the cache entry only once committed
	s.idAllocators[info.Name] = &idAllocator{}
	s.nsCache[info.Name] = info
	s.metrics.namespaceOps.Inc()
	s.metrics.namespacesCount.Inc()

	s.logger.Infof("Created namespace: %s", info.Name)

	return nil
}

// UpdateNamespace replaces the namespace's index parameters and metadata in
// place, durably, without touching a vector or the ID sequence.
func (s *PebbleVectorStorage) UpdateNamespace(ctx context.Context, namespace string, update *NamespaceUpdate) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	if namespace == "" || update == nil {
		return ErrInvalidNamespace
	}

	s.nsMu.Lock()
	defer s.nsMu.Unlock()

	cached, exists := s.nsCache[namespace]
	if !exists {
		return ErrNamespaceNotFound
	}

	// The cached record is shared with readers holding a copy of its
	// pointer, so the update is written to a fresh record and swapped in.
	updated := *cached
	updated.IndexConfig = maps.Clone(update.IndexConfig)
	updated.Metadata = maps.Clone(update.Metadata)
	updated.UpdatedAt = update.UpdatedAt

	value, err := schema.EncodeNamespaceInfo(toSchemaNamespaceInfo(&updated))
	if err != nil {
		return err
	}
	key := schema.EncodeNamespaceMetaKey(namespace)
	if err := s.durably(func(o *pebble.WriteOptions) error {
		return s.db.Set(key, value, o)
	}); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.nsCache[namespace] = &updated
	s.metrics.namespaceOps.Inc()
	return nil
}

// DeleteNamespace deletes a namespace and all its vectors.
func (s *PebbleVectorStorage) DeleteNamespace(ctx context.Context, namespace string) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	s.nsMu.Lock()
	defer s.nsMu.Unlock()

	// Check if namespace exists
	if _, exists := s.nsCache[namespace]; !exists {
		return ErrNamespaceNotFound
	}

	// Delete all vectors in namespace
	prefix := schema.EncodeNamespacePrefix(namespace)
	opts := &pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: schema.PrefixSuccessor(prefix),
	}

	iter, err := s.db.NewIter(opts)
	if err != nil {
		s.metrics.errors.Inc()
		return err
	}
	defer func() { _ = iter.Close() }()

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	for iter.First(); iter.Valid(); iter.Next() {
		_ = batch.Delete(iter.Key(), pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit
	}

	// Delete namespace metadata
	nsKey := schema.EncodeNamespaceMetaKey(namespace)
	_ = batch.Delete(nsKey, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit

	// Delete ID sequence
	seqKey := schema.EncodeIDSequenceKey(namespace)
	_ = batch.Delete(seqKey, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit

	// Commit batch
	if err := s.durably(batch.Commit); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	// Update cache
	delete(s.nsCache, namespace)
	delete(s.idAllocators, namespace)
	s.metrics.namespaceOps.Inc()
	s.metrics.namespacesCount.Dec()

	s.logger.Infof("Deleted namespace: %s", namespace)

	return nil
}

// ListNamespaces lists all namespaces.
func (s *PebbleVectorStorage) ListNamespaces(ctx context.Context) ([]NamespaceInfo, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()

	s.nsMu.RLock()
	defer s.nsMu.RUnlock()

	results := make([]NamespaceInfo, 0, len(s.nsCache))
	for _, info := range s.nsCache {
		results = append(results, *info)
	}

	return results, nil
}

// GetNamespaceInfo gets namespace metadata.
func (s *PebbleVectorStorage) GetNamespaceInfo(ctx context.Context, namespace string) (*NamespaceInfo, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()

	s.nsMu.RLock()
	info, exists := s.nsCache[namespace]
	s.nsMu.RUnlock()

	if !exists {
		return nil, ErrNamespaceNotFound
	}

	// Get accurate vector count from storage
	stats, err := s.getStats(namespace)
	if err == nil && stats != nil {
		// Create a copy to avoid modifying the cached info
		infoCopy := &NamespaceInfo{
			Name:           info.Name,
			VectorCount:    stats.Count,
			Dimension:      info.Dimension,
			CreatedAt:      info.CreatedAt,
			UpdatedAt:      info.UpdatedAt,
			DistanceMetric: info.DistanceMetric,
			IndexType:      info.IndexType,
			IndexConfig:    info.IndexConfig,
			Metadata:       info.Metadata,
			TenantID:       info.TenantID,
			OwnerUserID:    info.OwnerUserID,
			Labels:         info.Labels,
			StorageBytes:   int64(stats.SizeBytes), //nolint:gosec // G115: Safe - stats size bounded by storage capacity
		}
		return infoCopy, nil
	}

	return info, nil
}

// GetStats returns statistics for a namespace.
func (s *PebbleVectorStorage) GetStats(ctx context.Context, namespace string) (*NamespaceStats, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()
	return s.getStats(namespace)
}

// getStats is GetStats's body, for a caller already inside the close gate.
func (s *PebbleVectorStorage) getStats(namespace string) (*NamespaceStats, error) {
	// Count vectors in namespace
	prefix := schema.EncodeNamespacePrefix(namespace)
	iter, err := s.db.NewIter(&pebble.IterOptions{
		LowerBound: prefix,
		UpperBound: schema.PrefixSuccessor(prefix),
	})
	if err != nil {
		s.metrics.errors.Inc()
		return nil, err
	}
	defer func() { _ = iter.Close() }()

	count := uint64(0)
	sizeBytes := uint64(0)

	for iter.First(); iter.Valid(); iter.Next() {
		count++
		sizeBytes += uint64(len(iter.Key()) + len(iter.Value())) //nolint:gosec // G115: Safe conversion - lengths always positive
	}

	return &NamespaceStats{
		Namespace: namespace,
		Count:     count,
		SizeBytes: sizeBytes,
	}, nil
}

// NextID allocates a new unique ID for the namespace.
func (s *PebbleVectorStorage) NextID(namespace string) (uint64, error) {
	if !s.enter() {
		return 0, ErrStorageClosed
	}
	defer s.leave()

	return s.allocateIDs(namespace, 1)
}

// allocateIDs raises namespace's counter by count, stores it and returns the
// last ID of the range, for a caller already inside the close gate. nsMu is
// held shared across the store, so a DeleteNamespace either comes first and
// the namespace is not found, or removes the counter stored here.
func (s *PebbleVectorStorage) allocateIDs(namespace string, count uint64) (uint64, error) {
	s.nsMu.RLock()
	defer s.nsMu.RUnlock()

	allocator, exists := s.idAllocators[namespace]
	if !exists {
		return 0, ErrNamespaceNotFound
	}

	allocator.mu.Lock()
	defer allocator.mu.Unlock()

	allocator.last += count
	last := allocator.last

	// Persist the ID sequence before the next caller may raise it (NoSync is
	// still fast)
	seqKey := schema.EncodeIDSequenceKey(namespace)
	if err := s.leased(func() error { return s.db.Set(seqKey, encodeUint64(last), pebble.NoSync) }); err != nil {
		// Log but don't fail - the IDs are already allocated in memory
		s.logger.Warnf("Failed to persist ID sequence for namespace %s: %v", namespace, err)
	}

	s.metrics.idAllocations.Add(float64(count))

	return last, nil
}

// BatchAllocateIDs allocates multiple IDs atomically.
func (s *PebbleVectorStorage) BatchAllocateIDs(namespace string, count int) ([]uint64, error) {
	if !s.enter() {
		return nil, ErrStorageClosed
	}
	defer s.leave()

	if count <= 0 {
		return nil, ErrInvalidID
	}

	last, err := s.allocateIDs(namespace, uint64(count))
	if err != nil {
		return nil, err
	}

	ids := make([]uint64, count)
	next := last - uint64(count) + 1
	for i := range ids {
		ids[i] = next
		next++
	}

	return ids, nil
}

// Compact manually triggers compaction for a namespace.
func (s *PebbleVectorStorage) Compact(ctx context.Context, namespace string) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	prefix := schema.EncodeNamespacePrefix(namespace)
	end := schema.PrefixSuccessor(prefix)

	s.logger.Infof("Starting compaction for namespace: %s", namespace)

	// A compaction flushes an overlapping memtable first, rotating the WAL.
	if err := s.leased(func() error { return s.db.Compact(ctx, prefix, end, true) }); err != nil {
		s.metrics.errors.Inc()
		return err
	}

	s.logger.Infof("Compaction completed for namespace: %s", namespace)

	return nil
}

// CleanupTombstones removes tombstones older than the specified duration.
func (s *PebbleVectorStorage) CleanupTombstones(ctx context.Context, olderThan time.Duration) error {
	if !s.enter() {
		return ErrStorageClosed
	}
	defer s.leave()

	cutoffTime := uint64(time.Now().Add(-olderThan).Unix()) //nolint:gosec // G115: Safe conversion - Unix timestamp always positive

	// Iterate through all namespaces
	s.nsMu.RLock()
	namespaces := make([]string, 0, len(s.nsCache))
	for ns := range s.nsCache {
		namespaces = append(namespaces, ns)
	}
	s.nsMu.RUnlock()

	batch := s.db.NewBatch()
	defer func() { _ = batch.Close() }()

	count := 0
	for _, namespace := range namespaces {
		prefix := schema.EncodeTombstonePrefix(namespace)
		iter, err := s.db.NewIter(&pebble.IterOptions{
			LowerBound: prefix,
			UpperBound: schema.PrefixSuccessor(prefix),
		})
		if err != nil {
			continue
		}

		for iter.First(); iter.Valid(); iter.Next() {
			key := iter.Key()

			// Extract timestamp from tombstone key
			// Format: t\x00{namespace}\x00{id:uint64}\x00{timestamp:uint64}
			// with both integers big-endian, as schema.EncodeTombstoneKey writes them.
			if len(key) >= 8 {
				if binary.BigEndian.Uint64(key[len(key)-8:]) < cutoffTime {
					_ = batch.Delete(key, pebble.NoSync) //nolint:gosec // G104: Error deliberately ignored - batch operation, checked on commit
					count++
				}
			}
		}
		_ = iter.Close() //nolint:gosec // G104: Error deliberately ignored - iterator cleanup
	}

	if count > 0 {
		if err := s.durably(batch.Commit); err != nil {
			s.metrics.errors.Inc()
			return err
		}

		s.logger.Infof("Cleaned up %d tombstones", count)
	}

	return nil
}

// Close closes the storage and releases all resources. Subsequent operations
// return ErrStorageClosed. Calling Close again, concurrently or after it has
// returned, is a no-op that returns nil: exactly one call closes the DB.
//
// It takes the close gate exclusively, so it waits for every in-flight
// operation to leave before it marks the storage closed and releases the DB;
// an operation that has passed its closed check always completes against a
// live DB. Operations that arrive while Close waits queue behind it and then
// see ErrStorageClosed. This is the gate pkg/storage/pebble's PebbleStorage
// uses, for the reason it documents: pebble.DB panics with ErrClosed on use
// after Close, and a bare closed check followed by the DB call is two steps
// a concurrent Close can land between.
//
// No iterator, batch or snapshot outlives the call that opened it: every
// method closes what it opens before it leaves the gate, so Close never has
// a caller-held pebble handle to wait for.
//
// The closed flag is set BEFORE db.Close and is never rolled back if
// db.Close reports an error: PebbleDB closes the database regardless and
// returns the leaked-handle report as a value.
func (s *PebbleVectorStorage) Close() error {
	s.gate.Lock()
	defer s.gate.Unlock()

	if !s.closed.CompareAndSwap(false, true) {
		return nil
	}

	s.logger.Info("Closing vector storage")

	// The store leaves its barrier's quiesce gate whether or not Pebble
	// closes cleanly: it takes no further writes either way.
	defer s.seals.Close()
	if err := s.db.Close(); err != nil {
		return err
	}

	s.logger.Info("Vector storage closed successfully")

	return nil
}

// encodeUint64 encodes a uint64 to little-endian bytes.
func encodeUint64(v uint64) []byte {
	b := make([]byte, 8)
	b[0] = byte(v)
	b[1] = byte(v >> 8)
	b[2] = byte(v >> 16)
	b[3] = byte(v >> 24)
	b[4] = byte(v >> 32)
	b[5] = byte(v >> 40)
	b[6] = byte(v >> 48)
	b[7] = byte(v >> 56)
	return b
}
