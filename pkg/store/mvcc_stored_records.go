package store

import (
	"bytes"
	"context"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// StoredRecord is one record of an MVCC state machine's store exactly as it
// is stored: its MVCC-encoded key and its value.
type StoredRecord struct {
	Key   []byte
	Value []byte
}

// NodeLocalRecordError is returned by ImportStoredRecords for a record whose
// key is one of the state machine's node-local keys, which no import carries.
type NodeLocalRecordError struct {
	Key string
}

func (e *NodeLocalRecordError) Error() string {
	return "stored records import: node-local key " + e.Key + " is not importable"
}

// StoredRecords returns every record of the published view whose stored key
// keep accepts, as stored: data, revision history, time-series points and
// retention, secondary index entries and definitions alike. Node-local keys
// are never returned. It reads the view a full scan reads, so it sees one
// committed state.
func (s *MVCCStateMachine) StoredRecords(ctx context.Context, keep func(stored []byte) bool) ([]StoredRecord, error) {
	pin, err := s.PinStoredRecords(ctx)
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	return pin.Records(ctx, keep)
}

// StoredRecordsPin is the store's state at the point PinStoredRecords
// returned: Records reads that state however many writes land after it,
// until Close. A pin holds a scan, so Close of the store waits for it.
type StoredRecordsPin struct {
	s       *MVCCStateMachine
	v       *readView
	snap    storage.Snapshot // v's snapshot, read under the scan's admission
	release func()
	once    sync.Once
}

// PinStoredRecords pins the store's current state for StoredRecords-style
// reads, so a caller can fix a consistent point cheaply and read it later.
func (s *MVCCStateMachine) PinStoredRecords(ctx context.Context) (*StoredRecordsPin, error) {
	if err := s.rlock(ctx); err != nil {
		return nil, &ReadError{Key: "", Err: err}
	}
	// A full scan must not hold s.mu: Update's publish waits for it.
	v, snap, release, err := s.beginScan()
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	return &StoredRecordsPin{s: s, v: v, snap: snap, release: release}, nil
}

// Records returns every pinned record keep accepts, as StoredRecords does.
func (p *StoredRecordsPin) Records(ctx context.Context, keep func(stored []byte) bool) ([]StoredRecord, error) {
	p.s.scanning(p.v)
	iter := p.snap.NewIterator(nil)
	defer func() { _ = iter.Close() }()
	var out []StoredRecord
	for iter.SeekToFirst(); iter.Valid(); iter.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		k := iter.Key()
		if isNodeLocalKey(k) || !keep(k) {
			continue
		}
		out = append(out, StoredRecord{Key: bytes.Clone(k), Value: bytes.Clone(iter.Value())})
	}
	if err := iter.Error(); err != nil {
		return nil, &ReadError{Key: "", Err: err}
	}
	return out, nil
}

// Close releases the pin; later calls do nothing.
func (p *StoredRecordsPin) Close() {
	p.once.Do(func() {
		p.s.endScan(p.v)
		p.release()
	})
}

// ImportStoredRecords writes records, as StoredRecords returned them, into
// the store beneath the running engine in one batch that also raises the
// persisted revision counter over every revision the records carry. The
// engine then re-reads its revision counter and index definitions and a new
// view is published, so the next write is numbered above the imported
// records and the imported indexes answer at once. Lease-table records
// among them (lease.SelectRecords) join the table under new ids, the lease
// id each imported key names is rewritten to match, and the lessor reloads,
// so the imported leases still expire and revoke their keys.
//
// Like RecoverFromSnapshot it writes outside the Raft log: only the single
// replica of a single-replica shard may call it, with the shard's writes
// fenced.
func (s *MVCCStateMachine) ImportStoredRecords(ctx context.Context, records []StoredRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.db == nil {
		return &NotOpenError{}
	}
	// One admission spans the import's commit and its publication, as in
	// Update: a sealed barrier refuses the import before it writes, and a
	// gate closing after the commit waits for the view it publishes.
	adm, err := s.seals.Admit()
	if err != nil {
		return err
	}
	defer adm.Done()
	stg := admittedView(s.storage, adm)

	batch := stg.Batch()
	defer func() { _ = batch.Close() }()
	var leaseRecs []lease.Record
	for _, r := range records {
		if isNodeLocalKey(r.Key) {
			return &NodeLocalRecordError{Key: string(r.Key)}
		}
		if lease.IsTableKey(r.Key) {
			leaseRecs = append(leaseRecs, lease.Record{Key: r.Key, Value: r.Value})
		}
	}
	// The records' leases join the table under new ids above its sequence,
	// and every lease id a record names follows its lease to its new id (an
	// id the records do not carry becomes no lease), so no imported key
	// names a lease the store already holds for keys of its own.
	// A lease's ownership record (service.LeaseOwnerKeyPrefix) names the
	// lease's id: it and its binding take the name the new id gives them.
	stage, owners := service.SplitLeaseOwnerBindings(leaseRecs)
	remap, err := lease.StageSelectedIDs(stg, batch, stage)
	if err != nil {
		return &WriteError{Err: err}
	}
	rebind := lease.Rebind(remap)
	if err := service.StageLeaseOwnerBindings(batch, owners, rebind); err != nil {
		return &WriteError{Err: err}
	}
	var highest int64
	for _, r := range records {
		if lease.IsTableKey(r.Key) {
			continue
		}
		renamed, owner, live, err := RenameStoredLeaseOwner(r.Key, rebind)
		if err != nil {
			return &WriteError{Err: err}
		}
		if owner {
			if !live {
				continue
			}
			r.Key = renamed
		}
		// Every record's revision counts toward the counter, a compaction
		// floor's included: a quiet compacted database can carry a floor
		// above its last retained record, and the next write must land
		// above that floor.
		rev, ok, err := mvcc.StoredRevision(r.Key, r.Value)
		if err != nil {
			return &WriteError{Err: err}
		}
		if ok && rev > highest {
			highest = rev
		}
		// A compaction floor the records carry is staged never below the
		// floor this store holds for that prefix, so an import cannot reopen
		// history compacted here; ReloadRevision takes it up.
		handled, err := mvcc.StageCompactionFloor(stg, batch, r.Key, r.Value)
		if err != nil {
			return &WriteError{Err: err}
		}
		if handled {
			continue
		}
		val, err := mvcc.RebindStoredLease(r.Key, r.Value, rebind)
		if err != nil {
			return &WriteError{Err: err}
		}
		if err := batch.Set(r.Key, val); err != nil {
			return &WriteError{Err: err}
		}
	}
	if err := mvcc.StageRevisionWatermark(stg, batch, highest); err != nil {
		return &WriteError{Err: err}
	}
	if err := batch.Commit(); err != nil {
		return &WriteError{Err: err}
	}
	if err := s.engine.ReloadRevision(); err != nil {
		return err
	}
	if err := s.engine.ReloadIndexes(); err != nil {
		return err
	}
	if len(leaseRecs) > 0 {
		if err := s.engine.ReloadLeases(); err != nil {
			return err
		}
	}
	return s.publishView(adm)
}
