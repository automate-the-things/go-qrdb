package store

import (
	"bytes"
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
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
	if err := s.rlock(ctx); err != nil {
		return nil, &ReadError{Key: "", Err: err}
	}
	// A full scan must not hold s.mu: Update's publish waits for it.
	v, release, err := s.beginScan()
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	defer release()
	defer s.endScan(v)
	s.scanning(v)

	iter := v.snap.NewIterator(nil)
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

// ImportStoredRecords writes records, as StoredRecords returned them, into
// the store beneath the running engine in one batch that also raises the
// persisted revision counter over every revision the records carry. The
// engine then re-reads its revision counter and index definitions and a new
// view is published, so the next write is numbered above the imported
// records and the imported indexes answer at once.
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

	batch := s.storage.Batch()
	defer func() { _ = batch.Close() }()
	var highest int64
	for _, r := range records {
		if isNodeLocalKey(r.Key) {
			return &NodeLocalRecordError{Key: string(r.Key)}
		}
		if rev, ok := mvcc.StoredRevision(r.Key, r.Value); ok && rev > highest {
			highest = rev
		}
		if err := batch.Set(r.Key, r.Value); err != nil {
			return &WriteError{Err: err}
		}
	}
	if err := mvcc.StageRevisionWatermark(s.storage, batch, highest); err != nil {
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
	return s.publishView()
}
