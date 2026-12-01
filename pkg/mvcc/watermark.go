package mvcc

import (
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// StoredRevision returns the revision a record stored beneath the MVCC
// engine carries: a data or revision-index key's own revision, or the value
// of the revision counter key. Any other record carries none (false).
func StoredRevision(key, value []byte) (int64, bool) {
	if len(key) == 0 {
		return 0, false
	}
	switch {
	case key[0] == prefixData:
		_, rev, err := DecodeDataKey(key)
		return rev, err == nil
	case key[0] == prefixRevIndex:
		rev, _, err := DecodeRevIndexKey(key)
		return rev, err == nil
	case len(key) == 1 && key[0] == prefixRevision:
		rev, err := DecodeRevision(value)
		return rev, err == nil
	}
	return 0, false
}

// StageRevisionWatermark sets the revision counter in batch to the larger
// of the counter persisted in stg and highest, so records imported in the
// same batch at revisions above the store's own counter never sit above it:
// the next revision the engine issues is greater than every one of them.
func StageRevisionWatermark(stg storage.Storage, batch storage.Batch, highest int64) error {
	persisted, err := stg.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "load revision", Err: err}
	}
	if persisted != nil {
		rev, derr := DecodeRevision(persisted)
		if derr != nil {
			return derr
		}
		if rev > highest {
			highest = rev
		}
	}
	return batch.Set(RevisionKey(), EncodeRevision(highest))
}

// ReloadRevision raises the store's revision and committed counters to the
// counter persisted in its storage, for records an import wrote beneath the
// running store. The counters never go back.
func (s *Store) ReloadRevision() error {
	val, err := s.storage.Get(RevisionKey())
	if err != nil {
		return &StoreError{Op: "load revision", Err: err}
	}
	if val == nil {
		return nil
	}
	rev, err := DecodeRevision(val)
	if err != nil {
		return err
	}
	for {
		cur := s.revision.Load()
		if rev <= cur || s.revision.CompareAndSwap(cur, rev) {
			break
		}
	}
	s.MarkCommitted(rev)
	return nil
}
