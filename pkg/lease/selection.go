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

package lease

import (
	"bytes"
	"maps"
	"math"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// Record is one raw lease-table record: its key under TablePrefix and its
// value, as the table stores them.
type Record struct {
	Key   []byte
	Value []byte
}

// SelectedRecords returns the lease-table records that go with a selection
// of keys: the binding of every key selects accepts, and the lease record,
// checkpoint and renewal of every lease those bindings name. A backup of a
// selection of databases carries them beside the databases' records, so a
// restored key keeps the lease that expires it.
func SelectedRecords(r storage.Reader, selects func(key []byte) bool) ([]Record, error) {
	t, err := readTable(r)
	if err != nil {
		return nil, err
	}
	ids := make(map[int64]struct{})
	var out []Record
	for _, k := range slices.Sorted(maps.Keys(t.bindings)) {
		if !selects([]byte(k)) {
			continue
		}
		id := t.bindings[k]
		ids[id] = struct{}{}
		out = append(out, BindingRecord([]byte(k), id))
	}
	for _, id := range slices.Sorted(maps.Keys(ids)) {
		out = append(out, Record{Key: leaseRecordKey(id), Value: encodeInt64(t.ttls[id])})
		if c, ok := t.checkpoints[id]; ok {
			out = append(out, Record{Key: checkpointRecordKey(id), Value: encodeInt64(c)})
		}
		if idx, ok := t.renewals[id]; ok {
			out = append(out, Record{Key: renewalRecordKey(id), Value: encodeIndex(idx)})
		}
	}
	return out, nil
}

// SelectRecords keeps, of a dump's lease-table records, the ones
// SelectedRecords would carry for selects: the bindings of selected keys and
// the lease, checkpoint and renewal records of the leases they name. A
// selection restored from a whole unit's dump holds its whole table (the
// sequence, the renewal marker and other databases' leases); a selection's
// own dump passes through unchanged.
//
// A record it cannot place -- of no known family, or with a lease id that
// does not decode -- is kept, so that StageSelectedIDs refuses the dump
// rather than the restore losing the record in silence.
func SelectRecords(records []Record, selects func(key []byte) bool) []Record {
	ids := make(map[int64]struct{})
	for _, rec := range records {
		bound, ok := BoundKey(rec.Key)
		if !ok || !selects(bound) {
			continue
		}
		if id, ok := decodeInt64(rec.Value); ok {
			ids[id] = struct{}{}
		}
	}
	var out []Record
	for _, rec := range records {
		if keepsRecord(rec.Key, ids, selects) {
			out = append(out, rec)
		}
	}
	return out
}

// keepsRecord reports whether SelectRecords keeps the record under table key
// k, given the ids of the leases the selected bindings name.
func keepsRecord(k []byte, ids map[int64]struct{}, selects func(key []byte) bool) bool {
	if bound, ok := BoundKey(k); ok {
		return selects(bound)
	}
	if string(k) == sequenceKey || string(k) == recordFromKey {
		return false
	}
	for _, prefix := range []string{leaseRecordPrefix, checkpointRecordPrefix, renewalRecordPrefix} {
		raw, ok := bytes.CutPrefix(k, []byte(prefix))
		if !ok {
			continue
		}
		if id, ok := decodeInt64(raw); ok {
			_, named := ids[id]
			return named
		}
	}
	return true
}

// StageSelectedIDs stages records SelectedRecords returned into the lease
// table r reads, through w, and returns the new id each staged lease took, by
// its id in records. The leases are issued new ids above r's sequence, in the
// order of their old ids, and the sequence is raised over them, so a restored
// lease never takes the id of a lease the target already holds or will grant.
// A restore rewrites every lease reference its other records carry through
// the returned ids (Rebind), so no restored key names a lease id of the
// target's own table.
//
// A renewal record is checked but not staged: its index counts the source's
// log, and against the target's log it would reject the target's own
// checkpoints of the lease (see Lessor.ApplyCheckpoints). It has nothing to
// guard there, as no checkpoint sampled before the restore names the new id.
//
// A record that is no selected lease-table record, is malformed, repeats
// another's key, or names a lease the selection does not hold is a
// *CorruptTableError, before anything is staged. So is a sequence in r that is
// negative or leaves too few ids for the selection's leases. A failed write is a *TableWriteError; w then holds part of the
// selection and must be discarded.
//
// The ids are free only as long as r's sequence stands: the caller keeps
// grants out until w commits, and stages one selection per batch.
func StageSelectedIDs(r storage.Reader, w Writer, records []Record) (map[int64]int64, error) {
	if len(records) == 0 {
		return nil, nil
	}
	t, err := readTable(r)
	if err != nil {
		return nil, err
	}
	sel, err := parseSelection(records)
	if err != nil {
		return nil, err
	}

	// Every id the selection takes must lie in 1..MaxInt64: past either end the
	// leases would be issued NoLease or a negative id. The table's own reload
	// does not check this, so it is checked here, before the first write.
	if t.seq < 0 {
		return nil, &CorruptTableError{Key: sequenceKey, Reason: "sequence is negative"}
	}
	if int64(len(sel.ttls)) > math.MaxInt64-t.seq {
		return nil, &CorruptTableError{Key: sequenceKey, Reason: "sequence leaves too few lease ids for the selection"}
	}

	remap := make(map[int64]int64, len(sel.ttls))
	seq := t.seq
	for _, id := range slices.Sorted(maps.Keys(sel.ttls)) {
		seq++
		remap[id] = seq
		if err := w.Set(leaseRecordKey(seq), encodeInt64(sel.ttls[id])); err != nil {
			return nil, &TableWriteError{Err: err}
		}
		if c, ok := sel.checkpoints[id]; ok {
			if err := w.Set(checkpointRecordKey(seq), encodeInt64(c)); err != nil {
				return nil, &TableWriteError{Err: err}
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(sel.bindings)) {
		rec := BindingRecord([]byte(k), remap[sel.bindings[k]])
		if err := w.Set(rec.Key, rec.Value); err != nil {
			return nil, &TableWriteError{Err: err}
		}
	}
	if err := w.Set([]byte(sequenceKey), encodeInt64(seq)); err != nil {
		return nil, &TableWriteError{Err: err}
	}
	return remap, nil
}

// selection is what the records of a selection hold, by their source's lease
// ids.
type selection struct {
	ttls        map[int64]int64
	checkpoints map[int64]int64
	bindings    map[string]int64
}

// parseSelection decodes records and checks them against each other as
// readTable checks a stored table. A table holds one record per key, so a
// repeated key is refused, even with an equal value.
func parseSelection(records []Record) (*selection, error) {
	sel := &selection{
		ttls:        make(map[int64]int64),
		checkpoints: make(map[int64]int64),
		bindings:    make(map[string]int64),
	}
	renewals := make(map[int64]struct{})
	seen := make(map[string]struct{}, len(records))
	for _, rec := range records {
		k := rec.Key
		if _, repeated := seen[string(k)]; repeated {
			return nil, &CorruptTableError{Key: string(k), Reason: "selection repeats the record"}
		}
		seen[string(k)] = struct{}{}
		if bound, ok := BoundKey(k); ok {
			id, ok := decodeInt64(rec.Value)
			if !ok {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed binding record"}
			}
			sel.bindings[string(bound)] = id
		} else if raw, ok := bytes.CutPrefix(k, []byte(leaseRecordPrefix)); ok {
			id, idOK := decodeInt64(raw)
			ttl, ttlOK := decodeInt64(rec.Value)
			if !idOK || !ttlOK || id <= 0 || ttl <= 0 {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed lease record"}
			}
			sel.ttls[id] = ttl
		} else if raw, ok := bytes.CutPrefix(k, []byte(checkpointRecordPrefix)); ok {
			id, idOK := decodeInt64(raw)
			remaining, remainingOK := decodeInt64(rec.Value)
			if !idOK || !remainingOK {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed checkpoint record"}
			}
			sel.checkpoints[id] = remaining
		} else if raw, ok := bytes.CutPrefix(k, []byte(renewalRecordPrefix)); ok {
			id, idOK := decodeInt64(raw)
			if _, indexOK := decodeIndex(rec.Value); !idOK || !indexOK {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed renewal record"}
			}
			renewals[id] = struct{}{}
		} else {
			return nil, &CorruptTableError{Key: string(k), Reason: "not a selected lease-table record"}
		}
	}

	for k, id := range sel.bindings {
		if _, held := sel.ttls[id]; !held {
			return nil, &CorruptTableError{Key: string(bindingKey([]byte(k))), Reason: "binding names a lease the selection does not hold"}
		}
	}
	for id, remaining := range sel.checkpoints {
		ttl, held := sel.ttls[id]
		if !held {
			return nil, &CorruptTableError{Key: string(checkpointRecordKey(id)), Reason: "checkpoint names a lease the selection does not hold"}
		}
		if remaining <= 0 || remaining > ttl {
			return nil, &CorruptTableError{Key: string(checkpointRecordKey(id)), Reason: "checkpoint is outside the lease's TTL"}
		}
	}
	for id := range renewals {
		if _, held := sel.ttls[id]; !held {
			return nil, &CorruptTableError{Key: string(renewalRecordKey(id)), Reason: "renewal names a lease the selection does not hold"}
		}
	}
	return sel, nil
}

// Rebind returns the function a restore maps every lease id its records
// carry through: a lease StageSelectedIDs staged takes its new id, and any
// other id -- a lease the restore did not bring, so one the target may hold
// for keys of its own -- becomes NoLease.
func Rebind(remap map[int64]int64) func(old int64) int64 {
	return func(old int64) int64 {
		if id, ok := remap[old]; ok {
			return id
		}
		return NoLease
	}
}

// BindingRecord returns the lease-table record that binds key to lease id.
// A restore that renames a bound key -- a lease's ownership record names
// its lease's id, which the restore changes -- stages the binding under the
// new name with this.
func BindingRecord(key []byte, id int64) Record {
	return Record{Key: bindingKey(key), Value: encodeInt64(id)}
}
