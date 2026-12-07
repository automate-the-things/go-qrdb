// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package lease

import (
	"bytes"
	"errors"
	"sort"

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
	keys := make([]string, 0, len(t.bindings))
	for k := range t.bindings {
		if selects([]byte(k)) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	ids := make(map[int64]bool)
	var out []Record
	for _, k := range keys {
		id := t.bindings[k]
		ids[id] = true
		out = append(out, Record{Key: bindingKey([]byte(k)), Value: encodeInt64(id)})
	}
	sorted := make([]int64, 0, len(ids))
	for id := range ids {
		sorted = append(sorted, id)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	for _, id := range sorted {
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
// sequence and other databases' leases); a selection's own dump passes
// through unchanged.
func SelectRecords(records []Record, selects func(key []byte) bool) []Record {
	ids := make(map[int64]bool)
	for _, rec := range records {
		if !bytes.HasPrefix(rec.Key, []byte(bindingPrefix)) || !selects(rec.Key[len(bindingPrefix):]) {
			continue
		}
		if id, ok := decodeInt64(rec.Value); ok {
			ids[id] = true
		}
	}
	var out []Record
	for _, rec := range records {
		k := rec.Key
		var prefix string
		switch {
		case bytes.HasPrefix(k, []byte(bindingPrefix)):
			if selects(k[len(bindingPrefix):]) {
				out = append(out, rec)
			}
			continue
		case bytes.HasPrefix(k, []byte(leaseRecordPrefix)):
			prefix = leaseRecordPrefix
		case bytes.HasPrefix(k, []byte(checkpointRecordPrefix)):
			prefix = checkpointRecordPrefix
		case bytes.HasPrefix(k, []byte(renewalRecordPrefix)):
			prefix = renewalRecordPrefix
		default:
			continue
		}
		if id, ok := decodeInt64(k[len(prefix):]); ok && ids[id] {
			out = append(out, rec)
		}
	}
	return out
}

// StageSelected stages records SelectedRecords returned into the lease
// table r reads, through w. The leases are issued new ids above r's
// sequence, in the order of their old ids, and the sequence is raised over
// them, so a restored lease never takes the id of a lease the target
// already holds or will grant. A renewal is staged only when the target
// records renewals; its index is a property of the source host's log
// otherwise. A record that is no lease-table record, or is malformed, is
// refused before anything is staged.
func StageSelected(r storage.Reader, w Writer, records []Record) error {
	_, err := StageSelectedIDs(r, w, records)
	return err
}

// StageSelectedIDs is StageSelected returning the new id each staged lease
// took, by its id in records. A restore rewrites every lease reference its
// other records carry through it (Rebind), so no restored key names a lease
// id of the target's own table.
func StageSelectedIDs(r storage.Reader, w Writer, records []Record) (map[int64]int64, error) {
	if len(records) == 0 {
		return nil, nil
	}
	t, err := readTable(r)
	if err != nil {
		return nil, err
	}
	ttls := make(map[int64]int64)
	checkpoints := make(map[int64]int64)
	renewals := make(map[int64]uint64)
	bindings := make(map[string]int64)
	for _, rec := range records {
		k := rec.Key
		switch {
		case bytes.HasPrefix(k, []byte(bindingPrefix)):
			id, ok := decodeInt64(rec.Value)
			if !ok {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed binding record"}
			}
			bindings[string(k[len(bindingPrefix):])] = id
		case bytes.HasPrefix(k, []byte(leaseRecordPrefix)):
			id, idOK := decodeInt64(k[len(leaseRecordPrefix):])
			ttl, ttlOK := decodeInt64(rec.Value)
			if !idOK || !ttlOK || id <= 0 || ttl <= 0 {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed lease record"}
			}
			ttls[id] = ttl
		case bytes.HasPrefix(k, []byte(checkpointRecordPrefix)):
			id, idOK := decodeInt64(k[len(checkpointRecordPrefix):])
			rem, remOK := decodeInt64(rec.Value)
			if !idOK || !remOK || rem <= 0 {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed checkpoint record"}
			}
			checkpoints[id] = rem
		case bytes.HasPrefix(k, []byte(renewalRecordPrefix)):
			id, idOK := decodeInt64(k[len(renewalRecordPrefix):])
			idx, idxOK := decodeIndex(rec.Value)
			if !idOK || !idxOK {
				return nil, &CorruptTableError{Key: string(k), Reason: "malformed renewal record"}
			}
			renewals[id] = idx
		default:
			return nil, &CorruptTableError{Key: string(k), Reason: "not a selected lease-table record"}
		}
	}
	for k, id := range bindings {
		if _, ok := ttls[id]; !ok {
			return nil, &CorruptTableError{Key: string(bindingKey([]byte(k))), Reason: "binding names a lease the selection does not hold"}
		}
	}
	for id, rem := range checkpoints {
		if ttl, ok := ttls[id]; !ok || rem > ttl {
			return nil, &CorruptTableError{Key: string(checkpointRecordKey(id)), Reason: "checkpoint is outside a selected lease"}
		}
	}
	old := make([]int64, 0, len(ttls))
	for id := range ttls {
		old = append(old, id)
	}
	sort.Slice(old, func(i, j int) bool { return old[i] < old[j] })
	remap := make(map[int64]int64, len(old))
	seq := t.seq
	for _, id := range old {
		seq++
		remap[id] = seq
	}
	var errs []error
	for _, id := range old {
		nid := remap[id]
		errs = append(errs, w.Set(leaseRecordKey(nid), encodeInt64(ttls[id])))
		if c, ok := checkpoints[id]; ok {
			errs = append(errs, w.Set(checkpointRecordKey(nid), encodeInt64(c)))
		}
		if idx, ok := renewals[id]; ok && t.recordFrom != 0 {
			errs = append(errs, w.Set(renewalRecordKey(nid), encodeIndex(idx)))
		}
	}
	for k, id := range bindings {
		errs = append(errs, w.Set(bindingKey([]byte(k)), encodeInt64(remap[id])))
	}
	errs = append(errs, w.Set([]byte(sequenceKey), encodeInt64(seq)))
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return remap, nil
}

// Rebind returns the function a restore maps every lease id its records
// carry through: a lease StageSelectedIDs staged takes its new id, and any
// other id -- a lease the restore did not bring, so one the target may hold
// for keys of its own -- becomes NoLease.
func Rebind(remap map[int64]int64) func(old int64) int64 {
	return func(old int64) int64 {
		if old == NoLease {
			return NoLease
		}
		return remap[old]
	}
}

// BindingRecord returns the lease-table record that binds key to lease id.
// A restore that renames a bound key -- a lease's ownership record names
// its lease's id, which the restore changes -- stages the binding under the
// new name with this.
func BindingRecord(key []byte, id int64) Record {
	return Record{Key: bindingKey(key), Value: encodeInt64(id)}
}
