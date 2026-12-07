package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/mvcc"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// TenantStorePrefixes returns every logical key prefix a tenant's databases'
// keys sit under in the node's shared system store: the namespace of each
// of its databases, ComposeNamespace(tenantID, db), begins with
// tenantID + "/". A barrier-isolated tenant's data lives there, and its
// tenant unit carries it, so the system unit leaves these prefixes out.
func TenantStorePrefixes(tenantID string) [][]byte {
	return DatabaseSelectionPrefixes(tenantID + "/")
}

// sharedStorePart is the database part of a barrier-isolated tenant's
// unit: the records of the node's system store whose logical key sits
// under the tenant's namespace prefixes. The store is the raw storage
// beneath the node's MVCC engine, so a record is captured and restored as
// stored (its MVCC encoding, its revision) and selected by the logical key
// mvcc.StoredSelectionKey reads from it. An import raises the engine's
// revision counter over the records it writes and has the running engine
// take the counter and the index definitions up, as a system database
// restore does.
type sharedStorePart struct {
	store     storage.Storage
	tenantID  string
	watermark *service.StandaloneStoreWatermark
	// written, when set, collects an undo entry (undoEntry) for every
	// record a committed WriteKeys put into the shared store, so
	// RevertImport can take a failed restore's records back out and put
	// back the lease-table records and floors it changed (#1777).
	written *[][]byte
	// catalog marks a prefix tenant's part: such a tenant has no home
	// store, so its databases' catalog records sit in the shared store
	// too (database.CatalogKey) and the part carries them with its data.
	catalog bool
}

// ownPrefixes is every logical key prefix the part carries.
func (p sharedStorePart) ownPrefixes() [][]byte {
	own := TenantStorePrefixes(p.tenantID)
	// The ownership records of the tenant's leases (namespaced_lease.go)
	// sit outside its namespaces but are its own: a restore carries them
	// with the leases they name (#1777).
	own = append(own, []byte(leaseOwnerKeyPrefix+p.tenantID+"/"))
	if p.catalog {
		own = append(own, PrefixTenantCatalogPrefix(p.tenantID))
	}
	return own
}

// PrefixTenantCatalogPrefix is the logical key prefix of a prefix tenant's
// database catalog records in the system store: with no home store, they
// belong to the tenant's unit, not the system unit.
func PrefixTenantCatalogPrefix(tenantID string) []byte {
	return []byte(database.CatalogKey(tenantID, ""))
}

// ScopeEmpty implements service.StandaloneShardEmpty: it reports whether
// the shared store holds no record whose logical key sits under the
// tenant's own prefixes. Stored keys encode their logical key (MVCC data,
// metadata and revision-index records), so the check maps each through
// mvcc.StoredSelectionKey rather than seeking to the literal prefix.
//
// A prefix tenant's part (catalog) is never empty this way: an existing
// prefix tenant holds no key for a strict unit, and a restore into it
// could carry another isolation's records under its prefix record.
func (p sharedStorePart) ScopeEmpty(ctx context.Context) (bool, error) {
	if p.catalog {
		return false, nil
	}
	held, err := p.holdsRecord(ctx)
	return !held, err
}

// holdsRecord reports whether the shared store holds a record whose
// logical key sits under the part's own prefixes (a prefix tenant's
// database catalog records among them when catalog is set).
func (p sharedStorePart) holdsRecord(ctx context.Context) (bool, error) {
	own := p.ownPrefixes()
	it := p.store.NewIterator(&storage.IteratorOptions{OnlyKeys: true})
	defer func() { _ = it.Close() }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if lease.IsTableKey(it.Key()) {
			continue
		}
		if key, sel := mvcc.StoredSelectionKey(it.Key()); sel && hasPrefix(key, own) {
			return true, nil
		}
	}
	return false, it.Error()
}

// RevertImport deletes every record this part's imports wrote into the
// shared store and has the running engine reload its index definitions, so
// a restore that fails after its shared-store records committed leaves none
// of them behind. The restore's emptiness check found none of those keys in
// the store, so deleting them restores the store as it was.
func (p sharedStorePart) RevertImport(context.Context) error {
	if p.written == nil || len(*p.written) == 0 {
		return nil
	}
	batch := p.store.Batch()
	defer func() { _ = batch.Close() }()
	// Newest first: a record two imports staged ends at the value it held
	// before the first.
	for i := len(*p.written) - 1; i >= 0; i-- {
		key, prior, held, err := parseUndoEntry((*p.written)[i])
		if err == nil {
			if held {
				err = batch.Set(key, prior)
			} else {
				err = batch.Delete(key)
			}
		}
		if err != nil {
			_ = batch.Rollback()
			return err
		}
	}
	if err := batch.Commit(); err != nil {
		return err
	}
	*p.written = nil
	if p.watermark != nil && p.watermark.Reload != nil {
		return p.watermark.Reload()
	}
	return nil
}

var errSharedStoreRecord = errors.New("shared store part: truncated record")

// ExportSnapshot returns every record of the tenant in the shared store.
func (p sharedStorePart) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return p.exportFrom(ctx, p.store)
}

func (p sharedStorePart) exportFrom(ctx context.Context, r storage.Reader) ([]byte, error) {
	kvs, err := p.readFrom(ctx, r, p.ownPrefixes())
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, kv := range kvs {
		putUvarintBytes(&buf, kv.Key)
		putUvarintBytes(&buf, kv.Value)
	}
	return buf.Bytes(), nil
}

// ImportSnapshot writes the records ExportSnapshot returned.
func (p sharedStorePart) ImportSnapshot(ctx context.Context, data []byte) error {
	var kvs []service.ShardKeyValue
	for len(data) > 0 {
		var k, v []byte
		var err error
		if k, data, err = takeUvarintBytes(data); err != nil {
			return err
		}
		if v, data, err = takeUvarintBytes(data); err != nil {
			return err
		}
		kvs = append(kvs, service.ShardKeyValue{Key: k, Value: v})
	}
	return p.WriteKeys(ctx, kvs)
}

// ReadPrefixes returns every record of the shared store whose logical key
// sits under one of prefixes, restricted to the tenant's own prefixes.
func (p sharedStorePart) ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]service.ShardKeyValue, error) {
	return p.readFrom(ctx, p.store, prefixes)
}

// PinExport takes the shared store's snapshot: inside a capture's write
// fence only that point is fixed, and the tenant's records are read from
// it once the fence is released (#1777). The shared store has no Raft
// snapshot of its own, so snapshot changes nothing.
func (p sharedStorePart) PinExport(_ context.Context, _ bool) (service.StandaloneShardPin, error) {
	sn, err := p.store.Snapshot()
	if err != nil {
		return nil, err
	}
	return &sharedStorePin{sharedStorePart: p, snap: sn}, nil
}

// sharedStorePin is a sharedStorePart pinned by PinExport: its export and
// reads see the shared store at the pin.
type sharedStorePin struct {
	sharedStorePart
	snap storage.Snapshot
}

// ExportSnapshot returns the tenant's records at the pin.
func (p *sharedStorePin) ExportSnapshot(ctx context.Context) ([]byte, error) {
	return p.exportFrom(ctx, p.snap)
}

// ReadPrefixes reads the tenant's records at the pin.
func (p *sharedStorePin) ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]service.ShardKeyValue, error) {
	return p.readFrom(ctx, p.snap, prefixes)
}

// Close releases the pinned snapshot.
func (p *sharedStorePin) Close() error { return p.snap.Close() }

func (p sharedStorePart) readFrom(ctx context.Context, r storage.Reader, prefixes [][]byte) ([]service.ShardKeyValue, error) {
	own := p.ownPrefixes()
	selects := func(key []byte) bool { return hasPrefix(key, own) && hasPrefix(key, prefixes) }
	it := r.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	var out []service.ShardKeyValue
	var table []lease.Record
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if lease.IsTableKey(it.Key()) {
			table = append(table, lease.Record{Key: bytes.Clone(it.Key()), Value: bytes.Clone(it.Value())})
			continue
		}
		key, sel := mvcc.StoredSelectionKey(it.Key())
		if !sel || !selects(key) {
			continue
		}
		out = append(out, service.ShardKeyValue{
			Key:   bytes.Clone(it.Key()),
			Value: bytes.Clone(it.Value()),
		})
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	// The node's lease table and compaction floors name no tenant: the
	// bindings of the tenant's selected keys and the leases they name, and
	// the floors covering its selected prefixes, travel with its records,
	// so a restore holds and expires those leases and refuses a read below
	// those floors as the source does.
	for _, rec := range lease.SelectRecords(table, selects) {
		out = append(out, service.ShardKeyValue{Key: rec.Key, Value: rec.Value})
	}
	if p.watermark != nil && p.watermark.Floors != nil {
		var covered [][]byte
		for _, sel := range prefixes {
			if hasPrefix(sel, own) {
				covered = append(covered, sel)
			}
		}
		emit := func(key, value []byte) {
			out = append(out, service.ShardKeyValue{Key: bytes.Clone(key), Value: bytes.Clone(value)})
		}
		if err := p.watermark.Floors(r, covered, emit); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// WriteKeys writes kvs into the shared store in one batch, refusing a
// record outside the tenant's prefixes, and raises the engine's revision
// counter over them. Lease-table records join the node's lease table under
// new ids (every record's lease reference follows its lease), and a
// compaction floor is staged never below the floor the node holds; the
// running engine takes both up on reload.
func (p sharedStorePart) WriteKeys(ctx context.Context, kvs []service.ShardKeyValue) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	own := p.ownPrefixes()
	outside := fmt.Errorf("shared store part of tenant %s: record outside the tenant's namespace", p.tenantID)
	batch := p.store.Batch()
	defer func() { _ = batch.Close() }()
	var table []lease.Record
	for _, kv := range kvs {
		if lease.IsTableKey(kv.Key) {
			table = append(table, lease.Record{Key: kv.Key, Value: kv.Value})
		}
	}
	// Only the bindings of the tenant's keys and the leases they name are
	// the tenant's to restore.
	selected := lease.SelectRecords(table, func(key []byte) bool { return hasPrefix(key, own) })
	if len(selected) != len(table) {
		_ = batch.Rollback()
		return outside
	}
	// The lease table and the floors are the node's, not the tenant's: a
	// revert puts back what they held before (staged), where it deletes
	// the tenant's own records (written).
	staged := &stagedRecords{Batch: batch, seen: make(map[string]bool)}
	// A lease's ownership record names the lease's id, which the restore
	// changes: its binding is staged under the new name below.
	var owners, stage []lease.Record
	for _, rec := range selected {
		if bound, ok := lease.BoundKey(rec.Key); ok {
			if _, _, owner := leaseOwnerID(bound); owner {
				owners = append(owners, rec)
				continue
			}
		}
		stage = append(stage, rec)
	}
	remap, err := lease.StageSelectedIDs(p.store, staged, stage)
	if err != nil {
		_ = batch.Rollback()
		return err
	}
	rebind := lease.Rebind(remap)
	for _, rec := range owners {
		bound, _ := lease.BoundKey(rec.Key)
		ns, old, _ := leaseOwnerID(bound)
		nid := rebind(old)
		if nid == 0 {
			_ = batch.Rollback()
			return fmt.Errorf("shared store part of tenant %s: lease ownership record %q names a lease the restore does not hold", p.tenantID, bound)
		}
		b := lease.BindingRecord([]byte(leaseOwnerKeyPrefix+ns+strconv.FormatInt(nid, 10)), nid)
		if err := staged.Set(b.Key, b.Value); err != nil {
			_ = batch.Rollback()
			return err
		}
	}
	var highest int64
	var written [][]byte
	for _, kv := range kvs {
		if lease.IsTableKey(kv.Key) {
			continue
		}
		if prefix, ok := floorPrefix(kv.Key); ok {
			if !hasPrefix(prefix, own) || p.watermark == nil || p.watermark.StageFloor == nil {
				_ = batch.Rollback()
				return outside
			}
			if _, err := p.watermark.StageFloor(p.store, staged, kv.Key, kv.Value); err != nil {
				_ = batch.Rollback()
				return err
			}
			continue
		}
		key, sel := mvcc.StoredSelectionKey(kv.Key)
		if !sel || !hasPrefix(key, own) {
			_ = batch.Rollback()
			return outside
		}
		if p.watermark != nil && p.watermark.Of != nil {
			if rev, ok := p.watermark.Of(kv.Key, kv.Value); ok && rev > highest {
				highest = rev
			}
		}
		stored := kv.Key
		renamed, owner, live, err := renameLeaseOwner(kv.Key, rebind)
		if err != nil {
			_ = batch.Rollback()
			return err
		}
		if owner {
			if !live {
				continue
			}
			stored = renamed
		}
		val, err := mvcc.RebindStoredLease(stored, kv.Value, rebind)
		if err != nil {
			_ = batch.Rollback()
			return err
		}
		if err := batch.Set(stored, val); err != nil {
			_ = batch.Rollback()
			return err
		}
		written = append(written, undoEntry(stored, nil, false))
	}
	// The prior values are read before the commit: the store still holds
	// them, the batch does not show through.
	// Get returns nil, nil for a missing key, so whether the key was held
	// comes from Exists: a staged key that held nothing is deleted again.
	for _, key := range staged.keys {
		held, err := p.store.Exists(key)
		var prior []byte
		if err == nil && held {
			prior, err = p.store.Get(key)
		}
		if err != nil {
			_ = batch.Rollback()
			return err
		}
		written = append(written, undoEntry(key, prior, held))
	}
	if p.watermark != nil && p.watermark.Stage != nil {
		if err := p.watermark.Stage(p.store, batch, highest); err != nil {
			_ = batch.Rollback()
			return err
		}
	}
	if err := batch.Commit(); err != nil {
		return err
	}
	if p.written != nil {
		*p.written = append(*p.written, written...)
	}
	if p.watermark != nil && p.watermark.Reload != nil {
		return p.watermark.Reload()
	}
	return nil
}

// stagedRecords is the import batch as the lease table and floor stagers
// see it: it records each key they set or delete, so the import can keep
// the value the key held before.
type stagedRecords struct {
	storage.Batch
	seen map[string]bool
	keys [][]byte
}

func (s *stagedRecords) note(key []byte) {
	if !s.seen[string(key)] {
		s.seen[string(key)] = true
		s.keys = append(s.keys, append([]byte(nil), key...))
	}
}

func (s *stagedRecords) Set(key, value []byte) error {
	s.note(key)
	return s.Batch.Set(key, value)
}

func (s *stagedRecords) Delete(key []byte) error {
	s.note(key)
	return s.Batch.Delete(key)
}

// DeleteRange is refused: a range's prior records cannot be kept.
func (s *stagedRecords) DeleteRange(start, end []byte) error {
	return fmt.Errorf("shared store part: a range delete while staging leases or floors cannot be reverted")
}

// undoEntry encodes how RevertImport takes back one imported record: a
// held prior value is set back, a key that held none is deleted.
func undoEntry(key, prior []byte, held bool) []byte {
	var buf bytes.Buffer
	if held {
		buf.WriteByte(1)
	} else {
		buf.WriteByte(0)
	}
	putUvarintBytes(&buf, key)
	if held {
		buf.Write(prior)
	}
	return buf.Bytes()
}

func parseUndoEntry(entry []byte) (key, prior []byte, held bool, err error) {
	if len(entry) == 0 || entry[0] > 1 {
		return nil, nil, false, fmt.Errorf("shared store part: malformed undo entry")
	}
	key, rest, err := takeUvarintBytes(entry[1:])
	if err != nil {
		return nil, nil, false, err
	}
	return key, rest, entry[0] == 1, nil
}

// leaseOwnerID parses a lease ownership record's logical key
// (namespacedLeaseService.ownerKey): the namespace that owns the lease and
// the lease's id.
func leaseOwnerID(key []byte) (ns string, id int64, ok bool) {
	if !bytes.HasPrefix(key, []byte(leaseOwnerKeyPrefix)) {
		return "", 0, false
	}
	rest := string(key[len(leaseOwnerKeyPrefix):])
	i := strings.LastIndexByte(rest, '/')
	if i < 0 {
		return "", 0, false
	}
	id, err := strconv.ParseInt(rest[i+1:], 10, 64)
	if err != nil || id <= 0 {
		return "", 0, false
	}
	return rest[:i+1], id, true
}

// renameLeaseOwner returns a stored record of a lease ownership record
// under the name its lease's new id gives it: the record's key names the
// lease id, which a restore changes. owner reports whether the record is an
// ownership record at all; live is false for one whose lease the restore
// does not bring (an earlier revision of a revoked lease's record), which
// the restore leaves out, since under its old name it could overwrite a
// record of the target's own lease of that id.
func renameLeaseOwner(stored []byte, rebind func(old int64) int64) (renamed []byte, owner, live bool, err error) {
	key, sel := mvcc.StoredSelectionKey(stored)
	if !sel {
		return nil, false, false, nil
	}
	ns, old, ok := leaseOwnerID(key)
	if !ok {
		return nil, false, false, nil
	}
	nid := rebind(old)
	if nid == 0 {
		return nil, true, false, nil
	}
	name := []byte(leaseOwnerKeyPrefix + ns + strconv.FormatInt(nid, 10))
	switch stored[0] {
	case mvcc.EncodeMetaKey(nil)[0]:
		return mvcc.EncodeMetaKey(name), true, true, nil
	case mvcc.EncodeDataKey(nil, 0)[0]:
		_, rev, err := mvcc.DecodeDataKey(stored)
		if err != nil {
			return nil, true, false, err
		}
		return mvcc.EncodeDataKey(name, rev), true, true, nil
	case mvcc.EncodeRevIndexKey(0, nil)[0]:
		rev, _, err := mvcc.DecodeRevIndexKey(stored)
		if err != nil {
			return nil, true, false, err
		}
		return mvcc.EncodeRevIndexKey(rev, name), true, true, nil
	}
	return nil, true, false, fmt.Errorf("shared store part: lease ownership record %q has an unknown stored kind", key)
}

// FloorPrefix implements service.StandaloneShardFloors.
func (p sharedStorePart) FloorPrefix(stored []byte) ([]byte, bool) {
	return floorPrefix(stored)
}

// SelectionKey implements service.StandaloneShardKeys.
func (p sharedStorePart) SelectionKey(stored []byte) ([]byte, bool) {
	return mvcc.StoredSelectionKey(stored)
}

// RenamesLeaseOwners implements service.StandaloneShardLeaseOwners:
// WriteKeys gives each lease ownership record its lease's new id.
func (p sharedStorePart) RenamesLeaseOwners() bool { return true }

func hasPrefix(key []byte, prefixes [][]byte) bool {
	for _, p := range prefixes {
		if bytes.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func putUvarintBytes(buf *bytes.Buffer, b []byte) {
	var n [binary.MaxVarintLen64]byte
	buf.Write(n[:binary.PutUvarint(n[:], uint64(len(b)))])
	buf.Write(b)
}

func takeUvarintBytes(data []byte) ([]byte, []byte, error) {
	n, w := binary.Uvarint(data)
	if w <= 0 || uint64(len(data)-w) < n {
		return nil, nil, errSharedStoreRecord
	}
	return data[w : w+int(n)], data[w+int(n):], nil
}
