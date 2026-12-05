package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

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
	// written, when set, collects the keys every committed WriteKeys put
	// into the shared store, so RevertImport can take a failed restore's
	// records back out (#1777).
	written *[][]byte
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
	for _, k := range *p.written {
		if err := batch.Delete(k); err != nil {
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
	kvs, err := p.readFrom(ctx, r, TenantStorePrefixes(p.tenantID))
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
	own := TenantStorePrefixes(p.tenantID)
	it := r.NewIterator(&storage.IteratorOptions{})
	defer func() { _ = it.Close() }()
	var out []service.ShardKeyValue
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key, sel := mvcc.StoredSelectionKey(it.Key())
		if !sel || !hasPrefix(key, own) || !hasPrefix(key, prefixes) {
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
	return out, nil
}

// WriteKeys writes kvs into the shared store in one batch, refusing a
// record outside the tenant's prefixes, and raises the engine's revision
// counter over them.
func (p sharedStorePart) WriteKeys(ctx context.Context, kvs []service.ShardKeyValue) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	own := TenantStorePrefixes(p.tenantID)
	batch := p.store.Batch()
	defer func() { _ = batch.Close() }()
	var highest int64
	for _, kv := range kvs {
		key, sel := mvcc.StoredSelectionKey(kv.Key)
		if !sel || !hasPrefix(key, own) {
			_ = batch.Rollback()
			return fmt.Errorf("shared store part of tenant %s: record outside the tenant's namespace", p.tenantID)
		}
		if p.watermark != nil && p.watermark.Of != nil {
			if rev, ok := p.watermark.Of(kv.Key, kv.Value); ok && rev > highest {
				highest = rev
			}
		}
		if err := batch.Set(kv.Key, kv.Value); err != nil {
			_ = batch.Rollback()
			return err
		}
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
		for _, kv := range kvs {
			*p.written = append(*p.written, append([]byte(nil), kv.Key...))
		}
	}
	if p.watermark != nil && p.watermark.Reload != nil {
		return p.watermark.Reload()
	}
	return nil
}

// SelectionKey implements service.StandaloneShardKeys.
func (p sharedStorePart) SelectionKey(stored []byte) ([]byte, bool) {
	return mvcc.StoredSelectionKey(stored)
}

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
