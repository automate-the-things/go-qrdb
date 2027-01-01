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

package service

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"

	"github.com/jeremyhahn/go-qrdb/pkg/storage"
)

// BackupRunMode is the run mode a backup was taken in. A backup of one mode
// is never restored on a node of the other: there is no conversion between
// the two.
type BackupRunMode string

const (
	// BackupRunModeRaft is a backup of a raft node's shards.
	BackupRunModeRaft BackupRunMode = "raft"
	// BackupRunModeStandalone is a backup of a standalone node's units.
	BackupRunModeStandalone BackupRunMode = "standalone"
)

// BackupUnitKind names what a standalone backup unit holds.
type BackupUnitKind string

const (
	// BackupUnitSystem is the node's local storage: every system database
	// as a namespace over the one engine set.
	BackupUnitSystem BackupUnitKind = "system"
	// BackupUnitTenant is one isolated tenant's store: its home, its
	// verifiable logs and its databases.
	BackupUnitTenant BackupUnitKind = "tenant"

	// backupUnitAudit is the kind of the audit trail prefix. It is not an
	// addressable unit: no provider lists it, and only a full restore
	// imports it.
	backupUnitAudit BackupUnitKind = "audit"
)

// BackupUnit addresses one unit of a standalone backup by name: the system
// store, or one tenant's store. Databases lists the database names the unit
// holds (or, in a selective request, the ones selected).
type BackupUnit struct {
	Kind      BackupUnitKind
	TenantID  string
	Databases []string
	// SharedStore marks a tenant unit whose databases live in the node's
	// shared system store under the tenant's namespace prefixes (a
	// barrier-isolated tenant) rather than on a tenant host of its own (a
	// volume-isolated tenant), so a restore that creates the tenant imports
	// the unit's database part where it was captured from.
	SharedStore bool
	// Record is the tenant's catalog record as the unit's authenticated
	// data carries it. A restore sets it before the target's units are
	// listed, so a tenant the restore provisions takes the posture its
	// record names (who may unseal its barrier), not a default.
	Record []byte
	// Keyring is the tenant barrier's sealed root-key blob: set only for a
	// self-managed tenant, still sealed under the tenant's own key. A
	// restore onto a node holding no barrier for the tenant registers the
	// barrier and imports it, sealed.
	Keyring []byte
}

// Name is the unit's stable name: "system" or "tenant/<id>".
func (u BackupUnit) Name() string {
	if u.Kind == BackupUnitTenant {
		return string(BackupUnitTenant) + "/" + u.TenantID
	}
	return string(u.Kind)
}

// BackupFence pauses every write on the node for as long as the returned
// release is not called. A capture holds it only while it opens one snapshot
// per unit and records the audit trail offset.
type BackupFence interface {
	Acquire(ctx context.Context) (release func(), err error)
}

// BackupFenceFunc adapts a function to BackupFence.
type BackupFenceFunc func(ctx context.Context) (func(), error)

// Acquire calls f.
func (f BackupFenceFunc) Acquire(ctx context.Context) (func(), error) { return f(ctx) }

// StandaloneUnitSource is one unit's store as the node reads it: through the
// unit's barrier, so the records are plaintext. Physical barrier ciphertext
// is never captured, since a fresh node could not decrypt it.
type StandaloneUnitSource struct {
	Unit BackupUnit
	// Store is the unit's key-value part: the system store for the system
	// unit, an isolated tenant's home store (its barrier backend) for a
	// tenant unit.
	Store storage.Storage
	// DatabasePrefix returns every key prefix a database's keys sit under
	// inside Store. It is required only for a request that names Databases,
	// and gives at least one prefix, none of them empty, for each of them.
	DatabasePrefix func(database string) [][]byte
	// Exclude lists the key prefixes inside Store that another unit
	// carries: the databases of barrier-isolated tenants share the system
	// store under their namespace prefixes, and their tenant's unit holds
	// them. The unit captures no record under one. No prefix is empty.
	Exclude [][]byte
}

// StandaloneUnitCapture is one unit's logical dump.
type StandaloneUnitCapture struct {
	Unit BackupUnit
	// Listed is the unit's databases at the capture's cut.
	Listed []string
	Data   []byte
}

// StandaloneCapture is one consistent point across every captured unit.
type StandaloneCapture struct {
	Units []StandaloneUnitCapture
	// Audit is the audit trail file up to AuditOffset, the byte offset of
	// the fence point.
	Audit       []byte
	AuditOffset int64
}

// StandaloneUnitProvider is the standalone counterpart of
// ShardSnapshotProvider: it addresses a node's units by name.
type StandaloneUnitProvider interface {
	// Units lists every unit the node holds, system first, tenants sorted.
	Units(ctx context.Context) ([]BackupUnit, error)
}

// LocalUnitProvider is the StandaloneUnitProvider of a standalone node.
type LocalUnitProvider struct {
	fence BackupFence
	// sources lists the node's units; with create set it also creates
	// (under the target's own barrier) a tenant unit that does not exist.
	sources   func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error)
	auditPath string
	// serial keeps a capture and a restore of the node's units apart, so a
	// capture never sees a unit half restored: a restore's own writes do
	// not pass the write fence.
	serial *sync.Mutex
}

var _ StandaloneUnitProvider = (*LocalUnitProvider)(nil)

// NewLocalUnitProvider builds the provider over a node-wide write fence, the
// node's unit sources and the audit trail file path (empty when the node has
// no trail).
func NewLocalUnitProvider(fence BackupFence, sources func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error), auditPath string) *LocalUnitProvider {
	return &LocalUnitProvider{fence: fence, sources: sources, auditPath: auditPath, serial: &sync.Mutex{}}
}

// WithSerial makes the provider share serial with every other provider
// built over the same node's units, so capture and restore through any of
// them never interleave. It is called before the provider is used, and
// returns p.
func (p *LocalUnitProvider) WithSerial(serial *sync.Mutex) *LocalUnitProvider {
	p.serial = serial
	return p
}

// Units lists the node's units.
func (p *LocalUnitProvider) Units(ctx context.Context) ([]BackupUnit, error) {
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units: %w", err)
	}
	units := make([]BackupUnit, 0, len(srcs))
	for _, src := range srcs {
		units = append(units, src.Unit)
	}
	sortUnits(units)
	return units, nil
}

// unitPrefixes returns the key prefixes a unit's scope covers, in key order
// and none under another, so a scan of them meets each key once: every key
// when no database is selected. A selected database whose prefixes are not
// known, or cover the whole store, is refused: its records would be left out
// without a word, or every other database's taken with them.
func unitPrefixes(src StandaloneUnitSource) ([][]byte, error) {
	if len(src.Unit.Databases) == 0 {
		return [][]byte{nil}, nil
	}
	if src.DatabasePrefix == nil {
		return nil, fmt.Errorf("unit %s: it has no key prefixes to select databases by", src.Unit.Name())
	}
	var all [][]byte
	for _, db := range src.Unit.Databases {
		prefixes := src.DatabasePrefix(db)
		if len(prefixes) == 0 {
			return nil, fmt.Errorf("unit %s: database %q has no key prefix", src.Unit.Name(), db)
		}
		for _, prefix := range prefixes {
			if len(prefix) == 0 {
				return nil, fmt.Errorf("unit %s: database %q has an empty key prefix", src.Unit.Name(), db)
			}
			all = append(all, prefix)
		}
	}
	slices.SortFunc(all, bytes.Compare)
	// A prefix sorts directly before every prefix under it.
	kept := all[:1]
	for _, prefix := range all[1:] {
		if !bytes.HasPrefix(prefix, kept[len(kept)-1]) {
			kept = append(kept, prefix)
		}
	}
	return kept, nil
}

// prefixUpper is the exclusive end of the range of keys under prefix, nil
// when that range has none.
func prefixUpper(prefix []byte) []byte { return storage.PrefixEnd(prefix) }

// dumpUnit encodes every record of the unit's scope as length-prefixed
// key/value pairs, in key order. It leaves out the records another unit
// carries (Exclude).
func dumpUnit(ctx context.Context, r storage.Reader, src StandaloneUnitSource) ([]byte, error) {
	for _, prefix := range src.Exclude {
		if len(prefix) == 0 {
			return nil, fmt.Errorf("unit %s: an empty excluded key prefix leaves out every record", src.Unit.Name())
		}
	}
	prefixes, err := unitPrefixes(src)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	for _, prefix := range prefixes {
		if err := dumpPrefix(ctx, &buf, r, prefix, src.Exclude); err != nil {
			return nil, fmt.Errorf("unit %s: dump its records: %w", src.Unit.Name(), err)
		}
	}
	return buf.Bytes(), nil
}

// dumpPrefix appends to buf the records under prefix that are under none of
// exclude.
func dumpPrefix(ctx context.Context, buf *bytes.Buffer, r storage.Reader, prefix []byte, exclude [][]byte) (err error) {
	it := r.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpper(prefix)})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if hasAnyKeyPrefix(it.Key(), exclude) {
			continue
		}
		writeUvarintBytes(buf, it.Key())
		writeUvarintBytes(buf, it.Value())
	}
	return it.Error()
}

// encodeUnitParts frames a unit's four parts: its store dump, its shard
// snapshot stream, its catalog record, then its vector namespaces. Any may
// be empty.
func encodeUnitParts(storePart, shardPart, catalogPart, vectorPart []byte) []byte {
	var buf bytes.Buffer
	for _, part := range [][]byte{storePart, shardPart, catalogPart, vectorPart} {
		writeUvarintBytes(&buf, part)
	}
	return buf.Bytes()
}

// decodeUnitParts splits what encodeUnitParts framed.
func decodeUnitParts(data []byte) (storePart, shardPart, catalogPart, vectorPart []byte, err error) {
	r := bytes.NewReader(data)
	for _, part := range []struct {
		name string
		into *[]byte
	}{{"store", &storePart}, {"shard", &shardPart}, {"catalog", &catalogPart}, {"vector", &vectorPart}} {
		if *part.into, err = readUvarintBytes(r); err != nil {
			return nil, nil, nil, nil, fmt.Errorf("read the unit's %s part: %w", part.name, err)
		}
	}
	if r.Len() != 0 {
		return nil, nil, nil, nil, errors.New("trailing bytes after the unit's parts")
	}
	return storePart, shardPart, catalogPart, vectorPart, nil
}

// hasAnyKeyPrefix reports whether key is under one of prefixes.
func hasAnyKeyPrefix(key []byte, prefixes [][]byte) bool {
	return slices.ContainsFunc(prefixes, func(p []byte) bool { return bytes.HasPrefix(key, p) })
}

// writeUvarintBytes appends b behind its length.
func writeUvarintBytes(buf *bytes.Buffer, b []byte) {
	var n [binary.MaxVarintLen64]byte
	buf.Write(n[:binary.PutUvarint(n[:], uint64(len(b)))])
	buf.Write(b)
}

// readUvarintBytes reads what writeUvarintBytes appended. A length past the
// end of the data is refused before anything is allocated for it.
func readUvarintBytes(r *bytes.Reader) ([]byte, error) {
	n, err := binary.ReadUvarint(r)
	if err != nil {
		return nil, err
	}
	if n > uint64(r.Len()) {
		return nil, io.ErrUnexpectedEOF
	}
	out := make([]byte, n)
	_, err = io.ReadFull(r, out)
	return out, err
}

// sortUnits orders units system first, then tenants by ID, then the audit
// trail.
func sortUnits(units []BackupUnit) {
	rank := func(u BackupUnit) int {
		return slices.Index([]BackupUnitKind{BackupUnitSystem, BackupUnitTenant, backupUnitAudit}, u.Kind)
	}
	slices.SortStableFunc(units, func(a, b BackupUnit) int {
		return cmp.Or(cmp.Compare(rank(a), rank(b)), cmp.Compare(a.TenantID, b.TenantID))
	})
}
