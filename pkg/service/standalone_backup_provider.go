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
	"crypto/cipher"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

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
	// holds is what the unit's data has for the target, set by a restore that
	// has read it, so that a target it does not fit is refused.
	holds *unitHoldings
}

// unitHoldings tells which parts a unit's data has.
type unitHoldings struct {
	store, shard, record bool
	// byKey tells that the shard part holds selected databases' keys, and no
	// snapshot.
	byKey bool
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
// per unit and the files of the audit trail.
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
	// tenant unit. It is nil only for a unit that is all in Shard.
	Store storage.Storage
	// DatabasePrefix returns every key prefix a database's keys sit under
	// inside Store and Shard. It is required only for a request that names
	// Databases, and for a Shard whose databases are to be captured by key
	// (StandaloneShardDatabases). It gives at least one prefix, none of them
	// empty, for each database of the unit.
	DatabasePrefix func(database string) [][]byte
	// Dedicated lists the databases of Unit served from a dedicated local
	// store of their own, not from Store or Shard. No part carries them, so a
	// capture or a restore that covers one is refused with
	// *BackupDedicatedStoreError.
	Dedicated []string
	// Exclude lists the key prefixes inside Store that another unit
	// carries: the databases of barrier-isolated tenants share the system
	// store under their namespace prefixes, and their tenant's unit holds
	// them. The unit captures no record under one. No prefix is empty.
	Exclude [][]byte
	// Shard, when set, is the unit's second part: an isolated tenant's
	// databases live on that tenant's own in-process Raft host, and are
	// captured through its snapshot export, or by key for a selection of them
	// (StandaloneShardDatabases).
	Shard StandaloneShardUnit
	// Catalog, when set, is where a tenant unit's catalog record is kept.
	Catalog StandaloneUnitCatalog
	// Created marks a tenant this sources call created for the restore that
	// asked for it. Only such a tenant is removed when that restore fails.
	Created bool
	// Discard, set with Created, removes the created tenant with all it
	// holds, beside its catalog record. A failed restore calls it once the
	// write fence is released, with a context the request's cancellation does
	// not reach. It checks no permission: the caller must have authorised the
	// restore it takes back.
	Discard func(ctx context.Context) error
}

// StandaloneUnitCatalog holds a tenant unit's catalog record, which is what
// makes it a tenant of the node. It checks no permission: the caller must
// authorise access to the unit.
type StandaloneUnitCatalog interface {
	// ReadRecord returns the tenant's record, nil when the catalog holds none.
	// A capture calls it inside its write fence.
	ReadRecord(ctx context.Context) ([]byte, error)
	// RestoreRecord writes the record of a tenant the node held before the
	// restore. It keeps a record the catalog already holds.
	RestoreRecord(ctx context.Context, record []byte) error
}

// StandaloneUnitCatalogCreator is a catalog that can take the record of a
// tenant the restore created. CreateRecord returns ErrUnitRecordHeld, and
// changes nothing, when the catalog already holds another record under the
// tenant's ID: another create won the ID, and the restored data is not that
// tenant's. It checks no permission: the caller must authorise access to the
// unit.
type StandaloneUnitCatalogCreator interface {
	CreateRecord(ctx context.Context, record []byte) error
}

// ErrUnitRecordHeld reports that the catalog holds another record for the
// unit.
var ErrUnitRecordHeld = errors.New("the catalog holds another record for the unit")

// StandaloneUnitCatalogRemover is a catalog that can take back the record of a
// tenant the restore created. A restore calls RemoveRecord when CreateRecord
// failed and its record is in the catalog all the same. It checks no
// permission: the caller must have authorised the restore it takes back.
type StandaloneUnitCatalogRemover interface {
	RemoveRecord(ctx context.Context) error
}

// StandaloneShardUnit is a unit part held on a tenant host's shard. The
// export is taken inside the capture's write fence, or pinned there and
// streamed after it (StandaloneShardPinner). The import writes through the
// target tenant's state machine, so the data lands under the target's own
// barrier. Neither checks a permission: the caller must authorise access to
// the unit.
type StandaloneShardUnit interface {
	// ExportSnapshot returns the shard's snapshot stream, never an empty one.
	ExportSnapshot(ctx context.Context) ([]byte, error)
	// ImportSnapshot loads a snapshot stream into the shard, all of it or
	// nothing. A shard that can be left with a part of a failed import
	// implements StandaloneShardRevert.
	ImportSnapshot(ctx context.Context, data []byte) error
}

// StandaloneShardRevert is a shard part that can take an import back.
// RevertImport deletes the records the last ImportSnapshot or WriteKeys
// (StandaloneShardDatabaseWriter) wrote, one that failed included, and no
// other: a key another write has replaced since stays.
// A restore calls it when it fails, with a
// context the request's cancellation does not reach. It checks no permission:
// the caller must have authorised the restore it takes back.
type StandaloneShardRevert interface {
	RevertImport(ctx context.Context) error
}

// StandaloneShardEmpty is a shard part that can tell whether it holds a record
// of the tenant's, apart from those the shard keeps for itself. A restore onto
// a shard that cannot tell is refused as one that is not empty. It checks no
// permission: the caller must authorise access to the unit, since the answer
// tells whether it holds data.
type StandaloneShardEmpty interface {
	ScopeEmpty(ctx context.Context) (bool, error)
}

// StandaloneShardPinner is a shard part whose capture can be pinned.
// PinExport, called inside the capture's write fence, fixes the shard's
// state at that point: its records pinned and, when snapshot is set, its
// snapshot prepared. The pin it returns reads only that state, and gives
// databases by key (StandaloneShardDatabases) when the shard does. The
// capture releases the fence once every unit is pinned and streams the
// export after, so writes proceed meanwhile and none of them joins the
// backup.
type StandaloneShardPinner interface {
	PinExport(ctx context.Context, snapshot bool) (StandaloneShardPin, error)
}

// StandaloneShardPin is a shard part pinned at a capture's point. Close
// releases what the pin holds.
type StandaloneShardPin interface {
	StandaloneShardUnit
	Close() error
}

// StandaloneShardDatabases is a shard part whose databases can be read by
// key, beside its snapshot, which cannot be taken apart. It checks no
// permission: the caller must authorise access to the databases.
type StandaloneShardDatabases interface {
	// ReadPrefixes returns every key under any of prefixes, with its value.
	ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]ShardKeyValue, error)
}

// StandaloneShardDatabaseWriter is a shard part a restore can also write
// selected databases into. It checks no permission: the caller must authorise
// access to the databases.
type StandaloneShardDatabaseWriter interface {
	StandaloneShardDatabases
	// WriteKeys writes kvs through the shard's state machine, all of them or
	// nothing. A shard that can be left with a part of a failed write
	// implements StandaloneShardRevert.
	WriteKeys(ctx context.Context, kvs []ShardKeyValue) error
}

// ShardKeyValue is one key of a shard's keyspace and its value.
type ShardKeyValue struct {
	Key   []byte
	Value []byte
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
	// Audit is the audit trail at the fence point: every rotated file the
	// node still keeps, whole, then the active file up to AuditOffset, each
	// framed with its name (decodeTrail splits them). It is empty when the
	// node has no trail or nothing was written to it.
	Audit []byte
	// AuditOffset is the size of the active trail file at the fence point.
	AuditOffset int64
}

// StandaloneUnitProvider is the standalone counterpart of
// ShardSnapshotProvider: it addresses a node's units by name.
type StandaloneUnitProvider interface {
	// Units lists every unit the node holds, system first, tenants sorted.
	Units(ctx context.Context) ([]BackupUnit, error)
	// Capture takes one consistent point across the named units, or across
	// every unit the node holds when units is nil. A unit that names Databases
	// is captured with those only. A unit or database the node does not hold is
	// refused with *BackupUnitNotFoundError, and a database in a dedicated
	// store with *BackupDedicatedStoreError. The capture holds the
	// units' records as plaintext and checks no permission: the caller must
	// authorise access to every unit it names, and to all of the node's
	// units when it names none.
	Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error)
	// RestoreUnit imports data, one unit as Capture encoded it, into the
	// node's unit of the same name, all of it or nothing. A target that
	// holds a record is refused with *RestoreTargetNotEmptyError. A unit that
	// names Databases gets the records of those only, and only they must be
	// empty; the caller has checked that data was captured with them. It checks
	// no permission: the caller must authorise access to the unit, and must
	// have authenticated data.
	RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) error
	// RestoreAudit writes data, the audit trail as Capture read it, as the
	// node's trail, before the node opens it. A trail that holds a byte or a
	// rotated file is refused with
	// *RestoreTargetNotEmptyError, also when data is empty. It checks no
	// permission: the caller must authorise a restore of the node's trail,
	// and must have authenticated data.
	RestoreAudit(ctx context.Context, data []byte) error
	// CheckRestoreTargets refuses units, and with audit set the audit trail,
	// whose restore the node would refuse for what it holds now, so a restore
	// of several units learns it before the first import. RestoreUnit and
	// RestoreAudit check their target again. It checks no permission: the
	// caller must authorise access to every unit, since the answer tells
	// whether a unit holds data.
	CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error
}

// LocalUnitProvider is the StandaloneUnitProvider of a standalone node.
type LocalUnitProvider struct {
	fence BackupFence
	// sources lists the node's units; with create set it also creates
	// (under the target's own barrier) a tenant unit that does not exist,
	// and marks it Created. A call that fails leaves no tenant it created.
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

// captureMembershipAttempts bounds how often a whole-node capture is taken
// again because the node's units changed before its fence.
const captureMembershipAttempts = 3

// errUnitsChanged reports a whole-node capture whose units changed between
// their listing and the fence.
var errUnitsChanged = errors.New("the node's units kept changing during the capture")

// Capture opens one snapshot per unit and every file of the audit trail
// inside one fence, pins each unit's shard part there, releases the fence and
// reads them outside it. A shard that cannot be pinned is exported inside it.
// It checks no permission: the caller must authorise access to every unit
// it names, and to all of the node's units when units is nil.
func (p *LocalUnitProvider) Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	// A whole-node capture's membership is the node's units at the cut: a
	// tenant or database created (or removed) between the listing and the
	// fence changes it, and the capture is taken again.
	for range captureMembershipAttempts {
		out, err := p.capture(ctx, units)
		if !errors.Is(err, errUnitsChanged) {
			return out, err
		}
	}
	return nil, &BackupCreateError{Err: errUnitsChanged}
}

// membership is the names and listed databases of srcs, whatever order the
// node lists either in.
func membership(srcs []StandaloneUnitSource) []string {
	out := make([]string, 0, len(srcs))
	for _, src := range srcs {
		dbs := slices.Sorted(slices.Values(src.Unit.Databases))
		out = append(out, src.Unit.Name()+"\x00"+strings.Join(dbs, "\x00"))
	}
	slices.Sort(out)
	return out
}

// capture is one attempt of Capture. It returns errUnitsChanged, and
// captures nothing, when units is nil and the node's units changed before
// the fence. The caller must authorise access to the units.
func (p *LocalUnitProvider) capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error) {
	cut, err := p.cut(ctx, units)
	if err != nil {
		return nil, err
	}
	out, err := cut.read(ctx)
	if err := errors.Join(err, cut.close()); err != nil {
		return nil, err
	}
	return out, nil
}

// captureCut is the consistent point of a capture: what was opened under
// the fence and is read once the fence is released.
type captureCut struct {
	units []cutUnit
	// trail is the audit trail's files, the rotated ones first and the
	// active one last, nil when the node has none. offset is the active
	// file's size at the cut.
	trail  []trailFile
	offset int64
}

// cutUnit is one unit at the cut. src.Unit.Databases is the selection, and
// listed every database the unit holds.
type cutUnit struct {
	src    StandaloneUnitSource
	listed []string
	// snap is the unit's store, nil when it has none.
	snap storage.Snapshot
	// pin is the unit's shard, read once the fence is released, and
	// shardPart the shard part of a unit whose shard cannot be pinned.
	pin       StandaloneShardPin
	shardPart []byte
	// record is the unit's catalog record, nil when it has none.
	record []byte
}

// cut opens a snapshot of every captured unit, pins its shard and opens the
// audit trail while it holds the fence, and releases the fence on every
// return.
func (p *LocalUnitProvider) cut(ctx context.Context, units []BackupUnit) (_ *captureCut, err error) {
	// serial is taken before the units are listed: a restore holds it until
	// its unit is complete, so a capture never lists a unit half restored.
	p.serial.Lock()
	defer p.serial.Unlock()
	before, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units: %w", err)
	}
	// A request the node cannot serve is refused before it pauses writes.
	if _, err := cutUnits(before, units); err != nil {
		return nil, err
	}

	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquire the backup's write fence: %w", err)
	}
	defer release()
	// The fence holds every write that creates or removes a tenant or a
	// database, so the sources listed now are the ones at the cut. Those of
	// the first listing may be stale: a store replaced since, or a tenant
	// created since whose records the system unit would not yet exclude.
	atCut, err := p.sources(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("list the node's backup units at the cut: %w", err)
	}
	if units == nil && !slices.Equal(membership(atCut), membership(before)) {
		return nil, errUnitsChanged
	}
	c := &captureCut{}
	defer func() {
		if err != nil {
			err = errors.Join(err, c.close())
		}
	}()
	if c.units, err = cutUnits(atCut, units); err != nil {
		return nil, err
	}
	for i := range c.units {
		u := &c.units[i]
		if err := u.cutRecord(ctx); err != nil {
			return nil, fmt.Errorf("unit %s: %w", u.src.Unit.Name(), err)
		}
		if err := u.cutShard(ctx); err != nil {
			return nil, fmt.Errorf("unit %s: %w", u.src.Unit.Name(), err)
		}
		if u.src.Store == nil {
			continue
		}
		snap, err := u.src.Store.Snapshot()
		if err != nil {
			return nil, fmt.Errorf("unit %s: open its snapshot: %w", u.src.Unit.Name(), err)
		}
		u.snap = snap
	}
	if c.trail, err = openTrail(ctx, p.auditPath); err != nil {
		return nil, err
	}
	if n := len(c.trail); n > 0 {
		c.offset = c.trail[n-1].size
	}
	return c, nil
}

// cutRecord reads the unit's catalog record inside the fence, which holds every
// write that changes it, so the record is the one its data was written under.
func (u *cutUnit) cutRecord(ctx context.Context) error {
	if u.src.Catalog == nil {
		return nil
	}
	if u.src.Unit.Kind != BackupUnitTenant {
		return errors.New("only a tenant has a catalog record")
	}
	record, err := u.src.Catalog.ReadRecord(ctx)
	if err != nil {
		return fmt.Errorf("read its catalog record: %w", err)
	}
	u.record = record
	return nil
}

// cutShard fixes the unit's shard part, when it has one, inside the fence:
// it pins the shard, or exports it there when it cannot be pinned.
func (u *cutUnit) cutShard(ctx context.Context) error {
	if u.src.Shard == nil {
		return nil
	}
	pinner, ok := u.src.Shard.(StandaloneShardPinner)
	if !ok {
		part, err := exportShard(ctx, u.src, u.listed)
		u.shardPart = part
		return err
	}
	// The databases of a selection are read by key, without the snapshot.
	pin, err := pinner.PinExport(ctx, len(u.src.Unit.Databases) == 0)
	if err != nil {
		return fmt.Errorf("pin its shard: %w", err)
	}
	if pin == nil {
		return errors.New("its shard gave no pin")
	}
	u.pin = pin
	// The backup would lack the databases' keys without a word.
	_, byKey := u.src.Shard.(StandaloneShardDatabases)
	if _, pinned := pin.(StandaloneShardDatabases); byKey && !pinned {
		return errors.New("its pinned shard cannot read its databases by key")
	}
	return nil
}

// cutUnits picks the requested units out of srcs, in the request's order:
// every unit whole, in sortUnits order, when units is nil. It refuses a
// request it cannot meet in full, since the backup would lack that data
// without a word.
func cutUnits(srcs []StandaloneUnitSource, units []BackupUnit) ([]cutUnit, error) {
	byName := make(map[string]StandaloneUnitSource, len(srcs))
	for _, src := range srcs {
		name := src.Unit.Name()
		if _, dup := byName[name]; dup {
			return nil, &BackupCreateError{Err: fmt.Errorf("the node lists unit %s twice", name)}
		}
		if src.Store == nil && src.Shard == nil {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s has no store", name)}
		}
		byName[name] = src
	}
	if units == nil {
		for _, src := range srcs {
			whole := src.Unit
			whole.Databases = nil
			units = append(units, whole)
		}
		sortUnits(units)
	}
	if len(units) == 0 {
		return nil, &BackupCreateError{Err: errors.New("no unit to capture")}
	}
	out := make([]cutUnit, 0, len(units))
	taken := make(map[string]bool, len(units))
	for _, u := range units {
		name := u.Name()
		src, ok := byName[name]
		if !ok {
			return nil, &BackupUnitNotFoundError{Unit: name}
		}
		if taken[name] {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s is requested twice", name)}
		}
		taken[name] = true
		listed := src.Unit.Databases
		src.Unit.Databases = u.Databases
		if err := refuseDedicated(src); err != nil {
			return nil, &BackupCreateError{Err: err}
		}
		for _, db := range u.Databases {
			if !slices.Contains(listed, db) {
				return nil, &BackupUnitNotFoundError{Unit: name + "/" + db}
			}
		}
		if len(u.Databases) > 0 && !selectsDatabases(src) {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s: %w", name, errNotByDatabase)}
		}
		out = append(out, cutUnit{src: src, listed: listed})
	}
	return out, nil
}

// errNotByDatabase refuses a selection of databases of a unit that cannot be
// taken apart.
var errNotByDatabase = errors.New("its databases cannot be selected by key, only the whole unit")

// selectsDatabases reports whether src's databases can be selected by key: in
// its store, and in its shard when it has one.
func selectsDatabases(src StandaloneUnitSource) bool {
	if src.DatabasePrefix == nil {
		return false
	}
	_, byKey := src.Shard.(StandaloneShardDatabases)
	return src.Shard == nil || byKey
}

// refuseDedicated refuses a scope of src that covers a database in a dedicated
// store: the backup or the restored unit would lack it without a word.
func refuseDedicated(src StandaloneUnitSource) error {
	for _, db := range slices.Sorted(slices.Values(src.Dedicated)) {
		if len(src.Unit.Databases) == 0 || slices.Contains(src.Unit.Databases, db) {
			return &BackupDedicatedStoreError{Unit: src.Unit.Name(), Database: db}
		}
	}
	return nil
}

// selectUnits picks what tenants and databases name out of all: every unit
// when both are empty, the named tenants, or the named databases of them, or
// of the system unit when no tenant is named. A unit it returns lists the
// databases selected, and none when it is whole. A name all does not hold is
// refused with *BackupUnitNotFoundError.
func selectUnits(all []BackupUnit, tenants, databases []string) ([]BackupUnit, error) {
	var names []string
	switch {
	case len(tenants) > 0:
		for _, id := range tenants {
			names = append(names, BackupUnit{Kind: BackupUnitTenant, TenantID: id}.Name())
		}
	case len(databases) > 0:
		names = []string{BackupUnit{Kind: BackupUnitSystem}.Name()}
	default:
		for _, u := range all {
			names = append(names, u.Name())
		}
	}
	var dbs []string
	for _, db := range databases {
		if !slices.Contains(dbs, db) {
			dbs = append(dbs, db)
		}
	}
	out := make([]BackupUnit, 0, len(names))
	taken := make(map[string]bool, len(names))
	for _, name := range names {
		if taken[name] {
			continue
		}
		taken[name] = true
		i := slices.IndexFunc(all, func(u BackupUnit) bool { return u.Name() == name })
		if i < 0 {
			return nil, &BackupUnitNotFoundError{Unit: name}
		}
		unit := all[i]
		for _, db := range dbs {
			if !slices.Contains(unit.Databases, db) {
				return nil, &BackupUnitNotFoundError{Unit: name + "/" + db}
			}
		}
		unit.Databases = slices.Clone(dbs)
		out = append(out, unit)
	}
	return out, nil
}

// trailFile is one file of the audit trail, opened at the cut.
type trailFile struct {
	path string
	// suffix is what a rotated file's name adds between the stem and the
	// extension of the active file's name, and empty for the active file. A
	// restore names the file by it, whatever the target calls its trail.
	suffix string
	f      *os.File
	size   int64
}

const (
	// trailAttempts bounds how often the trail is opened again because it
	// rotated meanwhile, and trailBackoff is the pause before the second
	// attempt, doubled after each. Writes are paused while it lasts.
	trailAttempts = 5
	trailBackoff  = time.Millisecond
)

var (
	// errTrailRotating reports a trail whose files changed while they were
	// opened.
	errTrailRotating = errors.New("its files kept changing during the capture")
	// errTrailNoActive reports a trail with rotated files and no active one:
	// a rotation between its rename and its reopen, or a deleted log.
	errTrailNoActive = errors.New("its active file is missing while rotated files remain")
)

// openTrail opens every file of the audit trail whose active file is at path
// and records their sizes: the rotated files in name order, then the active
// one. It returns none when path is empty or nothing was written there yet.
// The capture reads the files opened here, so a trail rotated, replaced or
// pruned after the cut does not change the backup. The trail's writer may
// rotate it meanwhile, since a refused request is audited without passing
// the fence; the files are then opened again.
func openTrail(ctx context.Context, path string) (_ []trailFile, err error) {
	if path == "" {
		return nil, nil
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open the audit trail %s: %w", path, err)
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	backoff := trailBackoff
	for attempt := 1; ; attempt++ {
		files, err := openTrailOnce(root, path)
		if err == nil {
			return files, nil
		}
		if attempt == trailAttempts || !errors.Is(err, errTrailRotating) && !errors.Is(err, errTrailNoActive) {
			return nil, fmt.Errorf("open the audit trail %s: %w", path, err)
		}
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("open the audit trail %s: %w", path, ctx.Err())
		case <-time.After(backoff):
		}
		backoff *= 2
	}
}

// openTrailOnce is one attempt of openTrail. A rotation adds a name to the
// trail's directory, so the files opened are one state of the trail only
// when the directory lists the same names before and after.
func openTrailOnce(root *os.Root, path string) ([]trailFile, error) {
	names, err := trailNames(root, path)
	if err != nil {
		return nil, err
	}
	files, openErr := openTrailFiles(root, path, names)
	after, err := trailNames(root, path)
	switch {
	case err != nil:
	case !slices.Equal(names, after):
		err = errTrailRotating
	case openErr != nil:
		err = openErr
	case len(names) > 0 && names[len(names)-1] != filepath.Base(path):
		err = errTrailNoActive
	default:
		return files, nil
	}
	return nil, errors.Join(err, closeTrail(files))
}

// trailNames lists the names of the trail's files in root: the rotated ones
// sorted, then the active one when it is there. A rotated file is named as
// pkg/audit's chain verification recognises it: the active file's stem, a
// dash and anything, then the active file's extension.
func trailNames(root *os.Root, path string) ([]string, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if err := errors.Join(err, dir.Close()); err != nil {
		return nil, err
	}
	base := filepath.Base(path)
	stem, ext := splitTrailName(base)
	var names []string
	active := false
	for _, e := range entries {
		name := e.Name()
		if name == base {
			active = true
		} else if !e.IsDir() && strings.HasPrefix(name, stem+"-") && filepath.Ext(name) == ext {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if active {
		names = append(names, base)
	}
	return names, nil
}

// splitTrailName splits the active trail file's name into its stem and its
// extension; a rotated file's name puts a suffix between the two.
func splitTrailName(base string) (stem, ext string) {
	ext = filepath.Ext(base)
	return strings.TrimSuffix(base, ext), ext
}

// openTrailFiles opens the named files of the trail in root. On an error it
// returns the files opened until then, for the caller to close.
func openTrailFiles(root *os.Root, path string, names []string) ([]trailFile, error) {
	stem, ext := splitTrailName(filepath.Base(path))
	files := make([]trailFile, 0, len(names))
	for _, name := range names {
		t := trailFile{
			path:   filepath.Join(filepath.Dir(path), name),
			suffix: strings.TrimSuffix(strings.TrimPrefix(name, stem), ext),
		}
		f, err := root.Open(name)
		if err != nil {
			return files, fmt.Errorf("file %s: %w", t.path, err)
		}
		t.f = f
		files = append(files, t)
		fi, err := f.Stat()
		if err == nil && !fi.Mode().IsRegular() {
			err = errors.New("it is not a regular file")
		}
		if err != nil {
			return files, fmt.Errorf("file %s: %w", t.path, err)
		}
		files[len(files)-1].size = fi.Size()
	}
	return files, nil
}

// closeTrail closes the trail files.
func closeTrail(files []trailFile) error {
	var errs []error
	for _, t := range files {
		if err := t.f.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close the audit trail file %s: %w", t.path, err))
		}
	}
	return errors.Join(errs...)
}

// encodeTrail reads every trail file up to its size at the cut and frames it
// behind its suffix, the active file last. A trail nothing was written to is
// empty.
func encodeTrail(ctx context.Context, files []trailFile) ([]byte, error) {
	var total int64
	for _, t := range files {
		total += t.size + int64(len(t.suffix)) + 2*binary.MaxVarintLen64
	}
	if len(files) == 0 || len(files) == 1 && files[0].size == 0 {
		return nil, nil
	}
	buf := make([]byte, 0, total)
	for _, t := range files {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("read the audit trail file %s: %w", t.path, err)
		}
		buf = binary.AppendUvarint(buf, uint64(len(t.suffix)))
		buf = append(buf, t.suffix...)
		buf = binary.AppendUvarint(buf, uint64(t.size))
		start := len(buf)
		buf = buf[:start+int(t.size)]
		if _, err := io.ReadFull(t.f, buf[start:]); err != nil {
			return nil, fmt.Errorf("read the audit trail file %s up to offset %d: %w", t.path, t.size, err)
		}
	}
	return buf, nil
}

// trailPart is one trail file as a backup holds it.
type trailPart struct {
	suffix string
	data   []byte
}

// decodeTrail splits what encodeTrail framed. It refuses a trail without its
// active file last, and a suffix that could name anything but a rotated file
// in the trail's own directory.
func decodeTrail(data []byte) ([]trailPart, error) {
	var parts []trailPart
	for r := bytes.NewReader(data); r.Len() > 0; {
		suffix, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read the name of audit trail file %d: %w", len(parts), err)
		}
		content, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read audit trail file %d: %w", len(parts), err)
		}
		if active := r.Len() == 0; active != (len(suffix) == 0) {
			return nil, fmt.Errorf("audit trail file %d of the backup: the active file is not the last one", len(parts))
		}
		if len(suffix) > 0 && (suffix[0] != '-' || bytes.ContainsAny(suffix, "/\\\x00")) {
			return nil, fmt.Errorf("audit trail file %d of the backup: %q does not name a rotated file", len(parts), suffix)
		}
		parts = append(parts, trailPart{suffix: string(suffix), data: content})
	}
	return parts, nil
}

// restoreTrail puts a captured trail back at path, the active file, with its
// rotated files beside it, so the trail verifies from its first retained
// record. It runs before the node opens its trail, and refuses a target that
// already holds one: only an empty active file is replaced. A failed restore
// removes what it wrote. The retention of a rotated file counts from the
// restore, which writes it anew.
func restoreTrail(path string, data []byte) (err error) {
	defer func() {
		if err != nil {
			err = fmt.Errorf("restore the audit trail %s: %w", path, err)
		}
	}()
	parts, err := decodeTrail(data)
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, root.Close()) }()
	base := filepath.Base(path)
	names, err := trailNames(root, path)
	if err != nil {
		return err
	}
	for _, name := range names {
		fi, err := root.Lstat(name)
		if err != nil {
			return err
		}
		if name != base || !fi.Mode().IsRegular() || fi.Size() > 0 {
			return fmt.Errorf("the target already holds the trail file %s", name)
		}
	}
	if len(parts) == 0 {
		return nil
	}
	if len(names) > 0 {
		if err := root.Remove(base); err != nil {
			return err
		}
	}
	var written []string
	defer func() {
		if err == nil {
			return
		}
		for _, name := range written {
			err = errors.Join(err, root.Remove(name))
		}
	}()
	stem, ext := splitTrailName(base)
	for _, part := range parts {
		name := stem + part.suffix + ext
		f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		if err != nil {
			return err
		}
		written = append(written, name)
		if err := errors.Join(writeTrail(f, part.data), f.Close()); err != nil {
			return fmt.Errorf("trail file %s: %w", name, err)
		}
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// read dumps every unit of the cut and the audit trail as it was there.
func (c *captureCut) read(ctx context.Context) (*StandaloneCapture, error) {
	out := &StandaloneCapture{AuditOffset: c.offset, Units: make([]StandaloneUnitCapture, 0, len(c.units))}
	for _, u := range c.units {
		var storePart []byte
		if u.snap != nil {
			var err error
			if storePart, err = dumpUnit(ctx, u.snap, u.src); err != nil {
				return nil, err
			}
		}
		shardPart := u.shardPart
		if u.pin != nil {
			pinned := u.src
			pinned.Shard = u.pin
			var err error
			if shardPart, err = exportShard(ctx, pinned, u.listed); err != nil {
				return nil, fmt.Errorf("unit %s: %w", u.src.Unit.Name(), err)
			}
		}
		out.Units = append(out.Units, StandaloneUnitCapture{Unit: u.src.Unit, Listed: u.listed, Data: encodeUnitParts(storePart, shardPart, u.record, nil)})
	}
	var err error
	if out.Audit, err = encodeTrail(ctx, c.trail); err != nil {
		return nil, err
	}
	return out, nil
}

// shardWholeMarker opens every whole shard part: the marker, the snapshot
// behind its length, then the databases' keys and values as readShardRecords
// encodes them, none when the shard does not give them.
const shardWholeMarker = "qrdb-shard-whole/1\x00"

// shardDatabasesMarker opens a shard part that holds selected databases only:
// the marker, then their keys and values as readShardRecords encodes them, and
// no snapshot.
const shardDatabasesMarker = "qrdb-shard-databases/1\x00"

// exportShard captures src's whole shard: its snapshot, and beside it the
// keys of the databases in listed when the shard gives them. The snapshot
// cannot be taken apart, so a restore of one database reads its keys. Of a
// unit that names Databases it captures the keys of those only.
func exportShard(ctx context.Context, src StandaloneUnitSource, listed []string) ([]byte, error) {
	if len(src.Unit.Databases) > 0 {
		dbs, byKey := src.Shard.(StandaloneShardDatabases)
		if !byKey {
			return nil, errNotByDatabase
		}
		prefixes, err := unitPrefixes(src)
		if err != nil {
			return nil, err
		}
		records, err := readShardRecords(ctx, dbs, prefixes)
		if err != nil {
			return nil, fmt.Errorf("read its shard's databases: %w", err)
		}
		return append([]byte(shardDatabasesMarker), records...), nil
	}
	snapshot, err := src.Shard.ExportSnapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("export its shard: %w", err)
	}
	if len(snapshot) == 0 {
		// An empty part reads as a unit that has no shard.
		return nil, errors.New("export its shard: the snapshot is empty")
	}
	// The snapshot's bytes are the shard's own, so it is framed even when it
	// is alone: bare, one that starts as the marker does would not be read.
	var buf bytes.Buffer
	buf.WriteString(shardWholeMarker)
	writeUvarintBytes(&buf, snapshot)
	dbs, byKey := src.Shard.(StandaloneShardDatabases)
	if !byKey || src.DatabasePrefix == nil || len(listed) == 0 {
		return buf.Bytes(), nil
	}
	src.Unit.Databases = listed
	prefixes, err := unitPrefixes(src)
	if err != nil {
		return nil, err
	}
	records, err := readShardRecords(ctx, dbs, prefixes)
	if err != nil {
		return nil, fmt.Errorf("read its shard's databases: %w", err)
	}
	buf.Write(records)
	return buf.Bytes(), nil
}

// readShardRecords reads every key under prefixes from the shard and encodes
// them as dumpUnit does a store's, in key order.
func readShardRecords(ctx context.Context, dbs StandaloneShardDatabases, prefixes [][]byte) ([]byte, error) {
	kvs, err := dbs.ReadPrefixes(ctx, prefixes)
	if err != nil {
		return nil, err
	}
	kvs = slices.SortedFunc(slices.Values(kvs), func(a, b ShardKeyValue) int { return bytes.Compare(a.Key, b.Key) })
	var buf bytes.Buffer
	for _, kv := range kvs {
		writeUvarintBytes(&buf, kv.Key)
		writeUvarintBytes(&buf, kv.Value)
	}
	return buf.Bytes(), nil
}

// close releases the snapshots, the shard pins and the trail files the cut
// opened.
func (c *captureCut) close() error {
	var errs []error
	for _, u := range c.units {
		if u.pin != nil {
			if err := u.pin.Close(); err != nil {
				errs = append(errs, fmt.Errorf("unit %s: release its shard's pin: %w", u.src.Unit.Name(), err))
			}
		}
		if u.snap == nil {
			continue
		}
		if err := u.snap.Close(); err != nil {
			errs = append(errs, fmt.Errorf("unit %s: close its snapshot: %w", u.src.Unit.Name(), err))
		}
	}
	return errors.Join(append(errs, closeTrail(c.trail))...)
}

// RestoreUnit imports data into the target unit under the write fence, all
// of it or nothing, and refuses a target that holds any record. With Databases
// named it imports those only, and refuses a target that holds a record of
// them; the caller has checked that data was captured with them. A tenant the
// node does not hold is created by its sources, and removed again when the
// restore fails. It checks no permission: the caller must authorise access to
// the unit, and must have authenticated data.
func (p *LocalUnitProvider) RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) (err error) {
	// What can be refused by the request alone is refused before the sources
	// create a tenant for it.
	if err := checkRestoreUnit(unit); err != nil {
		return err
	}
	parts, err := restoreParts(unit, data)
	if err != nil {
		return err
	}
	unit.holds, unit.Record = parts.holds(), parts.record
	p.serial.Lock()
	defer p.serial.Unlock()
	srcs, err := p.sources(ctx, []BackupUnit{unit})
	if err != nil {
		return restoreFault(unit, fmt.Errorf("list the node's backup units: %w", err))
	}
	created := slices.IndexFunc(srcs, func(src StandaloneUnitSource) bool {
		return src.Created && unit.Kind == BackupUnitTenant && src.Unit.Name() == unit.Name()
	})
	if created >= 0 {
		// loadUnit has released the fence when this runs: the removal goes
		// through the node's fenced services.
		defer func() {
			if err != nil {
				err = discardCreated(ctx, srcs[created], err)
			}
		}()
	}
	src, err := restoreSource(srcs, unit)
	if err != nil {
		return err
	}
	if src.Created {
		if len(parts.record) == 0 {
			return restoreFault(unit, errNoRecord)
		}
		if _, creates := src.Catalog.(StandaloneUnitCatalogCreator); !creates {
			return restoreFault(unit, errNoRecordCreator)
		}
	}
	return p.loadUnit(ctx, unit, parts, created >= 0)
}

// errNoRecord refuses to create a tenant whose record the backup does not hold:
// its data would be on the node, and no tenant to reach it through.
var errNoRecord = errors.New("the backup holds no catalog record for the tenant to create")

// errNoRecordCreator refuses a created tenant whose record could only be
// written without learning whether another create won its ID.
var errNoRecordCreator = errors.New("the catalog cannot take the record of a created tenant")

// discardCreatedTimeout bounds the removal of a tenant a failed restore
// created.
const discardCreatedTimeout = time.Minute

// discardCreated removes the tenant src, which the restore that failed with
// cause created, also when ctx is cancelled. It returns cause, with the reason
// beside it when the tenant stays behind.
func discardCreated(ctx context.Context, src StandaloneUnitSource, cause error) error {
	if src.Discard == nil {
		return errors.Join(cause, restoreFault(src.Unit, errors.New("the created tenant stays behind: the node cannot remove it")))
	}
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardCreatedTimeout)
	defer cancel()
	if err := src.Discard(dctx); err != nil {
		return errors.Join(cause, restoreFault(src.Unit, fmt.Errorf("remove the created tenant: %w", err)))
	}
	return cause
}

// unitParts is what a restore writes of a unit: its store's records, its
// shard part, and its catalog record, empty for one without a record.
type unitParts struct {
	store, record []byte
	// shard tells that the unit has a shard part: snapshot, empty in a backup
	// of selected databases, and keys, its databases' keys and values.
	shard          bool
	snapshot, keys []byte
}

func (u unitParts) holds() *unitHoldings {
	return &unitHoldings{store: len(u.store) > 0, shard: u.shard, record: len(u.record) > 0, byKey: u.shard && len(u.snapshot) == 0}
}

// restoreParts splits data, one unit as Capture encoded it, and refuses data
// that holds a part no restore writes: the unit would lack it without a word.
func restoreParts(unit BackupUnit, data []byte) (unitParts, error) {
	storePart, shardPart, catalogPart, vectorPart, err := decodeUnitParts(data)
	if err != nil {
		return unitParts{}, restoreFault(unit, err)
	}
	if len(vectorPart) > 0 || (len(catalogPart) > 0 && unit.Kind != BackupUnitTenant) {
		return unitParts{}, restoreFault(unit, errors.New("the backup holds a part the target unit does not have"))
	}
	snapshot, keys, err := shardSnapshot(shardPart)
	if err != nil {
		return unitParts{}, restoreFault(unit, fmt.Errorf("read its shard part: %w", err))
	}
	if len(unit.Databases) > 0 && len(snapshot) > 0 && len(keys) == 0 {
		// Whether the databases are empty, or the shard could not give their
		// keys, the part does not tell.
		return unitParts{}, restoreFault(unit, errors.New("the backup holds its shard's snapshot without a database's key: only the whole unit can be restored"))
	}
	return unitParts{store: storePart, shard: len(shardPart) > 0, snapshot: snapshot, keys: keys, record: catalogPart}, nil
}

// shardSnapshot returns the snapshot of a shard part as exportShard encoded
// it, and the databases' keys and values beside it, which are in the snapshot
// too. A part of selected databases has no snapshot, and an empty part neither.
func shardSnapshot(part []byte) (snapshot, keys []byte, err error) {
	if len(part) == 0 {
		return nil, nil, nil
	}
	keys, selected := bytes.CutPrefix(part, []byte(shardDatabasesMarker))
	if !selected {
		rest, whole := bytes.CutPrefix(part, []byte(shardWholeMarker))
		if !whole {
			return nil, nil, errors.New("it does not start as a shard part")
		}
		r := bytes.NewReader(rest)
		if snapshot, err = readUvarintBytes(r); err != nil {
			return nil, nil, fmt.Errorf("read its snapshot: %w", err)
		}
		if len(snapshot) == 0 {
			return nil, nil, errors.New("its snapshot is empty")
		}
		keys = rest[len(rest)-r.Len():]
	}
	// No prefix keeps no record: this only checks that they read whole.
	if _, err := shardRecords(keys, nil); err != nil {
		return nil, nil, err
	}
	return snapshot, keys, nil
}

// shardRecords decodes the records under prefixes out of what readShardRecords
// encoded.
func shardRecords(data []byte, prefixes [][]byte) ([]ShardKeyValue, error) {
	var out []ShardKeyValue
	for r := bytes.NewReader(data); r.Len() > 0; {
		key, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read a record's key: %w", err)
		}
		val, err := readUvarintBytes(r)
		if err != nil {
			return nil, fmt.Errorf("read a record's value: %w", err)
		}
		if hasAnyKeyPrefix(key, prefixes) {
			out = append(out, ShardKeyValue{Key: key, Value: val})
		}
	}
	return out, nil
}

// RestoreAudit writes data, the trail's files as Capture framed them, as the
// node's audit trail, and refuses a trail that holds a byte or a rotated file,
// also when data is empty: a backup of a node without a trail must not be
// taken as the history of one that has records. It holds the write fence from
// that check to the last byte, as loadUnit does. A write that fails leaves no
// part of the trail. It must run before the node opens its trail, whose empty
// file it replaces. It checks no permission: the caller must
// authorise a restore of the node's trail, and must have authenticated data.
func (p *LocalUnitProvider) RestoreAudit(ctx context.Context, data []byte) (err error) {
	p.serial.Lock()
	defer p.serial.Unlock()
	if len(data) == 0 {
		return refuseNonemptyAudit(p.auditPath)
	}
	if p.auditPath == "" {
		return auditFault(errors.New("the node has no audit trail"))
	}
	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return auditFault(fmt.Errorf("acquire the restore's write fence: %w", err))
	}
	defer release()
	if err := refuseNonemptyAudit(p.auditPath); err != nil {
		return err
	}
	if err := restoreTrail(p.auditPath, data); err != nil {
		return auditFault(err)
	}
	return nil
}

// auditFault is the refusal or failure of the audit trail's restore.
func auditFault(err error) error {
	return restoreFault(BackupUnit{Kind: backupUnitAudit}, err)
}

// trailWriter is what writeTrail needs of a file of the audit trail.
type trailWriter interface {
	io.Writer
	Truncate(size int64) error
	Sync() error
}

// writeTrail writes data to the empty trail file f and syncs it. When either
// fails it empties f again: a part of a trail would read as all of it, and
// would refuse the next restore.
func writeTrail(f trailWriter, data []byte) error {
	_, err := f.Write(data)
	if err != nil {
		err = fmt.Errorf("write it: %w", err)
	} else if err = f.Sync(); err != nil {
		err = fmt.Errorf("sync it: %w", err)
	}
	if err == nil {
		return nil
	}
	if terr := f.Truncate(0); terr != nil {
		return errors.Join(err, fmt.Errorf("empty it again: %w", terr))
	}
	return err
}

// refuseNonemptyAudit refuses an audit trail at path that holds a byte or has
// a rotated file, is not a regular file, or is a link that leaves the trail's
// own directory. A
// node without a trail, and a trail nothing was written to, pass.
func refuseNonemptyAudit(path string) (err error) {
	if path == "" {
		return nil
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return auditFault(fmt.Errorf("open its directory: %w", err))
	}
	defer func() {
		if cerr := root.Close(); cerr != nil {
			err = errors.Join(err, auditFault(fmt.Errorf("close its directory: %w", cerr)))
		}
	}()
	names, err := trailNames(root, path)
	if err != nil {
		return auditFault(fmt.Errorf("list its files: %w", err))
	}
	if slices.ContainsFunc(names, func(name string) bool { return name != filepath.Base(path) }) {
		return &RestoreTargetNotEmptyError{Unit: BackupUnit{Kind: backupUnitAudit}.Name()}
	}
	// The file is not opened to be looked at: a pipe would block.
	fi, err := root.Stat(filepath.Base(path))
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil
	case err != nil:
		return auditFault(fmt.Errorf("check that it is empty: %w", err))
	case !fi.Mode().IsRegular():
		return auditFault(fmt.Errorf("%s is not a regular file", path))
	case fi.Size() > 0:
		return &RestoreTargetNotEmptyError{Unit: BackupUnit{Kind: backupUnitAudit}.Name()}
	}
	return nil
}

// CheckRestoreTargets refuses a unit that holds a record, or that the node
// could not restore, and with audit set an audit trail that holds a byte. It
// creates nothing: a tenant the node does not hold yet is empty, and whether
// the one its sources create fits the backup is checked then. It takes no
// write fence, so its answer is what the node holds now; RestoreUnit and
// RestoreAudit check again under the fence. It checks no permission: the
// caller must authorise access to every unit it names.
func (p *LocalUnitProvider) CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error {
	named := make(map[string]bool, len(units))
	for _, u := range units {
		if err := checkRestoreUnit(u); err != nil {
			return err
		}
		if named[u.Name()] {
			return restoreFault(u, errors.New("it is requested twice"))
		}
		named[u.Name()] = true
	}
	p.serial.Lock()
	defer p.serial.Unlock()
	if audit {
		if err := refuseNonemptyAudit(p.auditPath); err != nil {
			return err
		}
	}
	if len(units) == 0 {
		// The trail is restored before the node can list its units.
		return nil
	}
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return fmt.Errorf("list the node's backup units: %w", err)
	}
	for _, u := range units {
		held := slices.ContainsFunc(srcs, func(src StandaloneUnitSource) bool { return src.Unit.Name() == u.Name() })
		if !held && u.Kind == BackupUnitTenant {
			continue
		}
		src, err := restoreSource(srcs, u)
		if err != nil {
			return err
		}
		if err := requireEmpty(ctx, src); err != nil {
			return err
		}
	}
	return nil
}

// restoreFault is the refusal or failure of unit's restore.
func restoreFault(unit BackupUnit, err error) error {
	return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", unit.Name(), err)}
}

// checkRestoreUnit refuses a unit no restore can address: the audit trail or
// an unknown kind, and a tenant without an ID.
func checkRestoreUnit(unit BackupUnit) error {
	switch {
	case unit.Kind != BackupUnitSystem && unit.Kind != BackupUnitTenant:
		return restoreFault(unit, fmt.Errorf("a unit of kind %q cannot be restored", unit.Kind))
	case unit.Kind == BackupUnitTenant && unit.TenantID == "":
		return restoreFault(unit, errors.New("it names no tenant"))
	}
	return nil
}

// restoreSource picks the target of unit's restore out of the node's srcs, with
// the databases unit selects as its scope. A target whose store or scope is not
// known is refused, one that covers a database in a dedicated store, and one
// that does not have the parts the unit's data holds, when unit says which. A
// selected database the target does not list is not refused: a restore brings
// a dropped one back.
func restoreSource(srcs []StandaloneUnitSource, unit BackupUnit) (StandaloneUnitSource, error) {
	var found []StandaloneUnitSource
	for _, src := range srcs {
		if src.Unit.Name() == unit.Name() {
			found = append(found, src)
		}
	}
	refuse := func(why string) (StandaloneUnitSource, error) {
		return StandaloneUnitSource{}, restoreFault(unit, errors.New(why))
	}
	switch {
	case len(found) == 0:
		return refuse("the node holds no such unit")
	case len(found) > 1:
		return refuse("the node lists it twice")
	case found[0].Store == nil && found[0].Shard == nil:
		return refuse("it has no store")
	case hasAnyKeyPrefix(nil, found[0].Exclude):
		return refuse("an empty excluded key prefix leaves out every record")
	case found[0].Unit.SharedStore != unit.SharedStore:
		// A tenant already on the target keeps its own isolation: a unit
		// captured from a tenant whose databases sat elsewhere does not fit.
		return StandaloneUnitSource{}, &RestoreTargetNotEmptyError{Unit: unit.Name()}
	}
	src := found[0]
	src.Unit.Databases = unit.Databases
	if err := refuseDedicated(src); err != nil {
		return StandaloneUnitSource{}, restoreFault(unit, err)
	}
	if len(unit.Databases) > 0 && !selectsDatabases(src) {
		return StandaloneUnitSource{}, restoreFault(unit, errNotByDatabase)
	}
	if holds := unit.holds; holds != nil {
		switch {
		case holds.store && found[0].Store == nil, holds.shard && found[0].Shard == nil, holds.record && found[0].Catalog == nil:
			return refuse("the backup holds a part the target unit does not have")
		case !holds.shard && found[0].Shard != nil:
			return refuse("the backup holds no part for the target unit's tenant shard")
		}
		_, writes := src.Shard.(StandaloneShardDatabaseWriter)
		if holds.shard && (holds.byKey || len(unit.Databases) > 0) && !writes {
			return StandaloneUnitSource{}, restoreFault(unit, errNoShardWriter)
		}
	}
	return src, nil
}

// errNoShardWriter refuses selected databases for a shard that only takes a
// whole snapshot.
var errNoShardWriter = errors.New("the target unit's tenant shard cannot be written by database")

// requireEmpty refuses a target that holds a record of its own.
func requireEmpty(ctx context.Context, src StandaloneUnitSource) error {
	empty, err := unitEmpty(ctx, src)
	if err != nil {
		return restoreFault(src.Unit, fmt.Errorf("check that it is empty: %w", err))
	}
	if !empty {
		return &RestoreTargetNotEmptyError{Unit: src.Unit.Name()}
	}
	return nil
}

// unitEmpty reports whether src holds no record of the unit, in its shard or
// in its store. A shard that cannot tell counts as one that holds records,
// unless this restore created the tenant: it then holds what a new shard keeps
// for itself. When databases are selected, only their records count.
func unitEmpty(ctx context.Context, src StandaloneUnitSource) (bool, error) {
	if src.Shard != nil {
		empty := src.Created
		if shard, tells := src.Shard.(StandaloneShardEmpty); tells {
			var err error
			if empty, err = shard.ScopeEmpty(ctx); err != nil {
				return false, fmt.Errorf("its shard: %w", err)
			}
		}
		if dbs, byKey := src.Shard.(StandaloneShardDatabases); !empty && byKey && len(src.Unit.Databases) > 0 {
			prefixes, err := unitPrefixes(src)
			if err != nil {
				return false, err
			}
			kvs, err := dbs.ReadPrefixes(ctx, prefixes)
			if err != nil {
				return false, fmt.Errorf("its shard's databases: %w", err)
			}
			empty = len(kvs) == 0
		}
		if !empty {
			return false, nil
		}
	}
	if src.Store == nil {
		return true, nil
	}
	return scopeEmpty(ctx, src)
}

// scopeEmpty reports whether src's store holds no record of the unit, in any
// database, or in those selected. Records another unit carries (Exclude) do not
// count.
func scopeEmpty(ctx context.Context, src StandaloneUnitSource) (bool, error) {
	prefixes, err := storeSelection(src)
	if err != nil {
		return false, err
	}
	for _, prefix := range prefixes {
		if empty, err := prefixEmpty(ctx, src, prefix); err != nil || !empty {
			return false, err
		}
	}
	return true, nil
}

// prefixEmpty is scopeEmpty of the keys under prefix.
func prefixEmpty(ctx context.Context, src StandaloneUnitSource, prefix []byte) (empty bool, err error) {
	it := src.Store.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpper(prefix), OnlyKeys: true})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if !hasAnyKeyPrefix(it.Key(), src.Exclude) {
			return false, nil
		}
	}
	return true, it.Error()
}

// loadUnit writes every part of a unit or none: its data under the write
// fence, then its catalog record. The record goes last, since it is what makes
// the restored tenant one of the node's, and with the fence released, since it
// passes the fence like any other write. created tells that this restore
// created the tenant. The caller holds p.serial.
func (p *LocalUnitProvider) loadUnit(ctx context.Context, unit BackupUnit, parts unitParts, created bool) error {
	src, undo, err := p.importParts(ctx, unit, parts, created)
	if err != nil || len(parts.record) == 0 {
		return err
	}
	if err := writeRecord(ctx, src, parts.record); err != nil {
		if errors.Is(err, ErrUnitRecordHeld) {
			err = errors.Join(&RestoreTargetNotEmptyError{Unit: unit.Name()}, err)
		} else {
			err = restoreFault(unit, err)
		}
		if terr := p.takeBack(ctx, src, undo); terr != nil {
			err = errors.Join(err, restoreFault(unit, fmt.Errorf("take its restored data back: %w", terr)))
		}
		return err
	}
	return nil
}

// writeRecord writes a tenant's catalog record. A created tenant whose record
// was written although the write failed gets it removed again; a record
// another create wrote stays.
func writeRecord(ctx context.Context, src StandaloneUnitSource, record []byte) error {
	if !src.Created {
		if err := src.Catalog.RestoreRecord(ctx, record); err != nil {
			return fmt.Errorf("restore its catalog record: %w", err)
		}
		return nil
	}
	creator, ok := src.Catalog.(StandaloneUnitCatalogCreator)
	if !ok {
		return errNoRecordCreator
	}
	err := creator.CreateRecord(ctx, record)
	if err == nil {
		return nil
	}
	err = fmt.Errorf("create its catalog record: %w", err)
	if errors.Is(err, ErrUnitRecordHeld) {
		return err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardCreatedTimeout)
	defer cancel()
	held, rerr := src.Catalog.ReadRecord(rctx)
	if rerr == nil && !bytes.Equal(held, record) {
		return err
	}
	if rerr == nil {
		if remover, ok := src.Catalog.(StandaloneUnitCatalogRemover); ok {
			rerr = remover.RemoveRecord(rctx)
		} else {
			rerr = errors.New("the catalog cannot remove a record")
		}
	}
	if rerr != nil {
		return errors.Join(err, fmt.Errorf("take its catalog record back: %w", rerr))
	}
	return err
}

// takeBack removes the data importParts wrote into src once the fence was
// released, also when ctx is cancelled. It takes the fence again, and leaves
// what another write put there meanwhile.
func (p *LocalUnitProvider) takeBack(ctx context.Context, src StandaloneUnitSource, undo *undoBatch) error {
	tctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shardRevertTimeout)
	defer cancel()
	release, err := p.fence.Acquire(tctx)
	if err != nil {
		return fmt.Errorf("acquire the write fence: %w", err)
	}
	defer release()
	var errs []error
	if reverter, ok := src.Shard.(StandaloneShardRevert); ok {
		if err := reverter.RevertImport(tctx); err != nil {
			errs = append(errs, fmt.Errorf("its shard's import: %w", err))
		}
	} else if src.Shard != nil && !src.Created {
		// A created tenant is removed with its shard.
		errs = append(errs, errors.New("its shard cannot take an import back"))
	}
	if undo != nil {
		if err := undo.revert(src.Store); err != nil {
			errs = append(errs, fmt.Errorf("its records: %w", err))
		}
	}
	return errors.Join(errs...)
}

// importParts writes the store's records in one batch, then the shard's
// snapshot, both or neither. It returns the target it wrote to, and what takes
// the store's records back. A failure after the batch was committed
// takes its records back, also when ctx is cancelled. It holds the
// write fence from the emptiness check to the last write or its undoing, so
// no other write lands between them to be overwritten: one that starts
// meanwhile waits, and lands after the restored records. Both parts go in
// beneath the fenced writers. The caller holds p.serial.
func (p *LocalUnitProvider) importParts(ctx context.Context, unit BackupUnit, parts unitParts, created bool) (src StandaloneUnitSource, undo *undoBatch, err error) {
	release, err := p.fence.Acquire(ctx)
	if err != nil {
		return src, nil, restoreFault(unit, fmt.Errorf("acquire the restore's write fence: %w", err))
	}
	defer release()
	// A listing made before the fence may be stale: the tenant removed, or
	// its store replaced, and the restored records lost with it; or a tenant
	// created whose records the system unit does not exclude yet.
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return src, nil, restoreFault(unit, fmt.Errorf("list the node's backup units under the fence: %w", err))
	}
	if src, err = restoreSource(srcs, unit); err != nil {
		return src, nil, err
	}
	// This listing created nothing, so it cannot tell.
	src.Created = created
	if err := requireEmpty(ctx, src); err != nil {
		return src, nil, err
	}
	if src.Store != nil {
		var werr error
		if undo, werr = writeStorePart(ctx, src, parts.store); undo != nil {
			defer func() {
				if err == nil {
					return
				}
				if uerr := undo.revert(src.Store); uerr != nil {
					err = errors.Join(err, restoreFault(unit, fmt.Errorf("take its restored records back: %w", uerr)))
				}
			}()
		}
		if werr != nil {
			return src, undo, restoreFault(unit, werr)
		}
	}
	if src.Shard != nil {
		if err := importShard(ctx, src, parts); err != nil {
			return src, undo, restoreFault(unit, err)
		}
	}
	return src, undo, nil
}

// writeStorePart writes a store part into src's store in one batch. Once the
// commit was tried it returns what undoes it, beside an error too: a commit
// that fails may still have been applied.
func writeStorePart(ctx context.Context, src StandaloneUnitSource, part []byte) (undo *undoBatch, err error) {
	batch := newUndoBatch(src.Store.Batch())
	defer func() {
		if cerr := batch.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("close its batch: %w", cerr))
		}
	}()
	if err := stageStorePart(ctx, src, batch, part); err != nil {
		return nil, errors.Join(err, batch.Rollback())
	}
	if err := batch.Commit(); err != nil {
		return batch, fmt.Errorf("commit its records: %w", err)
	}
	return batch, nil
}

// shardRevertTimeout bounds how long a failed restore, which holds the write
// fence, waits for a shard to take its import back.
const shardRevertTimeout = time.Minute

// writeShardRecords writes the records of keys under src's scope into its
// shard: those of the databases selected, or all of a backup that holds
// selected databases only.
func writeShardRecords(ctx context.Context, src StandaloneUnitSource, keys []byte) error {
	writer, ok := src.Shard.(StandaloneShardDatabaseWriter)
	if !ok {
		return errNoShardWriter
	}
	prefixes, err := unitPrefixes(src)
	if err != nil {
		return err
	}
	kvs, err := shardRecords(keys, prefixes)
	if err != nil || len(kvs) == 0 {
		return err
	}
	return writer.WriteKeys(ctx, kvs)
}

// importShard loads a unit's shard part into src's shard: its snapshot, or the
// keys of the databases selected by the restore or by the backup. A shard that
// can be left with a part of an import that failed takes it back, also when
// ctx is cancelled.
func importShard(ctx context.Context, src StandaloneUnitSource, parts unitParts) error {
	var err error
	if len(src.Unit.Databases) > 0 || len(parts.snapshot) == 0 {
		err = writeShardRecords(ctx, src, parts.keys)
	} else {
		err = src.Shard.ImportSnapshot(ctx, parts.snapshot)
	}
	if err == nil {
		return nil
	}
	err = fmt.Errorf("import its shard: %w", err)
	reverter, ok := src.Shard.(StandaloneShardRevert)
	if !ok {
		return err
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shardRevertTimeout)
	defer cancel()
	if rerr := reverter.RevertImport(rctx); rerr != nil {
		return errors.Join(err, fmt.Errorf("take its shard's import back: %w", rerr))
	}
	return err
}

// undoValue is what a key held at one point of a restore: held tells whether
// it existed, val is its value when it did.
type undoValue struct {
	val  []byte
	held bool
}

// undoBatch is the batch a restore stages a store's records in. It remembers
// for every key it writes the value from before the restore and the one the
// restore leaves, so the records can be taken back once they are committed.
type undoBatch struct {
	storage.Batch
	prior, left map[string]undoValue
}

func newUndoBatch(b storage.Batch) *undoBatch {
	return &undoBatch{Batch: b, prior: map[string]undoValue{}, left: map[string]undoValue{}}
}

// note remembers key's value before the restore first writes it.
func (u *undoBatch) note(key []byte) error {
	if _, noted := u.prior[string(key)]; noted {
		return nil
	}
	val, err := u.Get(key)
	if err != nil {
		return fmt.Errorf("read the value to put back: %w", err)
	}
	u.prior[string(key)] = undoValue{val: val, held: val != nil}
	return nil
}

// Set stores a value in the batch.
func (u *undoBatch) Set(key, value []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Set(key, value); err != nil {
		return err
	}
	u.left[string(key)] = undoValue{val: bytes.Clone(value), held: true}
	return nil
}

// Delete removes a key in the batch.
func (u *undoBatch) Delete(key []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Delete(key); err != nil {
		return err
	}
	u.left[string(key)] = undoValue{}
	return nil
}

// DeleteRange removes the keys in [start, end) in the batch, each on its own,
// so that each can be put back.
func (u *undoBatch) DeleteRange(start, end []byte) error {
	keys, err := u.keysIn(start, end)
	if err != nil {
		return fmt.Errorf("list the keys to put back: %w", err)
	}
	for _, key := range keys {
		if err := u.Delete(key); err != nil {
			return err
		}
	}
	return nil
}

func (u *undoBatch) keysIn(start, end []byte) (keys [][]byte, err error) {
	it := u.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end, OnlyKeys: true})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		keys = append(keys, bytes.Clone(it.Key()))
	}
	return keys, it.Error()
}

// revert puts back in st, in one batch, what every key held before the
// restore. A key that does not hold what the restore left, since its commit
// was not applied or another write followed, is not touched. The caller holds
// the write fence, so no write comes between the check and the batch.
func (u *undoBatch) revert(st storage.Storage) (err error) {
	b := st.Batch()
	defer func() { err = errors.Join(err, b.Close()) }()
	changed := false
	for key, left := range u.left {
		k := []byte(key)
		cur, err := st.Get(k)
		if err != nil {
			return errors.Join(err, b.Rollback())
		}
		if (cur != nil) != left.held || !bytes.Equal(cur, left.val) {
			continue
		}
		if prior := u.prior[key]; prior.held {
			err = b.Set(k, prior.val)
		} else {
			err = b.Delete(k)
		}
		if err != nil {
			return errors.Join(err, b.Rollback())
		}
		changed = true
	}
	if !changed {
		return nil
	}
	return b.Commit()
}

// stageStorePart writes every record of a unit's store part into batch, or
// those of the selected databases. One of them under a prefix another unit
// carries (Exclude) is refused: it would land in that unit, and leaving it out
// would lose it unnoticed.
func stageStorePart(ctx context.Context, src StandaloneUnitSource, batch storage.Batch, part []byte) error {
	prefixes, err := storeSelection(src)
	if err != nil {
		return err
	}
	for r := bytes.NewReader(part); r.Len() > 0; {
		if err := ctx.Err(); err != nil {
			return err
		}
		key, err := readUvarintBytes(r)
		if err != nil {
			return fmt.Errorf("read a record's key: %w", err)
		}
		val, err := readUvarintBytes(r)
		if err != nil {
			return fmt.Errorf("read a record's value: %w", err)
		}
		if !hasAnyKeyPrefix(key, prefixes) {
			continue
		}
		if hasAnyKeyPrefix(key, src.Exclude) {
			return errors.New("the backup holds a record that belongs to another unit of the node")
		}
		if err := batch.Set(key, val); err != nil {
			return fmt.Errorf("stage a record: %w", err)
		}
	}
	return nil
}

// storeSelection is unitPrefixes of src's store. It refuses a selected
// database that lies in another unit (Exclude): it would be captured, or
// restored, as an empty one.
func storeSelection(src StandaloneUnitSource) ([][]byte, error) {
	prefixes, err := unitPrefixes(src)
	if err != nil || len(src.Unit.Databases) == 0 {
		return prefixes, err
	}
	for _, prefix := range prefixes {
		if hasAnyKeyPrefix(prefix, src.Exclude) {
			return nil, fmt.Errorf("unit %s: a selected database belongs to another unit of the node", src.Unit.Name())
		}
	}
	return prefixes, nil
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
	prefixes, err := storeSelection(src)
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

// createStandaloneBackup backs up every unit the node holds, or those opts
// selects, at one consistent point. A backup of a selection holds no audit
// trail: the trail tells of the whole node. Each tenant's unit is sealed under a data key of its
// own; the system unit, the audit trail and the manifest are sealed under
// the backup's. Like Capture it checks no permission: the caller must have
// authorised a backup of the whole node, or of every unit and database opts
// names.
func (s *BackupService) createStandaloneBackup(ctx context.Context, opts BackupOptions, compression CompressionType) (*BackupInfo, error) {
	if len(opts.ShardIDs) > 0 {
		return nil, &BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}
	}
	if err := checkStandaloneEncryption(opts); err != nil {
		return nil, err
	}
	start := time.Now()
	id := s.idGen()
	// The backup's key is wrapped before anything is captured, so a bad key
	// reference is refused without pausing the node's writes.
	env, err := s.prepareEnvelope(ctx, opts)
	if err != nil {
		return nil, err
	}

	info := BackupInfo{
		ID:            id,
		Timestamp:     start,
		Status:        BackupStatusRunning,
		Destination:   opts.Destination,
		Compression:   compression,
		Encryption:    EncryptionAES256,
		KeyProviderID: env.providerID,
		Metadata:      opts.Metadata,
	}
	fail := func(err error) (*BackupInfo, error) {
		info.Status = BackupStatusFailed
		info.ErrorMessage = err.Error()
		info.Duration = time.Since(start)
		s.storeBackup(id, &backupEntry{info: info})
		var ce *BackupCreateError
		if errors.As(err, &ce) {
			return &info, err
		}
		return &info, &BackupCreateError{Err: err}
	}

	selective := len(opts.Tenants)+len(opts.Databases) > 0
	var selected []BackupUnit // nil captures the whole node
	if selective {
		all, err := s.units.Units(ctx)
		if err != nil {
			return fail(err)
		}
		if selected, err = selectUnits(all, opts.Tenants, opts.Databases); err != nil {
			return nil, err
		}
	}
	capture, err := s.units.Capture(ctx, selected)
	if err != nil {
		return fail(err)
	}
	if selective {
		capture.Audit, capture.AuditOffset = nil, 0
	}
	units, artifacts, err := s.sealUnits(ctx, id, opts, env, capture)
	if err != nil {
		return fail(err)
	}

	// The checksum covers the stored bytes in artifact order, as
	// verifyEntry computes it.
	ids := make([]uint64, len(units))
	hasher := sha256.New()
	for i := range units {
		ids[i] = units[i].Artifact
		stored := artifacts[units[i].Artifact]
		info.Size += int64(len(stored))
		// hasher.Write never returns an error per the hash.Hash contract.
		_, _ = hasher.Write(stored)
	}
	sealedManifest, err := sealManifest(env.gcm, &backupManifest{
		FormatVersion: envelopeFormatVersion,
		Algorithm:     manifestAlgorithm,
		ProviderID:    env.providerID,
		KeyRef:        env.keyRef,
		BackupID:      id,
		Destination:   opts.Destination,
		Shards:        buildManifestShards(ids, artifacts),
		RunMode:       BackupRunModeStandalone,
		Units:         units,
		AuditOffset:   capture.AuditOffset,
		WholeNode:     !selective,
	}, buildManifestAAD(id, opts.Destination, envelopeFormatVersion))
	if err != nil {
		return fail(fmt.Errorf("seal the manifest: %w", err))
	}
	envelope := &BackupEnvelope{
		FormatVersion:  envelopeFormatVersion,
		ProviderID:     env.providerID,
		KeyRef:         env.keyRef,
		WrappedDEK:     env.wrappedDEK,
		SealedManifest: sealedManifest,
	}

	info.ShardCount = len(artifacts)
	info.Checksum = hex.EncodeToString(hasher.Sum(nil))
	info.Status = BackupStatusComplete
	info.Duration = time.Since(start)
	if s.sink == nil {
		s.storeBackup(id, &backupEntry{info: info, shards: artifacts, envelope: envelope})
		return &info, nil
	}
	if err := s.sink.Write(ctx, info, artifacts, envelope); err != nil {
		return fail(fmt.Errorf("write the backup: %w", err))
	}
	s.storeBackup(id, &backupEntry{info: info})
	return &info, nil
}

// restoreStandaloneBackup is RestoreBackup on a standalone node: it imports
// opts.Part of a whole-node backup, the audit trail first, then the system
// unit, then the tenants, or the units and databases opts selects, without the
// trail. It authenticates and decrypts every unit of the
// backup, those outside the part too, or every one it selects, and checks that every target of the
// part is empty, before it writes anything. An import that fails stops the
// restore: the result counts the units imported until then. It checks no
// permission: the caller must have authorised a restore of the whole node, or
// of every unit and database opts names.
func (s *BackupService) restoreStandaloneBackup(ctx context.Context, opts RestoreOptions) (*RestoreResult, error) {
	if len(opts.TargetShards) > 0 {
		return nil, &BackupAddressingModeError{Field: "target_shards", Mode: BackupRunModeStandalone}
	}
	if opts.Part < RestorePartAll || opts.Part > RestorePartTenants {
		return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: fmt.Errorf("unknown restore part %d", opts.Part)}
	}
	start := time.Now()
	entry, err := s.loadEntry(ctx, opts.BackupID)
	if err != nil {
		return nil, err
	}
	if opts.ValidateFirst {
		verified, err := s.verifyEntry(entry)
		if err != nil {
			return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: err}
		}
		if !verified.Valid {
			return nil, &BackupChecksumMismatchError{Expected: verified.ExpectedChecksum, Actual: verified.ActualChecksum}
		}
	}
	units, trail, err := s.openStandaloneUnits(ctx, entry, opts)
	if err != nil {
		return nil, err
	}

	targets := make([]BackupUnit, 0, len(units))
	for _, u := range units {
		targets = append(targets, u.Unit)
	}
	withAudit := len(opts.Tenants)+len(opts.Databases) == 0 && (opts.Part == RestorePartAll || opts.Part == RestorePartAudit)
	if err := s.units.CheckRestoreTargets(ctx, targets, withAudit); err != nil {
		return nil, err
	}
	result := &RestoreResult{BackupID: opts.BackupID}
	if withAudit {
		if err := s.units.RestoreAudit(ctx, trail); err != nil {
			return nil, err
		}
	}
	for _, u := range units {
		if err := s.units.RestoreUnit(ctx, u.Unit, u.Data); err != nil {
			result.Duration = time.Since(start)
			return result, err
		}
		result.ShardsRestored++
	}
	result.Duration = time.Since(start)
	return result, nil
}

// openStandaloneUnits authenticates and decrypts every unit of the
// whole-node backup entry, or of any backup those opts selects. It returns the
// units of opts.Part in the order they are imported, and the audit trail, nil
// when the backup has none or units are selected. A unit of the part whose data a restore could not write whole is refused.
func (s *BackupService) openStandaloneUnits(ctx context.Context, entry *backupEntry, opts RestoreOptions) ([]StandaloneUnitCapture, []byte, error) {
	id := entry.info.ID
	if err := checkEncryptionConsistency(entry); err != nil {
		return nil, nil, err
	}
	if entry.envelope == nil {
		// Only a raft node writes a backup without encryption.
		return nil, nil, &BackupRunModeMismatchError{BackupID: id, BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}
	}
	gcm, manifest, err := s.resolveManifest(ctx, entry, opts.DecryptionKeyRef)
	if err != nil {
		return nil, nil, err
	}
	if manifest.RunMode != BackupRunModeStandalone {
		return nil, nil, &BackupRunModeMismatchError{BackupID: id, BackupMode: manifest.RunMode, NodeMode: BackupRunModeStandalone}
	}
	selective := len(opts.Tenants)+len(opts.Databases) > 0
	if !selective && !manifest.WholeNode {
		return nil, nil, &BackupNotWholeNodeError{BackupID: id}
	}
	if err := checkWholeNodeUnits(manifest); err != nil {
		return nil, nil, err
	}
	held := make([]BackupUnit, 0, len(manifest.Units))
	for _, mu := range manifest.Units {
		if mu.Kind != backupUnitAudit {
			held = append(held, BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID, Databases: mu.Databases, SharedStore: mu.SharedStore})
		}
	}
	units, err := selectUnits(held, opts.Tenants, opts.Databases)
	if err != nil {
		return nil, nil, err
	}

	var trail []byte
	data := make(map[string][]byte, len(manifest.Units))
	for _, mu := range manifest.Units {
		name := BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID}.Name()
		if selective && !slices.ContainsFunc(units, func(u BackupUnit) bool { return u.Name() == name }) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, nil, &BackupRestoreError{BackupID: id, Err: err}
		}
		plain, err := s.openStandaloneUnit(ctx, entry, gcm, mu, opts.DecryptionKeyRef)
		if err != nil {
			return nil, nil, err
		}
		if mu.Kind == backupUnitAudit {
			trail = plain
			continue
		}
		data[name] = plain
	}
	trailFiles, err := decodeTrail(trail)
	if err != nil {
		return nil, nil, &BackupRestoreError{BackupID: id, Err: err}
	}
	// AuditOffset is the active file's size, and that file is the last.
	var active int64
	if n := len(trailFiles); n > 0 {
		active = int64(len(trailFiles[n-1].data))
	}
	if !selective && active != manifest.AuditOffset {
		return nil, nil, &BackupManifestInvalidError{BackupID: id}
	}
	units = unitsOfPart(units, opts.Part)
	if selective && len(units) == 0 {
		return nil, nil, &BackupRestoreError{BackupID: id, Err: fmt.Errorf("restore part %d holds none of the selected units", opts.Part)}
	}
	sortUnits(units)
	out := make([]StandaloneUnitCapture, 0, len(units))
	for _, u := range units {
		// Refused here, before the units ahead of this one are imported.
		parts, err := restoreParts(u, data[u.Name()])
		if err != nil {
			return nil, nil, err
		}
		// The check of the targets then refuses one these do not fit.
		u.holds, u.Record = parts.holds(), parts.record
		out = append(out, StandaloneUnitCapture{Unit: u, Data: data[u.Name()]})
	}
	return out, trail, nil
}

// openStandaloneUnit checks the stored bytes of the unit mu against their
// digest, then decrypts them: a tenant's unit under its own data key, any
// other under gcm, the backup's.
func (s *BackupService) openStandaloneUnit(ctx context.Context, entry *backupEntry, gcm cipher.AEAD, mu backupManifestUnit, keyRef string) ([]byte, error) {
	id := entry.info.ID
	fail := func(err error) ([]byte, error) {
		return nil, &BackupVerificationFailedError{BackupID: id, ShardID: mu.Artifact, Err: err}
	}
	stored, ok := entry.shards[mu.Artifact]
	if !ok {
		return fail(&BackupShardNotFoundError{BackupID: id, ShardID: mu.Artifact})
	}
	if actual := shardDigest(stored); actual != mu.Digest {
		return fail(&BackupChecksumMismatchError{Expected: mu.Digest, Actual: actual})
	}
	if mu.Kind == BackupUnitTenant {
		envelope := *entry.envelope
		envelope.WrappedDEK = mu.WrappedDEK
		var err error
		if gcm, err = s.resolveDEK(ctx, &backupEntry{info: entry.info, envelope: &envelope}, keyRef); err != nil {
			return nil, err
		}
	}
	plain, err := decryptShard(gcm, buildShardAAD(id, entry.info.Destination, mu.Artifact, entry.envelope.FormatVersion), stored)
	if err != nil {
		return fail(err)
	}
	return plain, nil
}

// checkWholeNodeUnits refuses a manifest whose units are not those of a
// whole node: the system unit, and at most one of each tenant and of the
// audit trail. One of selected units needs no system unit, but a unit, and has
// no audit trail.
func checkWholeNodeUnits(manifest *backupManifest) error {
	named := make(map[string]bool, len(manifest.Units))
	for _, mu := range manifest.Units {
		unit := BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID}
		if named[unit.Name()] || (mu.Kind != backupUnitAudit && checkRestoreUnit(unit) != nil) || (mu.SharedStore && mu.Kind != BackupUnitTenant) {
			return &BackupManifestInvalidError{BackupID: manifest.BackupID}
		}
		named[unit.Name()] = true
	}
	complete := named[BackupUnit{Kind: BackupUnitSystem}.Name()]
	if !manifest.WholeNode {
		complete = len(named) > 0 && !named[BackupUnit{Kind: backupUnitAudit}.Name()] && manifest.AuditOffset == 0
	}
	if !complete {
		return &BackupManifestInvalidError{BackupID: manifest.BackupID}
	}
	return nil
}

// unitsOfPart keeps the units a restore of part imports. The audit trail is
// not among them.
func unitsOfPart(units []BackupUnit, part RestorePart) []BackupUnit {
	return slices.DeleteFunc(slices.Clone(units), func(u BackupUnit) bool {
		switch part {
		case RestorePartAll:
			return false
		case RestorePartSystem:
			return u.Kind != BackupUnitSystem
		case RestorePartTenants:
			return u.Kind != BackupUnitTenant
		default:
			return true
		}
	})
}

// checkStandaloneEncryption refuses a standalone backup that would not be
// encrypted under a key the caller names.
func checkStandaloneEncryption(opts BackupOptions) error {
	switch opts.Encryption {
	case EncryptionAES256:
		if opts.KeyRef == "" {
			return &BackupEncryptionKeyRequiredError{}
		}
	case "":
		if opts.KeyRef == "" {
			return &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}
		}
	case EncryptionNone:
		return &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}
	default:
		return &BackupInvalidEncryptionError{Encryption: string(opts.Encryption)}
	}
	return nil
}

// sealUnits encrypts each captured unit, and the audit trail behind them
// when the node had one, as the artifacts of backup id. env is the backup's
// own envelope. The units it returns are in artifact order.
func (s *BackupService) sealUnits(ctx context.Context, id string, opts BackupOptions, env *envelopeSetup, capture *StandaloneCapture) ([]backupManifestUnit, map[uint64][]byte, error) {
	captured := slices.Clone(capture.Units)
	if capture.AuditOffset > 0 {
		captured = append(captured, StandaloneUnitCapture{Unit: BackupUnit{Kind: backupUnitAudit}, Data: capture.Audit})
	}
	units := make([]backupManifestUnit, 0, len(captured))
	artifacts := make(map[uint64][]byte, len(captured))
	for i, uc := range captured {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		held := uc.Listed
		if len(uc.Unit.Databases) > 0 {
			held = uc.Unit.Databases // the backup holds the selected databases only
		}
		unit := backupManifestUnit{Kind: uc.Unit.Kind, TenantID: uc.Unit.TenantID, Databases: held, SharedStore: uc.Unit.SharedStore, Artifact: uint64(i)}
		key := env
		if uc.Unit.Kind == BackupUnitTenant {
			var err error
			if key, err = s.prepareEnvelope(ctx, opts); err != nil {
				return nil, nil, fmt.Errorf("unit %s: make its key: %w", uc.Unit.Name(), err)
			}
			unit.WrappedDEK = key.wrappedDEK
		}
		stored, err := encryptShard(key.gcm, buildShardAAD(id, opts.Destination, unit.Artifact, envelopeFormatVersion), uc.Data)
		if err != nil {
			return nil, nil, fmt.Errorf("unit %s: encrypt it: %w", uc.Unit.Name(), err)
		}
		unit.Digest = shardDigest(stored)
		units = append(units, unit)
		artifacts[unit.Artifact] = stored
	}
	return units, artifacts, nil
}
