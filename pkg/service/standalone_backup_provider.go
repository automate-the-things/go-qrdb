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
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/vector"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// BackupRunMode is the run mode a backup was taken in. It is recorded in the
// sealed manifest, and a restore refuses a backup of the other mode with
// *BackupRunModeMismatchError: there is no conversion between the two.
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
	// volume-isolated tenant). The manifest records it, so a restore that
	// creates the tenant imports the unit's database part where it was
	// captured from.
	SharedStore bool
	// Record is the tenant's catalog record as the unit's authenticated
	// data carries it. A restore sets it before the target's units are
	// listed, so a tenant the restore provisions takes the posture its
	// record names (who may unseal its barrier), not a default. No
	// manifest records it.
	Record []byte
	// Keyring is the tenant barrier's sealed root-key blob the unit's
	// manifest entry carries (backupManifestUnit.Keyring): set only for a
	// self-managed tenant, still sealed under the tenant's own key. A
	// restore onto a node holding no barrier for the tenant registers the
	// barrier and imports it, sealed (ruling 1888).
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
// release is not called. Standalone capture holds it only while it opens one
// snapshot per unit and records the audit trail offset.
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
	// DatabaseKeys, when set, returns the exact keys inside Store that
	// belong to a database beside its prefixes -- its catalog record, which
	// a prefix would share with every database whose name extends it. A
	// database selection carries and restores them with the database's
	// data; they do not count toward the target's emptiness, since a node
	// may hold a database's catalog record before any of its data.
	DatabaseKeys func(database string) [][]byte
	// OpenDatabases, when set, brings the databases a database-selective
	// restore wrote into service on the target once their records and
	// catalog records are in: the node's database manager opens each from
	// its restored catalog record, so the node resolves it.
	OpenDatabases func(ctx context.Context, databases []string) error
	// StoreKey, when set, maps a key stored in Store to the logical key
	// DatabasePrefix's prefixes apply to (false for a record of no single
	// key). A store beneath an MVCC engine sets it: its stored keys encode
	// the logical key behind a length, so a database selection scans the
	// whole store and keeps the records whose logical key it selects.
	StoreKey func(stored []byte) ([]byte, bool)
	// Exclude lists logical key prefixes inside Store that another unit
	// carries: the databases of barrier-isolated tenants share the system
	// store under their namespace prefixes, and their tenant's unit holds
	// them. The unit neither captures, counts toward its emptiness, nor
	// restores a record under one (through StoreKey when it is set). No
	// prefix is empty.
	Exclude [][]byte
	// Dedicated lists the unit's databases served from their own dedicated
	// local store rather than from Store or Shard. No part carries them,
	// so a capture or restore whose selection covers one is refused with
	// BackupDedicatedStoreError rather than completing without its data.
	Dedicated []string
	// Vectors names vector namespaces the unit's tenant holds in the
	// node's vector store, which sits beside Store and Shard in a store of
	// its own. A vector namespace belongs to the tenant, not to one
	// database: a whole-unit capture carries the tenant's namespaces
	// through VectorPart, and one without a VectorPart is refused with
	// BackupVectorStoreError rather than completing without the tenant's
	// acknowledged vectors. A whole-unit restore onto a unit that lists
	// one is refused as not empty.
	Vectors []string
	// VectorPart, when set, is the unit's fourth part: the tenant's
	// namespaces in the node's vector store, exported inside the backup's
	// write fence with the unit's other parts and sealed with them under
	// the unit's envelope key, and imported (its indexes rebuilt) by a
	// whole-unit restore. A database selection does not carry it.
	VectorPart StandaloneVectorPart
	// Shard, when set, is the unit's second part: an isolated tenant's
	// databases live on that tenant's own in-process Raft host, captured
	// through its shard snapshot export and restored through its import. A
	// unit with a shard part is captured whole, unless the request names
	// databases of it: then a shard implementing StandaloneShardDatabases
	// gives only those databases' keys (Unit.Databases lists what it holds,
	// DatabasePrefix where each sits).
	Shard StandaloneShardUnit
	// Created marks a tenant unit the sources call created for this
	// restore. A tenant unit's emptiness is its existence: a tenant that
	// already exists on the target is not empty, whatever its parts hold
	// (a fresh tenant host writes its own bootstrap records), and only a
	// tenant this restore creates is empty.
	Created bool
	// Discard removes a tenant this restore created (its home store, its
	// tenant host and its registration), so a unit whose parts do not all
	// restore leaves nothing of that tenant behind. It is set with Created.
	Discard func(ctx context.Context) error
	// Catalog, when set, is the unit's catalog record: a tenant unit's
	// TenantInfo in the node's tenant catalog, which lives in the system
	// store and so in no part of the tenant unit. A capture carries the
	// record as the unit's third part, and a restore writes it back once the
	// other parts are in, so a tenant an online restore creates is a tenant
	// of the target -- its catalog answers it and its keys resolve -- and
	// not only a home store.
	Catalog StandaloneUnitCatalog
	// Watermark, when set, keeps the revision counter of an engine over
	// Store ahead of the records a restore imports beneath it, so a
	// database restore onto a running engine never leaves restored records
	// at revisions the engine issues again.
	Watermark *StandaloneStoreWatermark
	// LeaseTable marks a Store that holds the lease table (pkg/lease) of
	// the engine over it. A database selection then carries the bindings
	// of its keys and the leases they name, and a restore gives those
	// leases new ids above the target's sequence; Watermark.Reload has the
	// running lessor take them up.
	LeaseTable bool
	// LeaseRef, when set with LeaseTable, rewrites the lease id a stored
	// record's value carries through rebind (mvcc.RebindStoredLease): a
	// key's metadata names its lease, and a client revokes the id it reads
	// back. A database selection's restore maps each id to the new id its
	// lease took, and an id it did not restore to no lease, so no restored
	// key names a lease of the target's own.
	LeaseRef func(stored, value []byte, rebind func(old int64) int64) ([]byte, error)
	// LeaseOwner, when set with LeaseTable, renames a stored record of a
	// lease ownership record (LeaseOwnerKeyPrefix) to the name its lease's
	// new id gives it: owner reports whether stored is such a record, and
	// live is false for one whose lease the restore does not bring (an
	// earlier revision of a revoked lease's record), which the restore
	// leaves out. A database selection of such a source carries its
	// databases' ownership records with their leases, so a restored lease
	// still belongs to its database; under its old name a record could
	// overwrite the record of the target's own lease of that id.
	LeaseOwner func(stored []byte, rebind func(old int64) int64) (renamed []byte, owner, live bool, err error)
}

// StandaloneStoreWatermark is the revision bookkeeping of an engine whose
// records sit in a unit's Store. Of gives a stored record's revision (false
// for a record of none, an error for a value the engine cannot read); Stage writes into the import batch the counter
// that covers highest; Reload, when set, has the running engine take that
// counter up once the batch is in, while the restore still holds the fence.
type StandaloneStoreWatermark struct {
	Of     func(key, value []byte) (int64, bool, error)
	Stage  func(stg storage.Storage, batch storage.Batch, highest int64) error
	Reload func() error
	// Floors, when set, reports the compaction floors that cover a
	// database selection's keyspace prefixes, as floor records of the
	// engine (the selection's own records leave them out: no logical key
	// names them). StageFloor writes such a record into the import batch,
	// never below the floor the target holds, and answers false for any
	// other record. Reload takes the floors up with the counter, so a read
	// below a restored floor is refused as it was on the source.
	Floors     func(r storage.Reader, prefixes [][]byte, emit func(key, value []byte)) error
	StageFloor func(stg storage.Storage, batch storage.Batch, key, value []byte) (bool, error)
}

// StandaloneUnitCatalog reads and recreates a unit's catalog record.
type StandaloneUnitCatalog interface {
	// ReadRecord returns the unit's record, or nil when the catalog holds
	// none.
	ReadRecord(ctx context.Context) ([]byte, error)
	// RestoreRecord writes record back as the unit's record. A catalog that
	// already holds the unit's record (a boot restore's system unit brought
	// it back) keeps it.
	RestoreRecord(ctx context.Context, record []byte) error
}

// StandaloneUnitCatalogCreator is a unit catalog that writes the record of
// a tenant the restore created and confirms the record is the unit's own.
// RestoreRecord keeps a record the catalog already holds; for a created
// tenant that record can only be another create's of the same id, which
// won the id after the restore's claim check, so CreateRecord fails with
// ErrUnitRecordHeld and the restore is refused rather than handing the
// restored data to that tenant.
type StandaloneUnitCatalogCreator interface {
	CreateRecord(ctx context.Context, record []byte) error
}

// ErrUnitRecordHeld reports that the catalog holds a record for the unit
// other than the one the restore wrote.
var ErrUnitRecordHeld = errors.New("the catalog holds another record for the unit")

// StandaloneUnitCatalogRemover is a unit catalog that takes back record, the
// one a restore wrote, and refuses when the catalog holds another by then: a restore that created its tenant and then fails after
// the record is in (opening the restored databases) removes it, so the
// failed restore leaves no tenant in the target's catalog.
type StandaloneUnitCatalogRemover interface {
	RemoveRecord(ctx context.Context, record []byte) error
}

// StandaloneShardRevert is a unit's second part whose import commits on its
// own, outside the unit's home-store batch: a barrier-isolated tenant's
// databases written into the node's shared system store. When a later step
// of the same restore fails -- the home batch, the revision watermark, the
// catalog record or opening the databases -- RevertImport deletes every
// record that import wrote, so the shared store holds nothing of the failed
// restore.
type StandaloneShardRevert interface {
	RevertImport(ctx context.Context) error
}

// StandaloneShardUnit is a unit held on a tenant host's shard. The export
// is taken inside the provider's write fence, or pinned there and streamed
// after it (StandaloneShardPinner); the import writes through the
// target tenant's state machine, so the data lands under the target's own
// barrier.
type StandaloneShardUnit interface {
	// ExportSnapshot returns the shard's snapshot stream.
	ExportSnapshot(ctx context.Context) ([]byte, error)
	// ImportSnapshot loads a snapshot stream into the shard.
	ImportSnapshot(ctx context.Context, data []byte) error
}

// StandaloneShardPinner is a shard part whose capture can be pinned.
// PinExport, called inside the capture's write fence, fixes the shard's
// state at that point -- its snapshot prepared when snapshot is set, its
// records pinned -- and returns a shard part whose ExportSnapshot and
// ReadPrefixes read only that state. The capture releases the fence once
// every unit is pinned and streams the export after, so writes proceed
// while it streams and none made after the pin joins the backup.
type StandaloneShardPinner interface {
	PinExport(ctx context.Context, snapshot bool) (StandaloneShardPin, error)
}

// StandaloneShardPin is a shard part pinned at a capture's point. Close
// releases what the pin holds.
type StandaloneShardPin interface {
	StandaloneShardUnit
	Close() error
}

// ShardKeyValue is one key of a shard's keyspace and its value.
type ShardKeyValue struct {
	Key   []byte
	Value []byte
}

// StandaloneShardDatabases is a shard part that can be captured and
// restored one database at a time: a request naming databases of a unit
// whose shard implements it captures only the keys under those databases'
// prefixes (the source's DatabasePrefix) and restores them by writing the
// keys into the target shard, which keeps everything else it holds.
type StandaloneShardDatabases interface {
	// ReadPrefixes returns every key under any of prefixes, with its value.
	ReadPrefixes(ctx context.Context, prefixes [][]byte) ([]ShardKeyValue, error)
	// WriteKeys writes kvs into the shard.
	WriteKeys(ctx context.Context, kvs []ShardKeyValue) error
}

// StandaloneShardKeys is implemented by a shard part whose records carry
// their keys as stored beneath an MVCC engine rather than as the logical
// keys a database's prefixes apply to: SelectionKey maps a stored key to
// its logical key (false for a record of no single key), so a restore that
// names databases keeps the records it selects.
// StandaloneShardFloors is a shard part over an MVCC store whose database
// selection carries the compaction floors covering the selected prefixes.
// FloorPrefix reports whether a record the part returned is such a floor,
// and the prefix it covers: a database-selective restore keeps a floor
// whose prefix sits under the restored selection, and the part's WriteKeys
// stages it never below the target's own floor.
type StandaloneShardFloors interface {
	FloorPrefix(stored []byte) ([]byte, bool)
}

type StandaloneShardKeys interface {
	SelectionKey(stored []byte) ([]byte, bool)
}

// StandaloneUnitCapture is one unit's logical dump.
type StandaloneUnitCapture struct {
	Unit BackupUnit
	// Listed is the unit's databases at the capture's cut.
	Listed []string
	Data   []byte
	// KeyAtCut reports that the provider resolved the tenant unit's key
	// under the capture's write fence, with its data: Key is then the
	// key the unit is held under (nil: the operator envelope), whatever
	// the tenant's policy was before or after the cut.
	KeyAtCut bool
	Key      *TenantUnitKey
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
// ShardSnapshotProvider: it captures and restores a node's units by name.
type StandaloneUnitProvider interface {
	// Units lists every unit the node holds, system first, tenants sorted.
	Units(ctx context.Context) ([]BackupUnit, error)
	// Capture takes one consistent point across the named units, or across
	// every unit the node holds when units is nil. The capture holds the
	// units' records as plaintext and checks no permission: the caller must
	// authorise access to every unit it names, and to all of the node's
	// units when it names none.
	Capture(ctx context.Context, units []BackupUnit) (*StandaloneCapture, error)
	// RestoreUnit imports a unit's logical dump into the target unit, which
	// must hold no record; the target re-encrypts under its own barrier.
	RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) error
	// CheckRestoreTargets refuses, before anything is imported, a restore
	// whose target units (and, with audit set, the audit trail) are not all
	// empty; a unit the node does not hold yet is empty.
	CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error
	// RestoreAudit writes the captured audit trail prefix to the target's
	// trail file, which must be empty.
	RestoreAudit(ctx context.Context, data []byte) error
}

// LocalUnitProvider is the StandaloneUnitProvider of a standalone node.
type LocalUnitProvider struct {
	fence BackupFence
	// sources lists the node's units; with create set it also creates
	// (under the target's own barrier) a tenant unit that does not exist.
	sources   func(ctx context.Context, create []BackupUnit) ([]StandaloneUnitSource, error)
	auditPath string
	// serial is held by Capture across its fenced snapshot and by
	// RestoreUnit across its whole import, so a capture never sees a unit
	// half restored. Restore's own writes do not pass the write fence.
	serial *sync.Mutex
	// onCaptureWait, when set (tests), runs as Capture is about to wait
	// for serial.
	onCaptureWait func()
	// tenantKeys resolves a strict tenant's unit key; nil holds every
	// tenant unit under the operator envelope.
	tenantKeys TenantUnitKeyFunc
	// tenantKeyrings brings a unit's carried keyring onto a node that
	// holds no barrier for its tenant (StandaloneTenantKeyrings); nil
	// imports none.
	tenantKeyrings func(ctx context.Context, u BackupUnit) error
	// claims, when set, refuses a tenant unit the node has no unit for
	// whose id is claimed on it all the same (a catalog record or records
	// in the shared store), so a multi-unit restore's preflight finds the
	// collision before it imports any unit.
	claims func(ctx context.Context, unit BackupUnit) error
}

// WithClaimCheck has CheckRestoreTargets refuse, through claims, a tenant
// unit the node would create for the restore whose id is already claimed.
func (p *LocalUnitProvider) WithClaimCheck(claims func(ctx context.Context, unit BackupUnit) error) *LocalUnitProvider {
	p.claims = claims
	return p
}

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

// UnitKeyHolderTenant is backupManifestUnit.KeyHolder for a unit whose DEK
// is wrapped by its tenant's own barrier key: a strict-isolation tenant's
// unit (owner decision DS-11434). The operator's keywrap key never wraps
// that DEK, so the operator key alone does not open the unit.
const UnitKeyHolderTenant = "tenant"

// TenantUnitKey is the key a strict-isolation or self-managed tenant's
// backup unit is held under: its tenant barrier. Wrap and Unwrap seal a unit
// DEK; KeyID names the key (never its material) for the backup's manifest.
//
// Keyring is the barrier's sealed root-key blob (StorageBarrier.
// ExportSealedBlob) when the tenant's own key material seals it (a
// self-managed barrier), so the unit carries the tenant's keyring still
// sealed and a node without the tenant's keys can import it (ruling 1888).
// It is nil for a system-managed barrier, whose blob is sealed under the
// node's system barrier: carrying that would hand the operator's key the
// tenant keyring.
type TenantUnitKey struct {
	KeyID   string
	Wrap    func(dek []byte) ([]byte, error)
	Unwrap  func(wrapped []byte) ([]byte, error)
	Keyring []byte
}

// TenantUnitKeyFunc returns tenantID's key when the tenant's effective
// isolation is strict, nil when it is not. A strict tenant whose key the
// node cannot use (its barrier sealed or absent) is an error.
type TenantUnitKeyFunc func(ctx context.Context, tenantID string) (*TenantUnitKey, error)

// StandaloneTenantKeyrings is implemented by a StandaloneUnitProvider that
// can take a carried tenant keyring (BackupUnit.Keyring, ruling 1888).
// ImportTenantKeyring does nothing when the node holds a barrier for u's
// tenant. Otherwise it registers the barrier at a fresh pool assignment and
// imports the keyring still sealed; only the tenant's own credential
// unseals it, and a restore carries none yet, so the unit's key stays shut:
// it then reverses the registration (the restore's discard) and refuses with
// BackupTenantKeyUnavailableError before any import.
type StandaloneTenantKeyrings interface {
	ImportTenantKeyring(ctx context.Context, u BackupUnit) error
}

// WithTenantKeyrings sets the hook that imports a unit's carried keyring
// (StandaloneTenantKeyrings) and returns p.
func (p *LocalUnitProvider) WithTenantKeyrings(fn func(ctx context.Context, u BackupUnit) error) *LocalUnitProvider {
	p.tenantKeyrings = fn
	return p
}

// ImportTenantKeyring implements StandaloneTenantKeyrings.
func (p *LocalUnitProvider) ImportTenantKeyring(ctx context.Context, u BackupUnit) error {
	if p.tenantKeyrings == nil || len(u.Keyring) == 0 {
		return nil
	}
	return p.tenantKeyrings(ctx, u)
}

// StandaloneTenantKeys is implemented by a StandaloneUnitProvider whose
// tenants can be strict: the backup asks it for each tenant unit's key.
type StandaloneTenantKeys interface {
	TenantKey(ctx context.Context, tenantID string) (*TenantUnitKey, error)
}

// WithTenantKeys resolves strict tenants' unit keys through keys.
func (p *LocalUnitProvider) WithTenantKeys(keys TenantUnitKeyFunc) *LocalUnitProvider {
	p.tenantKeys = keys
	return p
}

// TenantKey implements StandaloneTenantKeys: nil (no strict tenant) when
// no key source is attached.
func (p *LocalUnitProvider) TenantKey(ctx context.Context, tenantID string) (*TenantUnitKey, error) {
	if p.tenantKeys == nil {
		return nil, nil
	}
	return p.tenantKeys(ctx, tenantID)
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

// Capture opens one snapshot per unit inside one fence, records the audit
// trail offset there, releases the fence and reads every unit outside it.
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
	// trail is the audit trail file, nil when the node has none, and offset
	// its size at the cut.
	trail  *os.File
	offset int64
}

// cutUnit is one unit at the cut. src.Unit.Databases is the selection, and
// listed every database the unit holds.
type cutUnit struct {
	src    StandaloneUnitSource
	listed []string
	// snap is the store part's snapshot, nil for a unit without a store.
	snap storage.Snapshot
	// pin is the shard part's point, read once the fence is released, and
	// shard the part of a shard that cannot be pinned, exported under it.
	pin     StandaloneShardPin
	shard   []byte
	catalog []byte
	vectors []byte
	// key is the unit's key when keyAtCut reports it was resolved here.
	key      *TenantUnitKey
	keyAtCut bool
}

// cut opens a snapshot of every captured unit and the audit trail while it
// holds the fence, and releases the fence on every return.
func (p *LocalUnitProvider) cut(ctx context.Context, units []BackupUnit) (_ *captureCut, err error) {
	// serial is taken before the units are listed: a restore holds it until
	// its unit is complete, so a capture never lists a unit half restored.
	if p.onCaptureWait != nil {
		p.onCaptureWait()
	}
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
		if err := p.readRecordAndKey(ctx, &c.units[i]); err != nil {
			return nil, err
		}
	}
	for i := range c.units {
		if err := c.units[i].open(ctx); err != nil {
			return nil, err
		}
	}
	if c.trail, c.offset, err = openTrail(p.auditPath); err != nil {
		return nil, err
	}
	// A whole unit's vector namespaces are read inside the fence, so the
	// vector part is the same cut as the store and shard parts.
	selected := make([]StandaloneUnitSource, len(c.units))
	for i, u := range c.units {
		selected[i] = u.src
	}
	vectorParts, err := exportVectorParts(ctx, selected)
	if err != nil {
		return nil, err
	}
	for i, part := range vectorParts {
		c.units[i].vectors = part
	}
	return c, nil
}

// readRecordAndKey reads a unit's catalog record and resolves its key at the
// cut, with its data.
func (p *LocalUnitProvider) readRecordAndKey(ctx context.Context, u *cutUnit) (err error) {
	// The fence holds every write that changes a tenant's settings, so the
	// unit never carries settings older (or newer) than the data beside
	// them. The read is a plain read through the node's services, which the
	// fence's write hold admits.
	if u.src.Catalog != nil {
		if u.catalog, err = u.src.Catalog.ReadRecord(ctx); err != nil {
			return &BackupCreateError{Err: fmt.Errorf("unit %s: catalog record: %w", u.src.Unit.Name(), err)}
		}
	}
	// The fence also holds every write that changes the tenant's isolation
	// policy or the cluster floor, so a strict tenant's data is never sealed
	// under the operator envelope by a policy read before or after it
	// (DS-11434).
	if u.src.Unit.Kind != BackupUnitTenant || p.tenantKeys == nil {
		return nil
	}
	key, err := p.tenantKeys(ctx, u.src.Unit.TenantID)
	if err != nil {
		var unavailable *BackupTenantKeyUnavailableError
		if !errors.As(err, &unavailable) {
			err = &BackupTenantKeyUnavailableError{TenantID: u.src.Unit.TenantID, Err: err}
		}
		return err
	}
	if key != nil && (key.Wrap == nil || key.Unwrap == nil) {
		return &BackupTenantKeyUnavailableError{TenantID: u.src.Unit.TenantID}
	}
	u.key, u.keyAtCut = key, true
	return nil
}

// open fixes the point of the unit's shard part and opens its store's
// snapshot. The caller holds the fence.
func (u *cutUnit) open(ctx context.Context) error {
	name := u.src.Unit.Name()
	if pinner, ok := u.src.Shard.(StandaloneShardPinner); ok {
		// Only the shard's point is fixed under the fence; its export
		// streams from the pin once the fence is released.
		pin, err := pinner.PinExport(ctx, len(u.src.Unit.Databases) == 0)
		if err != nil {
			return &BackupCreateError{Err: fmt.Errorf("unit %s: %w", name, err)}
		}
		u.pin = pin
	} else if u.src.Shard != nil {
		data, err := exportShard(ctx, u.src, u.listed)
		if err != nil {
			return &BackupCreateError{Err: fmt.Errorf("unit %s: %w", name, err)}
		}
		u.shard = data
	}
	if u.src.Store == nil {
		return nil
	}
	snap, err := u.src.Store.Snapshot()
	if err != nil {
		return fmt.Errorf("unit %s: open its snapshot: %w", name, err)
	}
	u.snap = snap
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
			return nil, &BackupCreateError{Err: fmt.Errorf("the node holds no unit %s: %w", name, &BackupUnitNotFoundError{Unit: name})}
		}
		if taken[name] {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s is requested twice", name)}
		}
		taken[name] = true
		listed := src.Unit.Databases
		for _, db := range u.Databases {
			if !slices.Contains(listed, db) {
				return nil, &BackupCreateError{Err: fmt.Errorf("unit %s holds no database %q: %w", name, db, &BackupUnitNotFoundError{Unit: name + "/" + db})}
			}
		}
		src.Unit.Databases = u.Databases
		if _, err := unitPrefixes(src); err != nil {
			return nil, &BackupCreateError{Err: err}
		}
		if len(u.Databases) > 0 && !selectsDatabases(src) {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s cannot select databases", name)}
		}
		if err := refuseDedicated(src); err != nil {
			return nil, err
		}
		if err := refuseVectors(src); err != nil {
			return nil, err
		}
		out = append(out, cutUnit{src: src, listed: listed})
	}
	return out, nil
}

// openTrail opens the audit trail file at path and returns its size, or no
// file when path is empty or nothing was written there yet. The capture
// reads the file opened here, so a trail replaced after the cut does not
// reach the backup.
func openTrail(path string) (*os.File, int64, error) {
	if path == "" {
		return nil, 0, nil
	}
	f, err := os.OpenInRoot(filepath.Dir(path), filepath.Base(path))
	if errors.Is(err, os.ErrNotExist) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, fmt.Errorf("open the audit trail: %w", err)
	}
	fi, err := f.Stat()
	if err == nil && !fi.Mode().IsRegular() {
		err = fmt.Errorf("%s is not a regular file", path)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("open the audit trail: %w", errors.Join(err, f.Close()))
	}
	return f, fi.Size(), nil
}

// read dumps every unit of the cut and the audit trail up to its offset.
func (c *captureCut) read(ctx context.Context) (*StandaloneCapture, error) {
	out := &StandaloneCapture{AuditOffset: c.offset, Units: make([]StandaloneUnitCapture, 0, len(c.units))}
	for _, u := range c.units {
		unit, err := u.read(ctx)
		if err != nil {
			return nil, err
		}
		out.Units = append(out.Units, unit)
	}
	if c.offset > 0 {
		out.Audit = make([]byte, c.offset)
		if _, err := io.ReadFull(c.trail, out.Audit); err != nil {
			return nil, fmt.Errorf("read the audit trail up to offset %d: %w", c.offset, err)
		}
	}
	return out, nil
}

// read dumps the unit's store and streams its pinned shard part, and frames
// them with the parts the cut read under the fence.
func (u *cutUnit) read(ctx context.Context) (StandaloneUnitCapture, error) {
	if u.pin != nil {
		pinned := u.src
		pinned.Shard = u.pin
		data, err := exportShard(ctx, pinned, u.listed)
		if err != nil {
			return StandaloneUnitCapture{}, &BackupCreateError{Err: fmt.Errorf("unit %s: %w", u.src.Unit.Name(), err)}
		}
		u.shard = data
	}
	var storePart []byte
	if u.snap != nil {
		var err error
		if storePart, err = dumpUnit(ctx, u.snap, u.src); err != nil {
			return StandaloneUnitCapture{}, err
		}
	}
	return StandaloneUnitCapture{
		Unit: u.src.Unit, Listed: u.listed, Data: encodeUnitParts(storePart, u.shard, u.catalog, u.vectors),
		KeyAtCut: u.keyAtCut, Key: u.key,
	}, nil
}

// close releases the snapshots, the shard pins and the trail file the cut opened.
func (c *captureCut) close() error {
	var errs []error
	for _, u := range c.units {
		if u.pin != nil {
			if err := u.pin.Close(); err != nil {
				errs = append(errs, fmt.Errorf("unit %s: close its shard's pin: %w", u.src.Unit.Name(), err))
			}
		}
		if u.snap == nil {
			continue
		}
		if err := u.snap.Close(); err != nil {
			errs = append(errs, fmt.Errorf("unit %s: close its snapshot: %w", u.src.Unit.Name(), err))
		}
	}
	if c.trail != nil {
		if err := c.trail.Close(); err != nil {
			errs = append(errs, fmt.Errorf("close the audit trail: %w", err))
		}
	}
	return errors.Join(errs...)
}

// RestoreUnit imports data into the target unit, refusing a target that
// holds any record in the restored scope.
func (p *LocalUnitProvider) RestoreUnit(ctx context.Context, unit BackupUnit, data []byte) (err error) {
	p.serial.Lock()
	defer p.serial.Unlock()
	if unit.Kind == BackupUnitTenant {
		_, _, record, _, derr := decodeUnitParts(data)
		if derr != nil {
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", unit.Name(), derr)}
		}
		unit.Record = record
	}
	srcs, err := p.sources(ctx, []BackupUnit{unit})
	if err != nil {
		return err
	}
	for _, src := range srcs {
		if src.Unit.Name() == unit.Name() {
			// A tenant already on the target keeps its own isolation: a
			// unit captured from a tenant whose databases sat elsewhere
			// (its own tenant host, or the shared store) does not fit it.
			if unit.Kind == BackupUnitTenant && !src.Created && unit.SharedStore != src.Unit.SharedStore {
				return &RestoreTargetNotEmptyError{Unit: unit.Name()}
			}
			return restoreSource(ctx, src, unit.Databases, data, p.fence)
		}
	}
	return &BackupUnitNotFoundError{Unit: unit.Name()}
}

// restoreSource imports data into src, the target of a unit restore that
// selects databases (all of them when empty). A tenant the sources call
// created for this restore is removed again on any failure from here on --
// the dedicated-store refusal, the fence, the import or the catalog record
// -- so a restore that does not complete leaves no tenant behind and a retry
// finds the target empty.
func restoreSource(ctx context.Context, src StandaloneUnitSource, databases []string, data []byte, fence BackupFence) (err error) {
	if src.Created && src.Discard != nil {
		defer func() {
			if err != nil {
				err = discardCreated(ctx, src, err)
			}
		}()
	}
	src.Unit.Databases = databases
	if _, err := unitPrefixes(src); err != nil {
		return &BackupRestoreError{Err: err}
	}
	if err := refuseDedicated(src); err != nil {
		return err
	}
	return loadUnit(ctx, src, data, fence)
}

// discardCreatedTimeout bounds the removal of a tenant a failed restore
// created; the removal runs even when the request's context is cancelled.
const discardCreatedTimeout = time.Minute

// discardCreated removes the tenant src's restore created after the restore
// failed with cause. It runs detached from ctx's cancellation (a cancelled
// request is a failed restore that must still clean up), bounded by its own
// timeout, and returns cause, or cause joined with the removal's failure.
func discardCreated(ctx context.Context, src StandaloneUnitSource, cause error) error {
	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), discardCreatedTimeout)
	defer cancel()
	if derr := src.Discard(dctx); derr != nil {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w (discarding the created tenant: %w)", src.Unit.Name(), cause, derr)}
	}
	return cause
}

// refuseNonemptyAudit refuses a target whose audit trail file holds a
// record: a full restore brings back the source's trail, or none, and never
// leaves the target's own trail beside the restored data.
func (p *LocalUnitProvider) refuseNonemptyAudit() error {
	if p.auditPath == "" {
		return nil
	}
	f, err := openAuditTarget(p.auditPath, os.O_RDONLY)
	if err != nil || f == nil {
		return err
	}
	fi, err := f.Stat()
	_ = f.Close()
	if err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("audit trail: %w", err)}
	}
	if fi.Size() > 0 {
		return &RestoreTargetNotEmptyError{Unit: "audit"}
	}
	return nil
}

// RestoreAudit writes the captured audit trail prefix byte-for-byte. A
// source without a trail (empty data) writes nothing, and still refuses a
// target trail that is not empty.
func (p *LocalUnitProvider) RestoreAudit(_ context.Context, data []byte) error {
	if len(data) == 0 {
		return p.refuseNonemptyAudit()
	}
	if p.auditPath == "" {
		return &BackupRestoreError{Err: errors.New("target node has no audit trail")}
	}
	f, err := openAuditTarget(p.auditPath, os.O_WRONLY|os.O_CREATE)
	if err != nil {
		return err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("audit trail: %w", err)}
	} else if fi.Size() > 0 {
		return &RestoreTargetNotEmptyError{Unit: "audit"}
	}
	if _, err := f.Write(data); err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("audit trail: %w", err)}
	}
	if err := f.Sync(); err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("audit trail: %w", err)}
	}
	return f.Close()
}

// openAuditTarget opens the audit trail file at path confined to its own
// directory (an os.Root), so neither a symlinked trail file nor a ".."
// component reaches a file outside that directory: an open that would is
// refused. With flag read-only, a trail file that does not exist yet
// returns (nil, nil).
func openAuditTarget(path string, flag int) (*os.File, error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, &BackupRestoreError{Err: fmt.Errorf("audit trail directory: %w", err)}
	}
	defer root.Close()
	f, err := root.OpenFile(filepath.Base(path), flag, 0o600)
	if err != nil {
		if flag&os.O_CREATE == 0 && errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		return nil, &BackupRestoreError{Err: fmt.Errorf("audit trail: %w", err)}
	}
	return f, nil
}

// CheckRestoreTargets implements StandaloneUnitProvider. It creates
// nothing: a unit the node does not hold yet is empty.
func (p *LocalUnitProvider) CheckRestoreTargets(ctx context.Context, units []BackupUnit, audit bool) error {
	if audit {
		if err := p.refuseNonemptyAudit(); err != nil {
			return err
		}
	}
	srcs, err := p.sources(ctx, nil)
	if err != nil {
		return err
	}
	byName := make(map[string]StandaloneUnitSource, len(srcs))
	for _, src := range srcs {
		byName[src.Unit.Name()] = src
	}
	for _, u := range units {
		src, ok := byName[u.Name()]
		if !ok {
			// A unit the restore creates: its id must be free on the
			// node, checked here with every other unit's, before the
			// first import.
			if u.Kind == BackupUnitTenant && p.claims != nil {
				if err := p.claims(ctx, u); err != nil {
					return err
				}
			}
			continue
		}
		src.Unit.Databases = u.Databases
		if _, err := unitPrefixes(src); err != nil {
			return &BackupRestoreError{Err: err}
		}
		empty, err := unitEmpty(ctx, src)
		if err != nil {
			return err
		}
		if !empty {
			return &RestoreTargetNotEmptyError{Unit: u.Name()}
		}
	}
	return nil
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
	return outermost(all), nil
}

// outermost returns prefixes in key order without those under another. A
// prefix sorts directly before every prefix under it.
func outermost(prefixes [][]byte) [][]byte {
	sorted := slices.SortedFunc(slices.Values(prefixes), bytes.Compare)
	var kept [][]byte
	for _, prefix := range sorted {
		if len(kept) == 0 || !bytes.HasPrefix(prefix, kept[len(kept)-1]) {
			kept = append(kept, prefix)
		}
	}
	return kept
}

// scopePrefixes is unitPrefixes of a unit whose scope was checked when its
// capture or restore began. An unknown scope covers no key.
func scopePrefixes(src StandaloneUnitSource) [][]byte {
	prefixes, err := unitPrefixes(src)
	if err != nil {
		return nil
	}
	return prefixes
}

// LeaseOwnerKeyPrefix roots the ownership records of namespaced leases
// (pkg/server namespaced_lease.go): LeaseOwnerKeyPrefix + namespace + lease
// id, attached to the lease it names.
const LeaseOwnerKeyPrefix = InternalKeyPrefixSystem + "lease-owner/"

// StandaloneShardLeaseOwners marks a shard whose WriteKeys renames each
// lease ownership record (LeaseOwnerKeyPrefix) and its binding to the new
// id its lease takes. Only such a shard is given the records: under its old
// name a record could overwrite the record of the target's own lease of
// that id.
type StandaloneShardLeaseOwners interface {
	RenamesLeaseOwners() bool
}

// shardPrefixes returns unitPrefixes for a shard's records, with the
// ownership records of the selected databases' leases when the shard
// renames them (StandaloneShardLeaseOwners): they sit outside every
// database's namespace, and a lease restored without its record belongs to
// no database (#1777).
func shardPrefixes(src StandaloneUnitSource) [][]byte {
	out := scopePrefixes(src)
	if len(src.Unit.Databases) == 0 {
		return out
	}
	// The selected databases' drop-fence markers sit in the shard that
	// holds their data (see selected); each key ends in its namespace's
	// separator, so as a prefix it selects that marker alone.
	out = append(out, fenceMarkerKeys(src)...)
	if lo, ok := src.Shard.(StandaloneShardLeaseOwners); !ok || !lo.RenamesLeaseOwners() {
		return out
	}
	return append(out, ownerPrefixes(src)...)
}

// fenceMarkerKeys returns the drop-fence marker key (DropFenceKey) of each
// database src's selection names.
func fenceMarkerKeys(src StandaloneUnitSource) [][]byte {
	out := make([][]byte, 0, len(src.Unit.Databases))
	for _, db := range src.Unit.Databases {
		out = append(out, []byte(DropFenceKey(src.Unit.TenantID, db)))
	}
	return out
}

// LeaseOwnerKey returns the logical key of the ownership record of lease
// id held by namespace ns (LeaseOwnerKeyPrefix + ns + id).
func LeaseOwnerKey(ns string, id int64) []byte {
	return []byte(LeaseOwnerKeyPrefix + ns + strconv.FormatInt(id, 10))
}

// LeaseOwnerID parses a lease ownership record's logical key: the
// namespace that owns the lease and the lease's id.
func LeaseOwnerID(key []byte) (ns string, id int64, ok bool) {
	if !bytes.HasPrefix(key, []byte(LeaseOwnerKeyPrefix)) {
		return "", 0, false
	}
	rest := string(key[len(LeaseOwnerKeyPrefix):])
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

// SplitLeaseOwnerBindings separates the lease-table bindings of lease
// ownership records from the other lease-table records. An ownership
// record's key names its lease's id, which a restore changes, so its
// binding is staged under the new name (StageLeaseOwnerBindings) rather
// than as captured.
func SplitLeaseOwnerBindings(recs []lease.Record) (rest, owners []lease.Record) {
	for _, rec := range recs {
		if bound, ok := lease.BoundKey(rec.Key); ok {
			if _, _, owner := LeaseOwnerID(bound); owner {
				owners = append(owners, rec)
				continue
			}
		}
		rest = append(rest, rec)
	}
	return rest, owners
}

// StageLeaseOwnerBindings stages each ownership record binding of owners
// (SplitLeaseOwnerBindings) under the name its lease's new id gives the
// record, bound to that id. A binding whose lease the restore does not
// bring is refused: the record would belong to no restored lease.
func StageLeaseOwnerBindings(w lease.Writer, owners []lease.Record, rebind func(old int64) int64) error {
	for _, rec := range owners {
		bound, _ := lease.BoundKey(rec.Key)
		ns, old, _ := LeaseOwnerID(bound)
		nid := rebind(old)
		if nid == 0 {
			return fmt.Errorf("lease ownership record %q names a lease the restore does not hold", bound)
		}
		b := lease.BindingRecord(LeaseOwnerKey(ns, nid), nid)
		if err := w.Set(b.Key, b.Value); err != nil {
			return err
		}
	}
	return nil
}

// leaseOwners reports whether a database selection of src carries the
// ownership records of its databases' leases: the source renames them
// (LeaseOwner) to the new ids their leases take.
func leaseOwners(src StandaloneUnitSource) bool {
	return leaseSelection(src) && src.LeaseOwner != nil
}

// ownerPrefixes returns the logical key prefixes of the ownership records
// of the selected databases' leases.
func ownerPrefixes(src StandaloneUnitSource) [][]byte {
	var out [][]byte
	for _, db := range src.Unit.Databases {
		for _, p := range src.DatabasePrefix(db) {
			out = append(out, append([]byte(LeaseOwnerKeyPrefix), p...))
		}
	}
	return out
}

// selectsDatabases reports whether src can be captured and restored one
// database at a time: it knows where a database's keys sit, and a shard
// part, when it has one, can read and write those keys alone.
func selectsDatabases(src StandaloneUnitSource) bool {
	if src.DatabasePrefix == nil {
		return false
	}
	if src.Shard == nil {
		return true
	}
	_, ok := src.Shard.(StandaloneShardDatabases)
	return ok
}

// exportShard captures src's shard part: the whole snapshot, or, for a
// unit scoped to databases, only those databases' keys.
func exportShard(ctx context.Context, src StandaloneUnitSource, listed []string) ([]byte, error) {
	dbs, canSelect := src.Shard.(StandaloneShardDatabases)
	canSelect = canSelect && src.DatabasePrefix != nil
	if len(src.Unit.Databases) == 0 {
		snapshot, err := src.Shard.ExportSnapshot(ctx)
		if err != nil || !canSelect || len(listed) == 0 {
			return snapshot, err
		}
		// The snapshot is opaque, so a whole capture of a shard that can
		// select databases also records its databases' keys: a restore
		// that names databases takes them from these.
		whole := src
		whole.Unit.Databases = listed
		records, err := readShardRecords(ctx, dbs, shardPrefixes(whole))
		if err != nil {
			return nil, err
		}
		var buf bytes.Buffer
		buf.WriteString(shardWholeMarker)
		writeUvarintBytes(&buf, snapshot)
		buf.Write(records)
		return buf.Bytes(), nil
	}
	if !canSelect {
		return nil, fmt.Errorf("unit %s cannot select databases", src.Unit.Name())
	}
	records, err := readShardRecords(ctx, dbs, shardPrefixes(src))
	if err != nil {
		return nil, err
	}
	// The marker keeps the part non-empty (loadUnit refuses a shard unit
	// without one) and tells it apart from a whole shard snapshot.
	return append([]byte(shardDatabasesMarker), records...), nil
}

// readShardRecords reads every key under prefixes from the shard, in key
// order, as uvarint-length key/value records.
func readShardRecords(ctx context.Context, dbs StandaloneShardDatabases, prefixes [][]byte) ([]byte, error) {
	kvs, err := dbs.ReadPrefixes(ctx, prefixes)
	if err != nil {
		return nil, err
	}
	sort.Slice(kvs, func(i, j int) bool { return bytes.Compare(kvs[i].Key, kvs[j].Key) < 0 })
	var buf bytes.Buffer
	for _, kv := range kvs {
		writeUvarintBytes(&buf, kv.Key)
		writeUvarintBytes(&buf, kv.Value)
	}
	return buf.Bytes(), nil
}

// shardDatabasesMarker opens a shard part that holds selected databases'
// keys rather than the whole shard snapshot.
const shardDatabasesMarker = "qrdb-shard-databases/1\x00"

// shardWholeMarker opens a whole shard part that also carries its
// databases' keys: the marker, the uvarint-length snapshot, then the same
// key/value records a shardDatabasesMarker part holds.
const shardWholeMarker = "qrdb-shard-whole/1\x00"

// importShard restores src's shard part as exportShard captured it.
func importShard(ctx context.Context, src StandaloneUnitSource, data []byte) error {
	var (
		snapshot = data
		records  []byte
		keyed    bool
	)
	switch {
	case bytes.HasPrefix(data, []byte(shardWholeMarker)):
		r := bytes.NewReader(data[len(shardWholeMarker):])
		var err error
		if snapshot, err = readUvarintBytes(r); err != nil {
			return err
		}
		records, keyed = data[len(data)-r.Len():], true
	case bytes.HasPrefix(data, []byte(shardDatabasesMarker)):
		snapshot, records, keyed = nil, data[len(shardDatabasesMarker):], true
	}
	if len(src.Unit.Databases) == 0 {
		if snapshot == nil {
			// A database backup holds no snapshot: it restores into a
			// whole unit by its records.
			return writeShardRecords(ctx, src, records, nil)
		}
		return src.Shard.ImportSnapshot(ctx, snapshot)
	}
	if !keyed {
		// A whole snapshot of a shard that cannot select databases.
		return fmt.Errorf("unit %s: the backup holds the whole shard, not selected databases; restore the tenant without databases", src.Unit.Name())
	}
	return writeShardRecords(ctx, src, records, shardPrefixes(src))
}

// writeShardRecords writes the uvarint-length key/value records under any
// of prefixes (every record when prefixes is nil) into the shard; records
// outside the selection are skipped.
func writeShardRecords(ctx context.Context, src StandaloneUnitSource, records []byte, prefixes [][]byte) error {
	dbs, ok := src.Shard.(StandaloneShardDatabases)
	if !ok {
		return fmt.Errorf("unit %s cannot select databases", src.Unit.Name())
	}
	logical, encoded := src.Shard.(StandaloneShardKeys)
	r := bytes.NewReader(records)
	var kvs []ShardKeyValue
	var table []lease.Record
	for r.Len() > 0 {
		k, err := readUvarintBytes(r)
		if err != nil {
			return err
		}
		v, err := readUvarintBytes(r)
		if err != nil {
			return err
		}
		if lease.IsTableKey(k) {
			// The shard's lease table names no database: the bindings of
			// the selected keys and their leases are kept below.
			table = append(table, lease.Record{Key: k, Value: v})
			continue
		}
		if fl, ok := src.Shard.(StandaloneShardFloors); ok && prefixes != nil {
			// A compaction floor names no database: it travels when the
			// prefix it covers sits under the selection.
			if covered, isFloor := fl.FloorPrefix(k); isFloor {
				if hasAnyKeyPrefix(covered, prefixes) {
					kvs = append(kvs, ShardKeyValue{Key: k, Value: v})
				}
				continue
			}
		}
		if prefixes != nil {
			key, ok := k, true
			if encoded {
				key, ok = logical.SelectionKey(k)
			}
			if !ok || !hasAnyKeyPrefix(key, prefixes) {
				continue
			}
		}
		kvs = append(kvs, ShardKeyValue{Key: k, Value: v})
	}
	if prefixes != nil {
		table = lease.SelectRecords(table, func(key []byte) bool { return hasAnyKeyPrefix(key, prefixes) })
	}
	for _, rec := range table {
		kvs = append(kvs, ShardKeyValue{Key: rec.Key, Value: rec.Value})
	}
	return dbs.WriteKeys(ctx, kvs)
}

// prefixUpper is the exclusive end of the range of keys under prefix, nil
// when that range has none.
func prefixUpper(prefix []byte) []byte { return storage.PrefixEnd(prefix) }

// dumpUnit encodes every record of the unit's scope as length-prefixed
// key/value pairs, in key order. It leaves out the records another unit
// carries (Exclude). A database selection's compaction floors and leases
// follow its records.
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
	scan, keep := storeSelection(src)
	for _, prefix := range scan {
		if err := dumpPrefix(ctx, &buf, r, prefix, keep); err != nil {
			return nil, fmt.Errorf("unit %s: dump its records: %w", src.Unit.Name(), err)
		}
	}
	if floorSelection(src) {
		emit := func(key, value []byte) {
			writeUvarintBytes(&buf, key)
			writeUvarintBytes(&buf, value)
		}
		if err := src.Watermark.Floors(r, prefixes, emit); err != nil {
			return nil, fmt.Errorf("unit %s: dump its compaction floors: %w", src.Unit.Name(), err)
		}
	}
	if leaseSelection(src) {
		// A selection's records leave the lease table out (no logical key
		// of a database names it): the bindings of the selected keys and
		// the leases they name are carried beside them.
		recs, err := lease.SelectedRecords(r, leaseSelects(src))
		if err != nil {
			return nil, fmt.Errorf("unit %s: dump its leases: %w", src.Unit.Name(), err)
		}
		for _, rec := range recs {
			writeUvarintBytes(&buf, rec.Key)
			writeUvarintBytes(&buf, rec.Value)
		}
	}
	return buf.Bytes(), nil
}

// dumpPrefix appends to buf the records under prefix that keep accepts.
func dumpPrefix(ctx context.Context, buf *bytes.Buffer, r storage.Reader, prefix []byte, keep func(stored []byte) bool) (err error) {
	it := r.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpper(prefix)})
	defer func() { err = errors.Join(err, it.Close()) }()
	for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !keep(it.Key()) {
			continue
		}
		writeUvarintBytes(buf, it.Key())
		writeUvarintBytes(buf, it.Value())
	}
	return it.Error()
}

// leaseSelection reports whether src is a database selection of a store
// holding the lease table of the engine over it.
func leaseSelection(src StandaloneUnitSource) bool {
	return src.LeaseTable && len(src.Unit.Databases) > 0
}

// leaseSelects returns whether a key bound to a lease belongs to src's
// selection: it sits under a selected database's prefixes and under none
// another unit carries.
func leaseSelects(src StandaloneUnitSource) func(key []byte) bool {
	prefixes := scopePrefixes(src)
	if leaseOwners(src) {
		prefixes = append(prefixes, ownerPrefixes(src)...)
	}
	return func(key []byte) bool {
		return hasAnyKeyPrefix(key, prefixes) && !hasAnyKeyPrefix(key, src.Exclude)
	}
}

// refuseDedicated refuses a unit whose selection (every database when it
// names none) covers a database on a dedicated local store.
func refuseDedicated(src StandaloneUnitSource) error {
	if len(src.Dedicated) == 0 {
		return nil
	}
	dedicated := append([]string(nil), src.Dedicated...)
	sort.Strings(dedicated)
	for _, db := range dedicated {
		if len(src.Unit.Databases) == 0 || slices.Contains(src.Unit.Databases, db) {
			return &BackupCreateError{Err: &BackupDedicatedStoreError{Unit: src.Unit.Name(), Database: db}}
		}
	}
	return nil
}

// refuseVectors refuses a capture of a whole unit (one naming no
// databases) whose tenant holds vector namespaces when no VectorPart carries
// them, so the backup never reports success without the tenant's vectors.
func refuseVectors(src StandaloneUnitSource) error {
	if len(src.Vectors) == 0 || len(src.Unit.Databases) != 0 || src.VectorPart != nil {
		return nil
	}
	names := append([]string(nil), src.Vectors...)
	sort.Strings(names)
	return &BackupCreateError{Err: &BackupVectorStoreError{Unit: src.Unit.Name(), Namespace: names[0]}}
}

// StandaloneVectorPart carries one unit's tenant namespaces in the node's
// vector store as the unit's fourth part (StandaloneUnitSource.VectorPart).
type StandaloneVectorPart interface {
	// Export returns the tenant's namespaces with all their vectors, or
	// nil when it holds none; the capture calls it inside the write fence.
	Export(ctx context.Context) ([]byte, error)
	// Import writes an export back under the tenant and rebuilds each
	// namespace's index; revert takes the import back out.
	Import(ctx context.Context, data []byte) (revert func(context.Context) error, err error)
}

// StandaloneTenantVectorPart is a StandaloneVectorPart over one tenant of
// a TenantVectorPorter. A capture exports the parts of one porter that is
// a TenantVectorsExporter together, at one point of its store: a vector
// write waits on no unit's write fence, so parts exported one by one could
// hold a later write to one unit without an earlier one to another.
type StandaloneTenantVectorPart interface {
	StandaloneVectorPart
	// TenantVectors returns the part's porter and tenant.
	TenantVectors() (TenantVectorPorter, string)
}

// exportVectorParts exports the vector part of each whole unit of
// selected (a database selection carries none), by index: the parts of
// one TenantVectorsExporter in one export, any other part on its own.
func exportVectorParts(ctx context.Context, selected []StandaloneUnitSource) ([][]byte, error) {
	out := make([][]byte, len(selected))
	type group struct {
		exporter TenantVectorsExporter
		at       []int
		tenants  []string
	}
	var groups []*group
	for i, src := range selected {
		if src.VectorPart == nil || len(src.Unit.Databases) != 0 {
			continue
		}
		if tp, ok := src.VectorPart.(StandaloneTenantVectorPart); ok {
			porter, tenantID := tp.TenantVectors()
			if exp, ok := porter.(TenantVectorsExporter); ok {
				var g *group
				for _, have := range groups {
					if have.exporter == exp {
						g = have
						break
					}
				}
				if g == nil {
					g = &group{exporter: exp}
					groups = append(groups, g)
				}
				g.at = append(g.at, i)
				g.tenants = append(g.tenants, tenantID)
				continue
			}
		}
		data, err := src.VectorPart.Export(ctx)
		if err != nil {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s: vector store: %w", src.Unit.Name(), err)}
		}
		out[i] = data
	}
	for _, g := range groups {
		data, err := g.exporter.ExportTenantsVectors(ctx, g.tenants)
		if err == nil && len(data) != len(g.at) {
			err = fmt.Errorf("export returned %d parts for %d tenants", len(data), len(g.at))
		}
		if err != nil {
			return nil, &BackupCreateError{Err: fmt.Errorf("unit %s: vector store: %w", selected[g.at[0]].Unit.Name(), err)}
		}
		for j, i := range g.at {
			out[i] = data[j]
		}
	}
	return out, nil
}

// BackupVectorStoreError refuses a capture covering a tenant's vector
// namespaces, which sit in the node's vector store beside the unit's
// stores: no unit carries that store yet, so the capture would complete
// without them. It is wrapped in a BackupCreateError.
type BackupVectorStoreError struct {
	Unit      string
	Namespace string
}

func (e *BackupVectorStoreError) Error() string {
	return fmt.Sprintf("backup: unit %s holds vector namespace %q in the node's vector store, which a backup does not carry yet; back up its databases by name instead", e.Unit, e.Namespace)
}

// storeSelection is how a unit's Store is cut to its selected databases:
// the byte prefixes to scan and the test each scanned key must pass. A
// whole unit scans everything; a store whose keys are the logical keys
// scans the databases' prefixes; a store with StoreKey scans everything and
// keeps the records whose logical key falls under a selected prefix.
func storeSelection(src StandaloneUnitSource) (scan [][]byte, keep func(stored []byte) bool) {
	return selection(src, true)
}

// floorSelection reports whether src is a database selection of a store
// whose engine keeps compaction floors: the selection then carries the
// floors covering its prefixes beside its records.
func floorSelection(src StandaloneUnitSource) bool {
	return len(src.Unit.Databases) > 0 && src.Watermark != nil &&
		src.Watermark.Floors != nil && src.Watermark.StageFloor != nil
}

// selection is storeSelection, with or without the exact keys
// (DatabaseKeys) of the selected databases: a database's catalog record is
// part of what a database restore carries, but not of what decides whether
// the target already holds the database's data.
func selection(src StandaloneUnitSource, withKeys bool) (scan [][]byte, keep func(stored []byte) bool) {
	scan, inner := selected(src, withKeys)
	if len(src.Exclude) == 0 {
		return scan, inner
	}
	return scan, func(stored []byte) bool {
		if !inner(stored) {
			return false
		}
		key, ok := stored, true
		if src.StoreKey != nil {
			key, ok = src.StoreKey(stored)
		}
		if !ok {
			return true
		}
		// A lease binding's table key carries the key it binds: one bound
		// to a key another unit carries is that unit's, so its key name
		// never sits under this unit's envelope (a strict tenant's own).
		if src.LeaseTable {
			if bound, isBinding := lease.BoundKey(key); isBinding {
				key = bound
			}
		}
		return !hasAnyKeyPrefix(key, src.Exclude)
	}
}

// selected is selection before Exclude applies.
func selected(src StandaloneUnitSource, withKeys bool) (scan [][]byte, keep func(stored []byte) bool) {
	prefixes := scopePrefixes(src)
	all := func([]byte) bool { return true }
	if len(src.Unit.Databases) == 0 {
		return prefixes, all
	}
	if withKeys && leaseOwners(src) {
		// A capture and a restore carry the selected databases' lease
		// ownership records; the target's emptiness ignores them.
		prefixes = append(prefixes, ownerPrefixes(src)...)
	}
	exact := make(map[string]bool)
	if withKeys && src.DatabaseKeys != nil {
		for _, db := range src.Unit.Databases {
			for _, k := range src.DatabaseKeys(db) {
				exact[string(k)] = true
			}
		}
	}
	if withKeys {
		// A database's drop-fence marker names the incarnation its guarded
		// writes compare against: it travels with the database, or the
		// restored database reads but refuses every guarded write. Like
		// the catalog record it does not decide emptiness: a dropped
		// name's tombstone leaves no data behind.
		for _, k := range fenceMarkerKeys(src) {
			exact[string(k)] = true
		}
	}
	selects := func(key []byte) bool { return exact[string(key)] || hasAnyKeyPrefix(key, prefixes) }
	if src.StoreKey == nil {
		scan = slices.Clone(prefixes)
		for k := range exact {
			scan = append(scan, []byte(k))
		}
		// Each key is scanned once, in key order.
		return outermost(scan), selects
	}
	return [][]byte{nil}, func(stored []byte) bool {
		key, ok := src.StoreKey(stored)
		return ok && selects(key)
	}
}

func scopeEmpty(src StandaloneUnitSource) (bool, error) {
	scan, keep := selection(src, false)
	for _, prefix := range scan {
		it := src.Store.NewIterator(&storage.IteratorOptions{LowerBound: prefix, UpperBound: prefixUpper(prefix), OnlyKeys: true})
		found := false
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			if keep(it.Key()) {
				found = true
				break
			}
		}
		err := it.Error()
		_ = it.Close()
		if err != nil {
			return false, err
		}
		if found {
			return false, nil
		}
	}
	return true, nil
}

// StandaloneShardEmpty is implemented by a shard part that can tell
// whether the tenant's logical restore scope in it holds any record, apart
// from records the part keeps for itself.
type StandaloneShardEmpty interface {
	ScopeEmpty(ctx context.Context) (bool, error)
}

// unitEmpty reports whether a unit's restore scope holds no record. A
// shard unit is empty when this restore created it (see
// StandaloneUnitSource.Created), or when its shard part implements
// StandaloneShardEmpty and its whole logical scope holds no record.
func unitEmpty(ctx context.Context, src StandaloneUnitSource) (bool, error) {
	// A whole unit whose tenant already holds a vector namespace is not
	// empty: the restore would import the backup's namespaces beside it.
	if len(src.Vectors) > 0 && len(src.Unit.Databases) == 0 && !src.Created {
		return false, nil
	}
	if src.Shard != nil {
		if src.Created {
			return true, nil
		}
		// A tenant already on the target -- a strict tenant must be, as
		// its registered, unsealed barrier is the key that opens its
		// unit -- is empty when its logical restore scope holds no
		// record: no record of its own in its shard part and none in its
		// home store's view (the barrier's own key records are not part
		// of it). Only a whole-unit restore is checked this way; a part
		// that cannot tell its scope apart from its own bootstrap records
		// (a tenant host) leaves the existing tenant not empty.
		se, ok := src.Shard.(StandaloneShardEmpty)
		if !ok || len(src.Unit.Databases) > 0 {
			return false, nil
		}
		empty, err := se.ScopeEmpty(ctx)
		if err != nil || !empty {
			return false, err
		}
		if src.Store == nil {
			return true, nil
		}
		return scopeEmpty(src)
	}
	if src.Store == nil {
		return true, nil
	}
	return scopeEmpty(src)
}

// loadUnit writes a logical dump into an empty target scope in one batch.
// Records outside the selected databases are skipped.
// loadUnit restores both parts of a unit or neither: the store part is
// staged in one batch, the shard part is imported, and only then is the
// batch committed. A failure after the target tenant was created for this
// restore discards that tenant, so nothing of it is left behind.
func loadUnit(ctx context.Context, src StandaloneUnitSource, data []byte, fence BackupFence) (err error) {
	// The write fence is held from the emptiness check through the import's
	// commit, so no write lands between them: a write that starts meanwhile
	// waits for the restore and then lands after the restored data (or is
	// refused while the fence holds it), and the import never overwrites it.
	// The import itself writes through the raw store and the shard's own
	// import, beneath the fenced writers. The fence is released before the
	// catalog record is written and before RestoreUnit discards a created
	// tenant, both of which go through the node's (fenced) services.
	unfence, err := fence.Acquire(ctx)
	if err != nil {
		return err
	}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(unfence) }
	defer release()
	empty, err := unitEmpty(ctx, src)
	if err != nil {
		return err
	}
	if !empty {
		return &RestoreTargetNotEmptyError{Unit: src.Unit.Name()}
	}
	storePart, shardPart, catalogPart, vectorPart, err := decodeUnitParts(data)
	if err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", src.Unit.Name(), err)}
	}
	// A database selection takes the selected databases' records only. The
	// unit's vector namespaces belong to no database, so they are left out
	// before the target's capabilities are checked: a namespace in a
	// whole-unit backup never blocks restoring one of its databases.
	if len(src.Unit.Databases) != 0 {
		vectorPart = nil
	}
	if (len(storePart) > 0 && src.Store == nil) || (len(shardPart) > 0 && src.Shard == nil) ||
		(len(vectorPart) > 0 && src.VectorPart == nil) {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: the backup holds a part the target unit does not have", src.Unit.Name())}
	}
	if src.Shard != nil && len(shardPart) == 0 {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: the backup holds no shard part", src.Unit.Name())}
	}
	var batch storage.Batch
	var undo *undoBatch
	if src.Store != nil {
		batch = src.Store.Batch()
		defer batch.Close()
		undo = newUndoBatch(batch)
		if err := stageStorePart(src, undo, storePart); err != nil {
			_ = batch.Rollback()
			return err
		}
	}
	if src.Shard != nil {
		if err := importShard(ctx, src, shardPart); err != nil {
			if batch != nil {
				_ = batch.Rollback()
			}
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", src.Unit.Name(), err)}
		}
		// A shard part that commits on its own (the shared system store)
		// is taken back on any failure from here on, so a restore that
		// does not complete leaves none of its records behind.
		if rv, ok := src.Shard.(StandaloneShardRevert); ok {
			defer func() {
				if err != nil {
					if rerr := rv.RevertImport(ctx); rerr != nil {
						err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: revert shared-store records: %w", src.Unit.Name(), rerr)})
					}
				}
			}()
		}
	}
	if batch != nil {
		if err := batch.Commit(); err != nil {
			return err
		}
		// The home store may hold the tenant's other databases: a restore
		// that fails from here on takes back the records it committed and
		// puts back what it overwrote, so it leaves the store as it was.
		defer func() {
			if err == nil {
				return
			}
			if rerr := undo.revert(src.Store); rerr != nil {
				err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: revert restored records: %w", src.Unit.Name(), rerr)})
				return
			}
			if src.Watermark != nil && src.Watermark.Reload != nil {
				if rerr := src.Watermark.Reload(); rerr != nil {
					err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: revision watermark after revert: %w", src.Unit.Name(), rerr)})
				}
			}
		}()
		// The running engine takes the restored counter up before any
		// write the fence holds back is applied, so none of them is issued
		// a revision a restored record already carries.
		if src.Watermark != nil && src.Watermark.Reload != nil {
			if err := src.Watermark.Reload(); err != nil {
				return &BackupRestoreError{Err: fmt.Errorf("unit %s: revision watermark: %w", src.Unit.Name(), err)}
			}
		}
	}
	// The tenant's vector namespaces go in inside the fence with the other
	// parts, their indexes rebuilt from the imported vectors, and come back
	// out if the restore fails after them.
	if len(vectorPart) > 0 {
		revert, verr := src.VectorPart.Import(ctx, vectorPart)
		if verr != nil {
			var exists *NamespaceExistsError
			if errors.As(verr, &exists) {
				return &RestoreTargetNotEmptyError{Unit: src.Unit.Name()}
			}
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: vector store: %w", src.Unit.Name(), verr)}
		}
		defer func() {
			if err != nil {
				if rerr := revert(context.WithoutCancel(ctx)); rerr != nil {
					err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: revert vector namespaces: %w", src.Unit.Name(), rerr)})
				}
			}
		}()
	}
	release()
	// The catalog record goes last: it is what makes the restored tenant a
	// tenant of the node, so it never names one whose parts are not in.
	if len(catalogPart) > 0 && src.Catalog != nil {
		write := src.Catalog.RestoreRecord
		if creator, ok := src.Catalog.(StandaloneUnitCatalogCreator); ok && src.Created {
			write = creator.CreateRecord
		}
		if err := write(ctx, catalogPart); err != nil {
			if errors.Is(err, ErrUnitRecordHeld) {
				// Another create won the id: the record is that tenant's,
				// so it stays, and what this restore imported and
				// provisioned is taken back.
				return &RestoreTargetNotEmptyError{Unit: src.Unit.Name()}
			}
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: catalog record: %w", src.Unit.Name(), err)}
		}
		// A tenant this restore created takes its catalog record back if
		// the restore fails after it is in, so the catalog names no tenant
		// the failed restore leaves behind.
		if src.Created {
			defer func() {
				if err == nil {
					return
				}
				rm, ok := src.Catalog.(StandaloneUnitCatalogRemover)
				if !ok {
					err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: the catalog cannot remove the restored record", src.Unit.Name())})
					return
				}
				if rerr := rm.RemoveRecord(ctx, catalogPart); rerr != nil {
					err = errors.Join(err, &BackupRestoreError{Err: fmt.Errorf("unit %s: remove catalog record: %w", src.Unit.Name(), rerr)})
				}
			}()
		}
	}
	if len(src.Unit.Databases) > 0 && src.OpenDatabases != nil {
		if err := src.OpenDatabases(ctx, src.Unit.Databases); err != nil {
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: open restored databases: %w", src.Unit.Name(), err)}
		}
	}
	return nil
}

// stageStorePart writes a store part's records that fall in the unit's
// selected scope into batch.
func stageStorePart(src StandaloneUnitSource, batch storage.Batch, part []byte) error {
	_, keep := storeSelection(src)
	leases := leaseSelection(src)
	floors := floorSelection(src)
	var leaseRecs, kept []lease.Record
	var highest int64
	// dumped holds the part's compaction floors until the loop ends.
	var dumped storage.Storage
	var dumpedBatch storage.Batch
	if floors {
		dumped = memory.NewStorage()
		dumpedBatch = dumped.Batch()
		defer func() { _ = dumpedBatch.Close() }()
	}
	r := bytes.NewReader(part)
	for r.Len() > 0 {
		key, kerr := readUvarintBytes(r)
		if kerr != nil {
			return &BackupRestoreError{Err: kerr}
		}
		val, verr := readUvarintBytes(r)
		if verr != nil {
			return &BackupRestoreError{Err: verr}
		}
		// Every record of the part counts toward the watermark, kept or
		// not: the part's revision counter is among them, and a counter at
		// least that high never sits below a record the capture held.
		if src.Watermark != nil {
			rev, ok, err := src.Watermark.Of(key, val)
			if err != nil {
				return &BackupRestoreError{Err: fmt.Errorf("unit %s: record revision: %w", src.Unit.Name(), err)}
			}
			if ok && rev > highest {
				highest = rev
			}
		}
		if leases && lease.IsTableKey(key) {
			leaseRecs = append(leaseRecs, lease.Record{Key: key, Value: val})
			continue
		}
		if floors {
			// A floor is collected, not staged: a whole unit's dump holds
			// every database's floors, and only their projection onto the
			// selection's prefixes joins the target (below).
			handled, err := src.Watermark.StageFloor(dumped, dumpedBatch, key, val)
			if err != nil {
				return &BackupRestoreError{Err: fmt.Errorf("unit %s: compaction floor: %w", src.Unit.Name(), err)}
			}
			if handled {
				continue
			}
		}
		if !keep(key) {
			continue
		}
		if leases {
			// Written once the leases have their new ids (below).
			kept = append(kept, lease.Record{Key: key, Value: val})
			continue
		}
		if err := batch.Set(key, val); err != nil {
			return err
		}
	}
	if floors {
		if err := stageSelectionFloors(src, batch, dumped, dumpedBatch); err != nil {
			return err
		}
	}
	if leases {
		// The selection's leases join the target's table under new ids
		// above its sequence; the running lessor takes them up with the
		// watermark's reload, before the fence lifts.
		// A selection restored from a whole unit's dump holds the whole
		// table: only its keys' bindings and their leases join.
		leaseRecs = lease.SelectRecords(leaseRecs, leaseSelects(src))
		var owners []lease.Record
		if leaseOwners(src) {
			leaseRecs, owners = SplitLeaseOwnerBindings(leaseRecs)
		}
		remap, err := lease.StageSelectedIDs(src.Store, batch, leaseRecs)
		if err != nil {
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: lease table: %w", src.Unit.Name(), err)}
		}
		// Every lease id a kept record names follows its lease to its new
		// id; an id the restore did not bring becomes no lease.
		rebind := lease.Rebind(remap)
		if err := StageLeaseOwnerBindings(batch, owners, rebind); err != nil {
			return &BackupRestoreError{Err: fmt.Errorf("unit %s: %w", src.Unit.Name(), err)}
		}
		for _, rec := range kept {
			if leaseOwners(src) {
				// An ownership record takes the name its lease's new id
				// gives it; one of a lease the restore did not bring is
				// left out.
				renamed, owner, live, err := src.LeaseOwner(rec.Key, rebind)
				if err != nil {
					return &BackupRestoreError{Err: fmt.Errorf("unit %s: lease ownership record: %w", src.Unit.Name(), err)}
				}
				if owner {
					if !live {
						continue
					}
					rec.Key = renamed
				}
			}
			val := rec.Value
			if src.LeaseRef != nil {
				if val, err = src.LeaseRef(rec.Key, val, rebind); err != nil {
					return &BackupRestoreError{Err: fmt.Errorf("unit %s: lease reference: %w", src.Unit.Name(), err)}
				}
			}
			if err := batch.Set(rec.Key, val); err != nil {
				return err
			}
		}
	}
	if src.Watermark != nil && src.Watermark.Stage != nil {
		if err := src.Watermark.Stage(src.Store, batch, highest); err != nil {
			return &BackupRestoreError{Err: err}
		}
	}
	return nil
}

// stageSelectionFloors stages into batch the compaction floors of a database
// selection, from the floors a restored part held (collected in dumped
// through dumpedBatch). Each is projected onto the selection's prefixes as
// the capture projects them (Watermark.Floors): a floor under a selected
// prefix joins as is, one over a selected prefix joins as a floor of that
// prefix, and a floor of any other database stays out of the target.
func stageSelectionFloors(src StandaloneUnitSource, batch storage.Batch, dumped storage.Storage, dumpedBatch storage.Batch) error {
	if err := dumpedBatch.Commit(); err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: compaction floor: %w", src.Unit.Name(), err)}
	}
	var stageErr error
	emit := func(key, value []byte) {
		if stageErr != nil {
			return
		}
		_, stageErr = src.Watermark.StageFloor(src.Store, batch, key, value)
	}
	if err := src.Watermark.Floors(dumped, scopePrefixes(src), emit); err != nil {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: compaction floor: %w", src.Unit.Name(), err)}
	}
	if stageErr != nil {
		return &BackupRestoreError{Err: fmt.Errorf("unit %s: compaction floor: %w", src.Unit.Name(), stageErr)}
	}
	return nil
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

// wholeUnits returns units scoped to every key: a unit's Databases is the
// inventory a database selection is checked against, and with no database
// selected the whole unit is captured and restored, not only its
// databases' prefixes.
func wholeUnits(units []BackupUnit) []BackupUnit {
	out := make([]BackupUnit, len(units))
	for i, u := range units {
		u.Databases = nil
		out[i] = u
	}
	return out
}

// selectUnits applies a request's Tenants and Databases to the unit set:
// none names every unit; Tenants names those tenant units; Databases alone
// selects databases of the system unit, and with Tenants, of those tenants.
func selectUnits(all []BackupUnit, tenants, databases []string) ([]BackupUnit, error) {
	if len(tenants) == 0 && len(databases) == 0 {
		return all, nil
	}
	byName := make(map[string]BackupUnit, len(all))
	for _, u := range all {
		byName[u.Name()] = u
	}
	var picked []BackupUnit
	if len(tenants) == 0 {
		u, ok := byName[string(BackupUnitSystem)]
		if !ok {
			return nil, &BackupUnitNotFoundError{Unit: string(BackupUnitSystem)}
		}
		picked = append(picked, u)
	}
	for _, t := range tenants {
		u, ok := byName[BackupUnit{Kind: BackupUnitTenant, TenantID: t}.Name()]
		if !ok {
			return nil, &BackupUnitNotFoundError{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: t}.Name()}
		}
		picked = append(picked, u)
	}
	if len(databases) == 0 {
		return picked, nil
	}
	for i := range picked {
		held := make(map[string]bool, len(picked[i].Databases))
		for _, db := range picked[i].Databases {
			held[db] = true
		}
		for _, db := range databases {
			if !held[db] {
				return nil, &BackupUnitNotFoundError{Unit: picked[i].Name() + "/" + db}
			}
		}
		picked[i].Databases = append([]string(nil), databases...)
	}
	return picked, nil
}

// unitsOfPart keeps the units a restore of part imports.
func unitsOfPart(units []BackupUnit, part RestorePart) []BackupUnit {
	switch part {
	case RestorePartAudit:
		return nil
	case RestorePartSystem, RestorePartTenants:
		want := BackupUnitSystem
		if part == RestorePartTenants {
			want = BackupUnitTenant
		}
		out := make([]BackupUnit, 0, len(units))
		for _, u := range units {
			if u.Kind == want {
				out = append(out, u)
			}
		}
		return out
	default:
		return units
	}
}

// createStandaloneBackup is CreateBackup on a standalone node: one fenced,
// logical capture of the selected units, or of every unit the node holds
// when the request selects none. Each tenant's unit is sealed under a data
// key of its own; the system unit, the audit trail and the manifest are
// sealed under the backup's. Like Capture it checks no permission: the
// caller must have authorised a backup of every unit it takes.
func (s *BackupService) createStandaloneBackup(ctx context.Context, opts BackupOptions, compression CompressionType) (*BackupInfo, error) {
	if len(opts.ShardIDs) > 0 {
		return nil, &BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}
	}
	if err := s.checkStandaloneEncryption(ctx, opts); err != nil {
		return nil, err
	}

	start := time.Now()
	id := s.idGen()
	info := BackupInfo{
		ID:          id,
		Timestamp:   start,
		Status:      BackupStatusRunning,
		Destination: opts.Destination,
		Compression: compression,
		Encryption:  EncryptionAES256,
		Metadata:    opts.Metadata,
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

	all, err := s.units.Units(ctx)
	if err != nil {
		return fail(err)
	}
	selected, err := selectUnits(all, opts.Tenants, opts.Databases)
	if err != nil {
		return nil, err
	}
	// The backup's key is wrapped before anything is captured, so a bad key
	// reference is refused without pausing the node's writes.
	env, err := s.prepareEnvelope(ctx, opts)
	if err != nil {
		return nil, err
	}
	info.KeyProviderID = env.providerID
	// A strict-isolation tenant's unit is held under the tenant's own key
	// (DS-11434): a strict tenant whose key this node cannot use refuses
	// the backup before any unit is captured.
	for _, u := range selected {
		if u.Kind != BackupUnitTenant {
			continue
		}
		if _, err := s.tenantUnitKey(ctx, u.TenantID); err != nil {
			return nil, err
		}
	}

	wholeNode := len(opts.Tenants) == 0 && len(opts.Databases) == 0
	scope := selected
	switch {
	case wholeNode:
		// A whole-node backup holds the units the node has at the capture's
		// fence, not those listed before it: a tenant or database created
		// or dropped in between is in the backup exactly when it is in the
		// cut.
		scope = nil
	case len(opts.Databases) == 0:
		scope = wholeUnits(selected)
	}
	capture, err := s.units.Capture(ctx, scope)
	if err != nil {
		return fail(err)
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
		WholeNode:     wholeNode,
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

// checkStandaloneEncryption refuses a standalone backup that would not be
// encrypted under a key the caller names. A plaintext request whose scope
// holds a strict-isolation tenant is refused as that tenant's.
func (s *BackupService) checkStandaloneEncryption(ctx context.Context, opts BackupOptions) error {
	switch opts.Encryption {
	case EncryptionAES256:
		if opts.KeyRef == "" {
			return &BackupEncryptionKeyRequiredError{}
		}
		return nil
	case "":
		if opts.KeyRef != "" {
			return nil
		}
	case EncryptionNone:
	default:
		return &BackupInvalidEncryptionError{Encryption: string(opts.Encryption)}
	}
	if err := s.refuseStrictPlaintext(ctx, opts); err != nil {
		return err
	}
	return &BackupEncryptionRequiredError{Mode: BackupRunModeStandalone}
}

// sealUnits encrypts each captured unit, and the audit trail behind them
// when a backup of the whole node had one, as the artifacts of backup id.
// env is the backup's own envelope; a tenant's unit is sealed under its own
// (unitEnvelope). The units it returns are in artifact order.
func (s *BackupService) sealUnits(ctx context.Context, id string, opts BackupOptions, env *envelopeSetup, capture *StandaloneCapture) ([]backupManifestUnit, map[uint64][]byte, error) {
	captured := slices.Clone(capture.Units)
	if len(opts.Tenants) == 0 && len(opts.Databases) == 0 && capture.AuditOffset > 0 {
		captured = append(captured, StandaloneUnitCapture{Unit: BackupUnit{Kind: backupUnitAudit}, Data: capture.Audit})
	}
	units := make([]backupManifestUnit, 0, len(captured))
	artifacts := make(map[uint64][]byte, len(captured))
	for i, uc := range captured {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		// The manifest records the unit's databases, so a later restore
		// can select from a whole-unit capture: those listed at the cut
		// for a whole unit, the selected ones otherwise.
		unit := backupManifestUnit{
			Kind: uc.Unit.Kind, TenantID: uc.Unit.TenantID, Databases: uc.Listed,
			SharedStore: uc.Unit.SharedStore, Artifact: uint64(i),
		}
		if len(opts.Databases) > 0 {
			unit.Databases = uc.Unit.Databases
		}
		key := env
		if uc.Unit.Kind == BackupUnitTenant {
			tenantKey, unitEnv, err := s.unitEnvelope(ctx, opts, uc)
			if err != nil {
				return nil, nil, fmt.Errorf("unit %s: make its key: %w", uc.Unit.Name(), err)
			}
			key = unitEnv
			unit.WrappedDEK = key.wrappedDEK
			if tenantKey != nil {
				unit.KeyHolder = UnitKeyHolderTenant
				unit.KeyID = tenantKey.KeyID
				unit.Keyring = tenantKey.Keyring
			}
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

// unitEnvelope draws a captured tenant unit's own data key: wrapped by the
// tenant's key, which it returns, for a strict-isolation tenant, and by the
// key the caller names otherwise.
func (s *BackupService) unitEnvelope(ctx context.Context, opts BackupOptions, uc StandaloneUnitCapture) (*TenantUnitKey, *envelopeSetup, error) {
	// The key resolved at the capture's cut wins: the policy read before
	// the capture only refused an unusable key early.
	key := uc.Key
	if !uc.KeyAtCut {
		// A provider that does not resolve keys at its cut: resolve now,
		// after the capture, never from the read before it.
		var err error
		if key, err = s.tenantUnitKey(ctx, uc.Unit.TenantID); err != nil {
			return nil, nil, err
		}
	}
	if key == nil {
		env, err := s.prepareEnvelope(ctx, opts)
		return nil, env, err
	}
	env, err := tenantEnvelope(key, uc.Unit.TenantID)
	return key, env, err
}

// restoreStandaloneBackup is RestoreBackup on a standalone node. Every
// selected unit is authenticated and decrypted before any is imported; a
// tenant unit opens only under its own unwrapped DEK.
func (s *BackupService) restoreStandaloneBackup(ctx context.Context, opts RestoreOptions) (*RestoreResult, error) {
	if len(opts.TargetShards) > 0 {
		return nil, &BackupAddressingModeError{Field: "target_shards", Mode: BackupRunModeStandalone}
	}
	entry, err := s.loadEntry(ctx, opts.BackupID)
	if err != nil {
		return nil, err
	}
	start := time.Now()
	if opts.ValidateFirst {
		vr, verr := s.verifyEntry(entry)
		if verr != nil {
			return nil, &BackupRestoreError{BackupID: opts.BackupID, Err: verr}
		}
		if !vr.Valid {
			return nil, &BackupChecksumMismatchError{Expected: vr.ExpectedChecksum, Actual: vr.ActualChecksum}
		}
	}
	if err := checkEncryptionConsistency(entry); err != nil {
		return nil, err
	}
	// Only a raft node ever stores a plaintext backup.
	if entry.info.Encryption == EncryptionNone || entry.envelope == nil {
		return nil, &BackupRunModeMismatchError{BackupID: opts.BackupID, BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}
	}
	gcm, manifest, err := s.resolveManifest(ctx, entry, opts.DecryptionKeyRef)
	if err != nil {
		return nil, err
	}
	if manifest.RunMode != BackupRunModeStandalone {
		return nil, &BackupRunModeMismatchError{BackupID: opts.BackupID, BackupMode: manifest.RunMode, NodeMode: BackupRunModeStandalone}
	}

	full := len(opts.Tenants) == 0 && len(opts.Databases) == 0
	if full && opts.Online {
		// The run mode is checked first: no selection makes a backup of
		// the other mode restorable here, so that refusal names the cause.
		return nil, &BackupFullRestoreOnlineError{BackupID: opts.BackupID}
	}
	if full && !manifest.WholeNode {
		// A full restore (the boot path's) recovers the node: a backup of
		// selected tenants or databases cannot serve it.
		return nil, &BackupNotWholeNodeError{BackupID: opts.BackupID}
	}
	held := make([]BackupUnit, 0, len(manifest.Units))
	byName := make(map[string]backupManifestUnit, len(manifest.Units))
	var audit *backupManifestUnit
	for i, mu := range manifest.Units {
		if mu.Kind == backupUnitAudit {
			audit = &manifest.Units[i]
			continue
		}
		if len(mu.Keyring) > 0 && (mu.Kind != BackupUnitTenant || mu.KeyHolder != UnitKeyHolderTenant) {
			// A keyring travels only with a unit its tenant's own key holds.
			return nil, &BackupManifestInvalidError{BackupID: opts.BackupID}
		}
		u := BackupUnit{Kind: mu.Kind, TenantID: mu.TenantID, Databases: mu.Databases, SharedStore: mu.SharedStore, Keyring: mu.Keyring}
		held = append(held, u)
		byName[u.Name()] = mu
	}
	selected, err := selectUnits(held, opts.Tenants, opts.Databases)
	if err != nil {
		return nil, err
	}
	selected = unitsOfPart(selected, opts.Part)
	if len(opts.Databases) == 0 {
		selected = wholeUnits(selected)
	}

	open := func(mu backupManifestUnit) ([]byte, error) {
		stored, ok := entry.shards[mu.Artifact]
		if !ok {
			return nil, &BackupVerificationFailedError{BackupID: opts.BackupID, ShardID: mu.Artifact,
				Err: &BackupShardNotFoundError{BackupID: opts.BackupID, ShardID: mu.Artifact}}
		}
		if shardDigest(stored) != mu.Digest {
			return nil, &BackupVerificationFailedError{BackupID: opts.BackupID, ShardID: mu.Artifact,
				Err: &BackupChecksumMismatchError{Expected: mu.Digest, Actual: shardDigest(stored)}}
		}
		unitGCM := gcm
		switch {
		case mu.Kind == BackupUnitTenant && mu.KeyHolder == UnitKeyHolderTenant:
			// Only the tenant's own key opens a strict tenant's unit; the
			// operator key is never tried (DS-11434).
			var uerr error
			if unitGCM, uerr = s.openTenantUnitKey(ctx, mu); uerr != nil {
				return nil, uerr
			}
		case mu.KeyHolder != "":
			return nil, &BackupManifestInvalidError{BackupID: opts.BackupID}
		case mu.Kind == BackupUnitTenant:
			tenantEntry := *entry
			env := *entry.envelope
			env.WrappedDEK = mu.WrappedDEK
			tenantEntry.envelope = &env
			var uerr error
			if unitGCM, uerr = s.resolveDEK(ctx, &tenantEntry, opts.DecryptionKeyRef); uerr != nil {
				return nil, uerr
			}
		}
		pt, derr := decryptShard(unitGCM, buildShardAAD(opts.BackupID, entry.info.Destination, mu.Artifact, envelopeFormatVersion), stored)
		if derr != nil {
			return nil, &BackupVerificationFailedError{BackupID: opts.BackupID, ShardID: mu.Artifact, Err: derr}
		}
		return pt, nil
	}

	if opts.AllowPlaintext {
		for _, u := range selected {
			if mu := byName[u.Name()]; mu.KeyHolder == UnitKeyHolderTenant {
				return nil, &BackupStrictTenantPlaintextError{TenantID: mu.TenantID}
			}
		}
	}
	// A self-managed unit carries its tenant's keyring (ruling 1888): a
	// node holding no barrier for the tenant registers it and imports the
	// keyring, still sealed, before the unit's key is looked up. The import
	// of the unit's records stays refused until the tenant's own credential
	// unseals that barrier.
	if keyrings, ok := s.units.(StandaloneTenantKeyrings); ok {
		for _, u := range selected {
			if len(u.Keyring) == 0 {
				continue
			}
			if err := keyrings.ImportTenantKeyring(ctx, u); err != nil {
				return nil, err
			}
		}
	}
	plaintexts := make([][]byte, len(selected))
	for i, u := range selected {
		if plaintexts[i], err = open(byName[u.Name()]); err != nil {
			return nil, err
		}
	}
	var auditData []byte
	// A full restore replaces the trail: the target's trail is checked
	// whether or not the source had one (checkAudit), and the source's,
	// when it had one, is written (withAudit).
	checkAudit := full && (opts.Part == RestorePartAll || opts.Part == RestorePartAudit)
	withAudit := checkAudit && audit != nil
	if withAudit {
		if auditData, err = open(*audit); err != nil {
			return nil, err
		}
		if int64(len(auditData)) != manifest.AuditOffset {
			return nil, &BackupManifestInvalidError{BackupID: opts.BackupID}
		}
	}
	result := &RestoreResult{BackupID: opts.BackupID}
	if opts.Part == RestorePartAudit {
		// The trail alone: the node's units do not exist yet at this point
		// of a boot, and RestoreAudit refuses a trail that is not empty,
		// with or without a source trail to write.
		if checkAudit {
			if err := s.units.RestoreAudit(ctx, auditData); err != nil {
				return nil, err
			}
		}
		result.Duration = time.Since(start)
		return result, nil
	}

	// Every target unit is checked before the first import, so a refusal
	// leaves the node exactly as it was. A tenant unit carries its
	// backed-up catalog record, which a boot restore's check compares with
	// the record its own system phase imported.
	for i := range selected {
		if selected[i].Kind != BackupUnitTenant {
			continue
		}
		if _, _, record, _, derr := decodeUnitParts(plaintexts[i]); derr == nil {
			selected[i].Record = record
		}
	}
	if err := s.units.CheckRestoreTargets(ctx, selected, checkAudit); err != nil {
		return nil, err
	}
	if auditData != nil {
		if err := s.units.RestoreAudit(ctx, auditData); err != nil {
			return nil, err
		}
	}
	for i, u := range selected {
		if err := s.units.RestoreUnit(ctx, u, plaintexts[i]); err != nil {
			result.Duration = time.Since(start)
			return result, err
		}
		result.ShardsRestored++
	}
	result.Duration = time.Since(start)
	return result, nil
}

// tenantUnitKey returns tenantID's strict-isolation key from the node's
// units, nil for a tenant that is not strict (or a node with no tenant key
// source). A failure to resolve it is a *BackupTenantKeyUnavailableError.
func (s *BackupService) tenantUnitKey(ctx context.Context, tenantID string) (*TenantUnitKey, error) {
	keys, ok := s.units.(StandaloneTenantKeys)
	if !ok {
		return nil, nil
	}
	key, err := keys.TenantKey(ctx, tenantID)
	if err != nil {
		var unavailable *BackupTenantKeyUnavailableError
		if errors.As(err, &unavailable) {
			return nil, err
		}
		return nil, &BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
	}
	if key != nil && (key.Wrap == nil || key.Unwrap == nil) {
		return nil, &BackupTenantKeyUnavailableError{TenantID: tenantID}
	}
	return key, nil
}

// refuseStrictPlaintext refuses a plaintext backup request whose scope
// holds a strict-isolation tenant with *BackupStrictTenantPlaintextError.
func (s *BackupService) refuseStrictPlaintext(ctx context.Context, opts BackupOptions) error {
	all, err := s.units.Units(ctx)
	if err != nil {
		return &BackupCreateError{Err: err}
	}
	units, err := selectUnits(all, opts.Tenants, opts.Databases)
	if err != nil {
		return err
	}
	for _, u := range units {
		if u.Kind != BackupUnitTenant {
			continue
		}
		key, err := s.tenantUnitKey(ctx, u.TenantID)
		if err != nil {
			return err
		}
		if key != nil {
			return &BackupStrictTenantPlaintextError{TenantID: u.TenantID}
		}
	}
	return nil
}

// tenantEnvelope draws a strict tenant unit's DEK and wraps it under the
// tenant's own key: the operator's keywrap key never sees it.
func tenantEnvelope(key *TenantUnitKey, tenantID string) (*envelopeSetup, error) {
	dek := make([]byte, dekLength)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	defer secure.Wipe(dek)
	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	wrapped, err := key.Wrap(dek)
	if err != nil {
		return nil, &BackupTenantKeyUnavailableError{TenantID: tenantID, Err: err}
	}
	return &envelopeSetup{gcm: gcm, wrappedDEK: wrapped}, nil
}

// openTenantUnitKey unwraps a strict tenant unit's DEK through the
// tenant's key on this node; a node that holds no key for the tenant, or
// another key, cannot open it.
func (s *BackupService) openTenantUnitKey(ctx context.Context, mu backupManifestUnit) (cipher.AEAD, error) {
	key, err := s.tenantUnitKey(ctx, mu.TenantID)
	if err != nil {
		return nil, err
	}
	if key == nil {
		return nil, &BackupTenantKeyUnavailableError{TenantID: mu.TenantID, Err: errors.New("no strict-isolation tenant key for it on this node")}
	}
	dek, err := key.Unwrap(mu.WrappedDEK)
	if err != nil {
		return nil, &BackupTenantKeyUnavailableError{TenantID: mu.TenantID, Err: errors.New("the tenant's key does not open the unit")}
	}
	defer secure.Wipe(dek)
	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupTenantKeyUnavailableError{TenantID: mu.TenantID, Err: err}
	}
	return gcm, nil
}

// undoValue is one key's value at a point of a restore: held reports
// whether the key existed, val is its value when it did.
type undoValue struct {
	val  []byte
	held bool
}

// undoBatch is the batch a restore stages a unit's home-store records in.
// It passes every write through and remembers, per key, the value the key
// held before the restore first wrote it and the value the restore left in
// it, so a restore that fails after the batch commits takes its records
// back out of a store that already held other records.
type undoBatch struct {
	storage.Batch
	order  []string
	prior  map[string]undoValue
	staged map[string]undoValue
}

func newUndoBatch(b storage.Batch) *undoBatch {
	return &undoBatch{Batch: b, prior: map[string]undoValue{}, staged: map[string]undoValue{}}
}

// note records key's value before its first write, read through the batch
// so it is the value the store held when the restore began.
func (u *undoBatch) note(key []byte) error {
	k := string(key)
	if _, ok := u.prior[k]; ok {
		return nil
	}
	val, err := u.Batch.Get(key)
	if err != nil {
		return err
	}
	u.prior[k] = undoValue{val: bytes.Clone(val), held: val != nil}
	u.order = append(u.order, k)
	return nil
}

func (u *undoBatch) Set(key, value []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Set(key, value); err != nil {
		return err
	}
	u.staged[string(key)] = undoValue{val: bytes.Clone(value), held: true}
	return nil
}

func (u *undoBatch) Delete(key []byte) error {
	if err := u.note(key); err != nil {
		return err
	}
	if err := u.Batch.Delete(key); err != nil {
		return err
	}
	u.staged[string(key)] = undoValue{}
	return nil
}

func (u *undoBatch) DeleteRange(start, end []byte) error {
	it := u.Batch.NewIterator(&storage.IteratorOptions{LowerBound: start, UpperBound: end, OnlyKeys: true})
	var keys [][]byte
	for ok := it.SeekToFirst(); ok; ok = it.Next() {
		keys = append(keys, bytes.Clone(it.Key()))
	}
	iterErr := it.Error()
	_ = it.Close()
	if iterErr != nil {
		return iterErr
	}
	for _, k := range keys {
		if err := u.note(k); err != nil {
			return err
		}
	}
	if err := u.Batch.DeleteRange(start, end); err != nil {
		return err
	}
	for _, k := range keys {
		u.staged[string(k)] = undoValue{}
	}
	return nil
}

// revert puts back, in one batch, the value every key held before the
// restore. A key whose value is no longer the one the restore left (a
// write the lifted fence let through) keeps that newer value.
func (u *undoBatch) revert(st storage.Storage) error {
	b := st.Batch()
	defer func() { _ = b.Close() }()
	changed := false
	for _, k := range u.order {
		left, ok := u.staged[k]
		if !ok {
			continue
		}
		cur, err := st.Get([]byte(k))
		if err != nil {
			return err
		}
		if (cur != nil) != left.held || (left.held && !bytes.Equal(cur, left.val)) {
			continue
		}
		before := u.prior[k]
		switch {
		case before.held:
			err = b.Set([]byte(k), before.val)
		case left.held:
			err = b.Delete([]byte(k))
		default:
			continue
		}
		if err != nil {
			_ = b.Rollback()
			return err
		}
		changed = true
	}
	if !changed {
		return nil
	}
	return b.Commit()
}

// TenantVectorPorter carries one tenant's namespaces in the node's vector
// store in and out of a standalone backup unit. The vector store is a
// node-local store beside the unit's key-value and shard parts, so the
// unit carries it as a part of its own (StandaloneUnitSource.VectorPart),
// sealed with the rest of the unit under the unit's envelope key: a
// strict-isolation tenant's under the tenant's own key (DS-11434).
type TenantVectorPorter interface {
	// ExportTenantVectors returns every namespace tenantID holds, with
	// its configuration and all of its vectors, or nil when it holds
	// none. No vector write lands while the export reads.
	ExportTenantVectors(ctx context.Context, tenantID string) ([]byte, error)
	// ImportTenantVectors writes an export back under tenantID and
	// rebuilds each namespace's index from the imported vectors. A
	// namespace the target already holds refuses the import with
	// NamespaceExistsError. On error nothing of the import is left; on
	// success revert takes the imported namespaces back out, for a unit
	// whose later parts fail.
	ImportTenantVectors(ctx context.Context, tenantID string, data []byte) (revert func(context.Context) error, err error)
}

// vectorUnitNamespace is one namespace of a vector part: its stored
// configuration under its logical name, and its vectors as stored.
type vectorUnitNamespace struct {
	Info    vector.NamespaceInfo  `json:"info"`
	Vectors []*vector.VectorValue `json:"vectors"`
}

// vectorUnitBatch bounds the vectors one storage batch of an import writes.
const vectorUnitBatch = 1000

var _ TenantVectorPorter = (*vectorService)(nil)

// tenantOwns reports whether a namespace scoped to owner belongs to
// tenantID; every spelling of the system tenant is one tenant.
func tenantOwns(tenantID, owner string) bool {
	if tenantid.IsSystem(tenantID) {
		return tenantid.IsSystem(owner)
	}
	return owner == tenantID
}

// TenantVectorsExporter is a TenantVectorPorter that exports several
// tenants' namespaces at one point of its store: a capture of several
// units takes their vector parts together, since a vector write does not
// wait on any unit's write fence.
type TenantVectorsExporter interface {
	// ExportTenantsVectors returns ExportTenantVectors of each of
	// tenantIDs, in order, all read at one point of the store.
	ExportTenantsVectors(ctx context.Context, tenantIDs []string) ([][]byte, error)
}

var _ TenantVectorsExporter = (*vectorService)(nil)

// ExportTenantVectors reads tenantID's namespaces under the service's
// lifecycle lock held exclusively: every storage step of a vector write
// runs under that lock shared (admit), so the export is one point of the
// store, and the backup holds it inside its write fence.
func (v *vectorService) ExportTenantVectors(ctx context.Context, tenantID string) ([]byte, error) {
	out, err := v.ExportTenantsVectors(ctx, []string{tenantID})
	if err != nil {
		return nil, err
	}
	return out[0], nil
}

// ExportTenantsVectors reads each of tenantIDs' namespaces under one hold
// of the service's lifecycle lock, so every export is the same point of
// the store.
func (v *vectorService) ExportTenantsVectors(ctx context.Context, tenantIDs []string) ([][]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return nil, &VectorServiceClosedError{}
	}
	all, err := v.storage.ListNamespaces(ctx)
	if err != nil {
		return nil, fmt.Errorf("list vector namespaces: %w", err)
	}
	out := make([][]byte, len(tenantIDs))
	for i, tenantID := range tenantIDs {
		if out[i], err = v.exportTenantLocked(ctx, tenantID, all); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// exportTenantLocked is ExportTenantVectors of tenantID over the store's
// namespaces all; the caller holds v.mu exclusively.
func (v *vectorService) exportTenantLocked(ctx context.Context, tenantID string, all []vector.NamespaceInfo) ([]byte, error) {
	var out []vectorUnitNamespace
	for _, info := range all {
		owner, logical := unscopedNamespace(info.Name)
		if !tenantOwns(tenantID, owner) {
			continue
		}
		vecs, scanErr := v.storage.ScanNamespace(ctx, info.Name, nil)
		if scanErr != nil {
			return nil, fmt.Errorf("vector namespace %s: %w", logical, scanErr)
		}
		ns := vectorUnitNamespace{Info: info, Vectors: vecs}
		ns.Info.Name = logical
		ns.Info.VectorCount = 0
		ns.Info.StorageBytes = 0
		out = append(out, ns)
	}
	if len(out) == 0 {
		return nil, nil
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Info.Name < out[j].Info.Name })
	return json.Marshal(out)
}

// ImportTenantVectors writes an export of ExportTenantVectors back under
// tenantID. The namespaces and their vectors are written under the
// lifecycle lock held exclusively, so no write reaches a namespace half
// imported; each namespace's index is then rebuilt from storage.
func (v *vectorService) ImportTenantVectors(ctx context.Context, tenantID string, data []byte) (func(context.Context) error, error) {
	none := func(context.Context) error { return nil }
	if len(data) == 0 {
		return none, nil
	}
	var nss []vectorUnitNamespace
	if err := json.Unmarshal(data, &nss); err != nil {
		return nil, fmt.Errorf("decode vector part: %w", err)
	}
	var created []string
	revert := func(ctx context.Context) error {
		var errs []error
		for _, scoped := range created {
			v.indexMu.Lock()
			delete(v.hnswIndexes, scoped)
			v.indexMu.Unlock()
			if err := v.storage.DeleteNamespace(ctx, scoped); err != nil && !errors.Is(err, vector.ErrNamespaceNotFound) {
				errs = append(errs, fmt.Errorf("vector namespace %s: %w", scoped, err))
			}
		}
		return errors.Join(errs...)
	}
	fail := func(err error) (func(context.Context) error, error) {
		if rerr := revert(context.WithoutCancel(ctx)); rerr != nil {
			err = errors.Join(err, rerr)
		}
		return nil, err
	}
	err := func() error {
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.closed {
			return &VectorServiceClosedError{}
		}
		for _, ns := range nss {
			scoped := scopedNamespace(tenantID, ns.Info.Name)
			info := ns.Info
			info.Name = scoped
			info.VectorCount = 0
			info.StorageBytes = 0
			if err := checkStoredGeometry(scoped, &info); err != nil {
				return err
			}
			if err := v.storage.CreateNamespace(ctx, &info); err != nil {
				if errors.Is(err, vector.ErrNamespaceExists) {
					return &NamespaceExistsError{Namespace: ns.Info.Name}
				}
				return fmt.Errorf("vector namespace %s: %w", ns.Info.Name, err)
			}
			created = append(created, scoped)
			for start := 0; start < len(ns.Vectors); start += vectorUnitBatch {
				end := min(start+vectorUnitBatch, len(ns.Vectors))
				if err := v.storage.BatchUpsertVectors(ctx, scoped, ns.Vectors[start:end]); err != nil {
					return fmt.Errorf("vector namespace %s: %w", ns.Info.Name, err)
				}
			}
		}
		return nil
	}()
	if err != nil {
		return fail(err)
	}
	// The index is rebuilt from the imported records: a cached index of a
	// namespace of the same name (one dropped before) is discarded first.
	for _, scoped := range created {
		v.indexMu.Lock()
		delete(v.hnswIndexes, scoped)
		v.indexMu.Unlock()
		if _, err := v.ensureHNSWIndex(ctx, scoped); err != nil {
			return fail(fmt.Errorf("vector namespace %s: rebuild index: %w", scoped, err))
		}
	}
	return revert, nil
}

// RaftTenantKeyring is a volume tenant's key material a raft backup carries
// (plan 1777 F18, option (b)): the tenant barrier's recovery keyring, the
// root key sealed under the tenant's own recovery domain, never under the
// operator or system key (ruling 1888, DS-11434), and the tenant barrier's
// posture. A raft backup is otherwise shard data only, and a wiped node's
// new system barrier cannot open the tenant's old system-managed wrap.
type RaftTenantKeyring struct {
	TenantID string `json:"tenant_id"`
	// AutoUnseal is the barrier's posture: true for a system-managed
	// tenant.
	AutoUnseal bool `json:"auto_unseal,omitempty"`
	// Keyring is seal.StorageBarrier.ExportRecoveryKeyring's output.
	Keyring []byte `json:"keyring"`
}

// RaftTenantKeyringSource lists the keyrings a raft backup carries: one per
// volume tenant whose barrier has recovery keys, none for any other tenant.
type RaftTenantKeyringSource interface {
	RaftTenantKeyrings(ctx context.Context) ([]RaftTenantKeyring, error)
}

// WithRaftTenantKeyrings makes a raft backup carry src's keyrings inside its
// sealed manifest. Only an encrypted backup has a manifest; a plaintext one
// carries none.
func WithRaftTenantKeyrings(src RaftTenantKeyringSource) BackupServiceOption {
	return func(s *BackupService) {
		s.raftKeyrings = src
	}
}

// CarriedTenantKeyrings returns the tenant keyrings raft backup id carries,
// read from its authenticated manifest (keyRef overrides the recorded key
// reference, as for DecryptBackupShard). A plaintext backup carries none.
func (s *BackupService) CarriedTenantKeyrings(ctx context.Context, id, keyRef string) ([]RaftTenantKeyring, error) {
	entry, err := s.loadEntry(ctx, id)
	if err != nil {
		return nil, err
	}
	if entry.envelope == nil {
		return nil, nil
	}
	_, manifest, err := s.resolveManifest(ctx, entry, keyRef)
	if err != nil {
		return nil, err
	}
	return manifest.Tenants, nil
}
