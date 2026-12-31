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

package database

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
)

// backendHolder boxes a Backend so it can be swapped atomically via
// atomic.Pointer even though the concrete type behind the Backend interface
// changes (e.g. from a raw StandaloneBackend to a wrapping *BarrierBackend).
// atomic.Value would panic on that type change; boxing behind a stable
// struct type avoids it.
type backendHolder struct {
	backend Backend
}

// Database represents a named, isolated data store with its own engine,
// backend, and storage lifecycle. The config field is stored as an
// atomic pointer to support lock-free runtime updates (e.g., protocol config).
type Database struct {
	config atomic.Pointer[DatabaseConfig]

	// settingsMu guards etcdUpdating and etcdUpdates, which order an etcd
	// update on this node (memory first, then the catalog record) with the
	// adoption of a changed record's settings (Manager.adoptRecorded): a
	// record read before or during an update is never adopted after it. It is
	// held for the bookkeeping alone, never across a catalog call.
	settingsMu sync.Mutex
	// etcdUpdating is the etcd update in progress, closed when it ends; nil
	// when there is none.
	etcdUpdating chan struct{}
	// etcdUpdates counts the etcd updates begun on this node.
	etcdUpdates uint64

	// activeBackend is the Backend actually used for data operations. It
	// starts identical to rawBackend and is later replaced (never mutated
	// in place) by Manager with a *BarrierBackend wrapping rawBackend once
	// a per-database encryption barrier becomes available.
	activeBackend atomic.Pointer[backendHolder]

	// rawBackend is the original, unwrapped data-plane backend passed to
	// NewDatabase. It is immutable for the lifetime of the Database and is
	// always the base Manager wraps (or re-wraps) with barrier encryption,
	// so repeated wrapping can never nest one BarrierBackend inside another.
	rawBackend Backend

	// barrierMetaBackend holds this database's dedicated barrier bootstrap
	// key-material store (see Manager.openBarrierMetaBackend), kept
	// entirely separate from rawBackend/activeBackend so the barrier's own
	// root-key bytes never mix into the application data keyspace. nil when
	// no barrier has ever been registered for this database.
	barrierMetaBackend atomic.Pointer[backendHolder]

	status         atomic.Value // stores StatusType
	dataDir        string
	barrierEnabled atomic.Bool

	// statusMu serializes status transitions with the serving signal below,
	// so the signal is closed exactly once per stretch the database is not
	// open and replaced exactly once when it opens again. Status reads stay
	// lock-free.
	statusMu sync.Mutex

	// serving is closed when the database stops serving -- sealed, closed by
	// a drop, or failed -- and replaced by a fresh one when it opens again.
	serving atomic.Pointer[chan struct{}]

	// dropping is set by Manager.Drop (step 0) BEFORE it reclaims this
	// database's keyspace, and is what Manager.Get refuses on -- see
	// Dropping. It is deliberately NOT folded into status: status already
	// answers "is there an open backend to close" (see Close, and Drop
	// step 2, which is unaffected by a drop in progress), and Manager.
	// SetBarrierManager and Close both write status for reasons that have
	// nothing to do with a drop in flight. Overloading status with a third
	// meaning made both of those able to silently clear the fence; keeping
	// the two orthogonal is what makes the fence monotonic except through
	// Manager.Drop's own explicit rollback on a failed reclaim.
	dropping atomic.Bool

	// obsolete is set when the catalog no longer records this incarnation
	// and the entry could not yet be released. An obsolete entry is never
	// served: the manager refuses it with StaleDatabaseError until a release
	// removes it or a later read finds the record current again.
	obsolete atomic.Bool

	// incarnation distinguishes this database from every other database
	// ever created under its name: the value its drop-fence marker holds
	// while it is live, and the value every write to it is guarded by. Set
	// once, by Manager.Create or Manager.Open, before the database is
	// published; empty for a database created before incarnations existed
	// or with no store to mark. See Incarnation.
	incarnation string

	// ownerNode is the node the catalog records as holding the database
	// (DatabaseMeta.OwnerNode). Set once, like incarnation, before the
	// database is published; empty when any node opens it.
	ownerNode string

	// binding is the read-only binding block Info reports
	// (Manager.describeBinding). Set once, like ownerNode, before the
	// database is published; nil where the node describes no bindings.
	binding *DatabaseBinding
	// bindingNodes names a raft binding's replica nodes when Info is
	// served: its placement is written after the database opens, so the
	// nodes cannot be fixed with binding. Nil for every other binding.
	bindingNodes func() []string
	// openRefusal is the refusal the database was registered with instead
	// of an open store (Manager.registerRefused). Set once, like
	// incarnation, before the database is published; nil for every
	// database whose store was opened. See OpenRefusal.
	openRefusal error
}

// NewDatabase creates a Database from the given config and backend.
// The database starts in StatusOpen state.
// storeBackend is the backend the factory opened for db, under the
// database barrier when one wraps it (layerDatabaseBarrier): the store
// whose own root (DataRootOwner) and external directories
// (ExternalDirOwner) Drop removes and the root checks compare. A
// BarrierBackend reports neither, so read through it they would be lost
// and a barrier-enabled database's drop would leave its store root.
func (db *Database) storeBackend() Backend {
	if b, ok := db.rawBackend.(*BarrierBackend); ok {
		return b.inner
	}
	return db.rawBackend
}

func NewDatabase(config DatabaseConfig, backend Backend, dataDir string) *Database {
	db := &Database{
		rawBackend: backend,
		dataDir:    dataDir,
	}
	db.activeBackend.Store(&backendHolder{backend: backend})
	config.Objstore = config.Objstore.Clone()
	db.config.Store(&config)
	db.status.Store(StatusOpen)
	open := make(chan struct{})
	db.serving.Store(&open)
	return db
}

// Name returns the database name.
func (d *Database) Name() string {
	return d.config.Load().Name
}

// TenantID returns the tenant ID that owns this database.
func (d *Database) TenantID() string {
	return d.config.Load().TenantID
}

// ShardID returns the Raft shard ID assigned to this database, or 0 if
// no Raft configuration has been set.
func (d *Database) ShardID() uint64 {
	cfg := d.config.Load()
	if cfg.Raft == nil {
		return 0
	}
	return cfg.Raft.ShardID
}

// BackendType returns the backend type.
func (d *Database) BackendType() BackendType {
	return d.config.Load().Backend
}

// Config returns a copy of the database configuration.
func (d *Database) Config() DatabaseConfig {
	config := *d.config.Load()
	config.Objstore = config.Objstore.Clone()
	return config
}

// Backend returns the database backend actually used for data operations.
// This is the barrier-encrypting wrapper once a per-database barrier has
// been registered, or the raw backend otherwise.
func (d *Database) Backend() Backend {
	return d.activeBackend.Load().backend
}

// setActiveBackend replaces the Backend used for data operations without
// altering the immutable raw (unwrapped) backend recorded at construction.
// Manager calls this to layer barrier encryption over the raw backend once
// a barrier becomes available (at Create/Open time, or later via
// SetBarrierManager's re-registration).
func (d *Database) setActiveBackend(b Backend) {
	d.activeBackend.Store(&backendHolder{backend: b})
}

// rawDataBackend returns the original, unwrapped data-plane backend passed
// to NewDatabase. Manager always (re)wraps this -- never the possibly
// already-wrapped Backend() -- so repeated barrier (re)registration can
// never nest one BarrierBackend inside another.
func (d *Database) rawDataBackend() Backend {
	return d.rawBackend
}

// barrierMetaBackendRef returns the database's dedicated barrier bootstrap
// key-material backend, or nil if no barrier has ever been registered.
func (d *Database) barrierMetaBackendRef() Backend {
	h := d.barrierMetaBackend.Load()
	if h == nil {
		return nil
	}
	return h.backend
}

// setBarrierMetaBackend installs b as the database's barrier metadata
// backend, closing and replacing any previously-installed one. This keeps
// repeated barrier-manager (re)registration -- e.g. an in-process cluster
// migration rebuilding the registry -- from leaking the file handles of an
// orphaned prior metadata store.
func (d *Database) setBarrierMetaBackend(b Backend) {
	old := d.barrierMetaBackend.Swap(&backendHolder{backend: b})
	if old != nil && old.backend != nil {
		_ = old.backend.Close()
	}
}

// DataDir returns the resolved storage directory used by this database's
// data-plane backend.
func (d *Database) DataDir() string {
	return d.dataDir
}

// Status returns the current operational status.
func (d *Database) Status() StatusType {
	return d.status.Load().(StatusType) //nolint:errcheck // type assertion on a value this container only ever holds
}

// SetStatus sets the operational status of the database.
func (d *Database) SetStatus(status StatusType) {
	d.setStatus(status)
}

// setStatus records status and moves the serving signal with it: leaving
// StatusOpen closes the current signal, and returning to StatusOpen installs a
// fresh one.
func (d *Database) setStatus(status StatusType) {
	d.statusMu.Lock()
	defer d.statusMu.Unlock()
	d.status.Store(status)
	ch := d.serving.Load()
	closed := isClosed(*ch)
	switch {
	case status == StatusOpen && closed:
		fresh := make(chan struct{})
		d.serving.Store(&fresh)
	case status != StatusOpen && !closed:
		close(*ch)
	}
}

// isClosed reports whether ch is closed. ch is only ever closed, never sent
// on.
func isClosed(ch chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Unserved returns a channel that is closed once the database stops serving
// -- it is sealed, closed by a drop, or fails -- or that is already closed if
// it is not serving now. A long-lived reader (a watch or keep-alive stream)
// holds it from the moment it opens and ends when it closes, so it does not
// keep reading a database that was sealed or dropped under it. A database
// that opens again hands later callers a fresh channel.
func (d *Database) Unserved() <-chan struct{} {
	return *d.serving.Load()
}

// Incarnation returns the value that distinguishes this database from every
// other database ever created under its name. Every write to the database is
// guarded by it: its drop-fence marker holds exactly this value while the
// database is live, and a drop, or a new database created under the name,
// replaces it. Empty means the database has no incarnation of its own -- it
// predates incarnations, or it was created with no store to mark -- and is
// live while the marker is absent.
func (d *Database) Incarnation() string {
	return d.incarnation
}

// OpenRefusal returns the refusal this node registered the database with
// instead of opening its store: a catalog record whose backend this node does
// not serve, such as an object-storage database with no owning node on a
// clustered node (*SingleWriterBackendError). Such a database is listed, with
// status error, and droppable, and every request to it is refused with this
// error before any store is resolved or opened (the server's request
// resolver). It returns nil for every database whose store was opened.
func (d *Database) OpenRefusal() error {
	return d.openRefusal
}

// Dropping reports whether Manager.Drop has fenced this database ahead of
// reclaiming its keyspace (go-qrdb#482). It is independent of Status: a
// dropping database's underlying backend may still be open (Drop closes it
// in a later step) or, after a crash and restart, freshly reopened as
// StatusOpen or StatusSealed by Manager.Open -- Dropping stays true across
// either because it is restored from the database's own persisted metadata
// (DatabaseMeta.Dropping), not derived from Status.
func (d *Database) Dropping() bool {
	return d.dropping.Load()
}

// SetDropping sets or clears the drop fence. Manager.Drop sets it before
// reclaiming the keyspace and clears it again if the reclamation fails, so
// a failed drop is retryable rather than stuck permanently refusing.
func (d *Database) SetDropping(dropping bool) {
	d.dropping.Store(dropping)
}

// BarrierEnabled reports whether this database has barrier encryption enabled.
func (d *Database) BarrierEnabled() bool {
	return d.barrierEnabled.Load()
}

// SetBarrierEnabled sets the barrier enabled state.
func (d *Database) SetBarrierEnabled(enabled bool) {
	d.barrierEnabled.Store(enabled)
}

// ProtocolConfig returns the wire protocol configuration.
func (d *Database) ProtocolConfig() ProtocolConfig {
	return d.config.Load().Protocol
}

// UpdateProtocol atomically replaces the MySQL and PostgreSQL settings. It
// keeps the etcd setting, which UpdateEtcd replaces.
func (d *Database) UpdateProtocol(protocol ProtocolConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Protocol = old.Protocol.withSQLProtocols(protocol)
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// UpdateEtcd atomically replaces the etcd wire protocol configuration.
func (d *Database) UpdateEtcd(etcd *EtcdConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Protocol.Etcd = etcd
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// updateRaft atomically replaces the Raft configuration.
func (d *Database) updateRaft(raft *DatabaseRaftConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Raft = raft
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// updateReplicas atomically replaces the replication factor recorded on the
// database's config. It is meaningful only for a dedicated-raft database
// whose replica count changed via DatabaseService.ScaleForTenant; the
// replicated placement table (not this field) remains the authoritative
// record of which nodes host which replicas.
func (d *Database) updateReplicas(replicas int) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Replicas = replicas
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// updateBarrier atomically replaces the barrier configuration.
func (d *Database) updateBarrier(barrier *DatabaseBarrierConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Barrier = barrier
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// SQLConfig returns the database's SQL settings, nil when none were ever
// set (which means the defaults).
func (d *Database) SQLConfig() *SQLConfig {
	return d.config.Load().SQL
}

// updateSQL atomically replaces the SQL settings.
func (d *Database) updateSQL(sqlCfg *SQLConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.SQL = sqlCfg
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// adoptSettings makes the database's protocol and SQL settings those of its
// catalog record, which a settings update through another node rewrites
// without touching this node's entry. An entry already holding them is left
// as it is, so a lookup that finds nothing changed allocates nothing. It
// reports whether the etcd setting changed, for the listener to follow it.
func (d *Database) adoptSettings(protocol ProtocolConfig, sqlCfg *SQLConfig) (etcdChanged bool) {
	for {
		old := d.config.Load()
		if sameProtocol(old.Protocol, protocol) && sameSQL(old.SQL, sqlCfg) {
			return false
		}
		updated := *old
		updated.Protocol = protocol
		updated.SQL = sqlCfg
		if d.config.CompareAndSwap(old, &updated) {
			return !sameEtcd(old.Protocol.Etcd, protocol.Etcd)
		}
	}
}

// holdsSettings reports whether the database already applies these protocol
// and SQL settings, so adoptSettings would change nothing.
func (d *Database) holdsSettings(protocol ProtocolConfig, sqlCfg *SQLConfig) bool {
	cfg := d.config.Load()
	return sameProtocol(cfg.Protocol, protocol) && sameSQL(cfg.SQL, sqlCfg)
}

// beginEtcdUpdate starts an etcd update of the database on this node, after
// the one in progress, if any, and returns the function that ends it. Updates
// run one after the other, so the last one's setting is the one both the
// database and its catalog record are left with; each is bounded by its own
// catalog write.
func (d *Database) beginEtcdUpdate() (end func()) {
	for {
		d.settingsMu.Lock()
		running := d.etcdUpdating
		if running == nil {
			done := make(chan struct{})
			d.etcdUpdating = done
			d.etcdUpdates++
			d.settingsMu.Unlock()
			return func() {
				d.settingsMu.Lock()
				d.etcdUpdating = nil
				d.settingsMu.Unlock()
				close(done)
			}
		}
		d.settingsMu.Unlock()
		<-running
	}
}

// awaitEtcdUpdate waits until no etcd update of the database is in progress
// on this node, or ctx ends, and returns the number of updates begun so far:
// what adoptSettingsSince takes for a record read after this returns.
func (d *Database) awaitEtcdUpdate(ctx context.Context) (seen uint64, err error) {
	for {
		d.settingsMu.Lock()
		running, begun := d.etcdUpdating, d.etcdUpdates
		d.settingsMu.Unlock()
		if running == nil {
			return begun, nil
		}
		select {
		case <-running:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// adoptSettingsSince is adoptSettings for a record read since awaitEtcdUpdate
// returned seen. An etcd update begun after that may be newer than the
// record, which is then not adopted: current is false, and the record has to
// be read again.
func (d *Database) adoptSettingsSince(seen uint64, protocol ProtocolConfig, sqlCfg *SQLConfig) (etcdChanged, current bool) {
	d.settingsMu.Lock()
	defer d.settingsMu.Unlock()
	if d.etcdUpdates != seen {
		return false, false
	}
	return d.adoptSettings(protocol, sqlCfg), true
}

// sameProtocol reports whether a and b are the same protocol settings.
func sameProtocol(a, b ProtocolConfig) bool {
	if a.MySQL != b.MySQL || a.PostgreSQL != b.PostgreSQL || (a.Etcd == nil) != (b.Etcd == nil) {
		return false
	}
	return a.Etcd == nil || (a.Etcd.Enabled == b.Etcd.Enabled && a.Etcd.ListenAddr == b.Etcd.ListenAddr &&
		slices.Equal(a.Etcd.AdvertiseClientURLs, b.Etcd.AdvertiseClientURLs))
}

// updateConnection atomically replaces the connection configuration.
func (d *Database) updateConnection(conn *DatabaseConnectionConfig) {
	for {
		old := d.config.Load()
		updated := *old
		updated.Connection = conn
		if d.config.CompareAndSwap(old, &updated) {
			return
		}
	}
}

// sameSQL reports whether a and b are the same SQL settings.
func sameSQL(a, b *SQLConfig) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// reportedStatus returns StatusDropping when a drop is fencing the database
// (see Dropping), overriding whatever Status() would otherwise answer. This
// is the ONLY place StatusDropping is exposed -- the underlying status field
// is never itself set to it (see the dropping field's doc comment) -- so
// Info()/List() report a mid-drop database honestly without disturbing the
// separate bookkeeping Close() and Manager.SetBarrierManager depend on
// Status() for.
func (d *Database) reportedStatus() StatusType {
	if d.Dropping() {
		return StatusDropping
	}
	return d.Status()
}

// Info returns runtime information about this database.
func (d *Database) Info() DatabaseInfo {
	cfg := d.config.Load()
	info := DatabaseInfo{
		TenantID:     cfg.TenantID,
		Name:         cfg.Name,
		Backend:      cfg.Backend,
		Status:       d.reportedStatus(),
		Protocol:     cfg.Protocol,
		DataDir:      d.dataDir,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
		Replicas:     cfg.Replicas,
		DedicatedWAL: cfg.DedicatedWAL,
		Raft:         cfg.Raft,
		Barrier:      cfg.Barrier,
		Connection:   cfg.Connection,
		SQL:          cfg.SQL,
		OwnerNode:    d.ownerNode,
		Binding:      d.binding,
	}
	if d.binding != nil && d.bindingNodes != nil {
		if nodes := d.bindingNodes(); len(nodes) > 0 {
			b := *d.binding
			b.Nodes = nodes
			info.Binding = &b
		}
	}
	if cfg.Raft != nil {
		info.ShardID = cfg.Raft.ShardID
	}
	return info
}

// Close shuts down the database by closing its data-plane backend and (when
// present) its dedicated barrier metadata backend, then sets the status to
// StatusClosed. Closing the data-plane backend when it is barrier-wrapped
// also closes the underlying raw backend (BarrierBackend.Close forwards to
// its inner backend), so no separate close of rawDataBackend is needed.
//
// This is unaffected by Dropping: Manager.Drop's fence never touches Status,
// precisely so that Close (called from Drop step 2) keeps answering "was
// there an open backend to release" from Status alone, exactly as it did
// before the fence existed.
func (d *Database) Close() error {
	status := d.Status()
	if status != StatusOpen && status != StatusSealed {
		return &NotOpenError{Name: d.config.Load().Name}
	}
	var closeErr error
	if err := d.Backend().Close(); err != nil {
		closeErr = err
	}
	if mb := d.barrierMetaBackendRef(); mb != nil {
		if err := mb.Close(); err != nil && closeErr == nil {
			closeErr = err
		}
	}
	if closeErr != nil {
		d.setStatus(StatusError)
		return &CloseError{Name: d.config.Load().Name, Err: closeErr}
	}
	d.setStatus(StatusClosed)
	return nil
}
