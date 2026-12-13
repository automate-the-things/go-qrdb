package service

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// TenantTransferTenants is the part of the tenant service the tenant
// export/import store needs.
type TenantTransferTenants interface {
	GetTenant(ctx context.Context, tenantID string) (*tenant.TenantInfo, error)
	CreateTenant(ctx context.Context, id, name string, isolationType tenant.IsolationType, opts ...tenant.CreateTenantOption) (*tenant.TenantInfo, error)
	DeleteTenant(ctx context.Context, tenantID string) error
}

// TenantTransferDatabases is the part of the database manager the tenant
// export/import store needs. *database.Manager implements it.
type TenantTransferDatabases interface {
	TenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	GetOwned(name, tenantID string) (*database.Database, error)
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.Database, error)
	DropForTenant(ctx context.Context, name string) error
}

// tenantUndoer is the tenant service's UndoCreateTenant: a rollback of a
// create that, where the tenant-undo feature is active, leaves the id
// free to import again.
type tenantUndoer interface {
	UndoCreateTenant(ctx context.Context, tenantID string) error
}

// TenantTransferStore is the TenantDatabaseSource and TenantImportTarget
// over a node's database manager and tenant service: a tenant database's
// snapshot is its configuration and every key-value pair its data-plane
// view holds (SetDatabaseViews), and a restore creates the database for
// the tenant and writes those pairs through the new database's view.
type TenantTransferStore struct {
	dbs        TenantTransferDatabases
	tenants    TenantTransferTenants
	onboarding func() TenantOnboardingServicer
	provision  func() TenantDatabaseProvisioner
	views      atomic.Pointer[tenantDatabaseViewsBox]
}

// TenantDatabaseProvisioner creates and drops a tenant's databases the way
// the database API does: for a raft-isolated tenant that includes the
// database's dedicated shard and its placement entry, without which its
// data-plane view does not resolve. service.DatabaseServicer implements it.
type TenantDatabaseProvisioner interface {
	CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error)
	DropForTenant(ctx context.Context, name string) error
}

// WithTenantDatabaseProvisioner names the database service an import
// creates its databases through, and a failed import drops them through.
// provision is read at each call: a node may wire its database service
// after the store is built. Without one, or when it returns nil, the
// store's TenantTransferDatabases creates and drops them.
func WithTenantDatabaseProvisioner(provision func() TenantDatabaseProvisioner) TenantTransferStoreOption {
	return func(s *TenantTransferStore) {
		s.provision = provision
	}
}

// provisioner returns the configured TenantDatabaseProvisioner, or nil.
func (s *TenantTransferStore) provisioner() TenantDatabaseProvisioner {
	if s.provision == nil {
		return nil
	}
	return s.provision()
}

// SetTenantTransferViews installs views on the TenantTransferStore that
// SetTenantTransferStore installed on svc (TenantTransferStore.
// SetDatabaseViews). A svc with no such store, or a nil views, is left
// unchanged.
func SetTenantTransferViews(svc BackupServicer, views TenantDatabaseViews) {
	bs, ok := svc.(*BackupService)
	if !ok || bs == nil || views == nil {
		return
	}
	bs.transfer.mu.RLock()
	src, dst := bs.transfer.src, bs.transfer.dst
	bs.transfer.mu.RUnlock()
	for _, store := range []any{src, dst} {
		if ts, ok := store.(*TenantTransferStore); ok && ts != nil {
			ts.SetDatabaseViews(views)
		}
	}
}

// TenantDatabaseViews resolves the per-(tenant, database) key-value view
// the data plane serves a database through: the "<tenant>/<db>/" namespace
// of the shared or volume store, or a raft-isolated database's own shard.
// It is where every API write to the database lands, so it is what an
// export reads and an import writes; the database's own Backend() holds
// none of that data. The server's service.Registry implements it.
type TenantDatabaseViews interface {
	MVCCService(tenantID, db string) (MVCCKVServicer, error)
}

type tenantDatabaseViewsBox struct {
	views TenantDatabaseViews
}

// SetDatabaseViews installs the resolver SnapshotTenantDatabase reads and
// RestoreTenantDatabase writes through. A node installs its server's
// service registry once the server is built, after the store. A nil views
// leaves the store unchanged.
func (s *TenantTransferStore) SetDatabaseViews(views TenantDatabaseViews) {
	if views == nil {
		return
	}
	s.views.Store(&tenantDatabaseViewsBox{views: views})
}

// databaseView returns (tenantID, name)'s key-value view. It refuses
// (TenantTransferViewsNotInstalledError) when no resolver is installed.
func (s *TenantTransferStore) databaseView(tenantID, name string) (MVCCKVServicer, error) {
	box := s.views.Load()
	if box == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	view, err := box.views.MVCCService(tenantID, name)
	if err != nil {
		return nil, err
	}
	if view == nil {
		return nil, &TenantTransferViewsNotInstalledError{}
	}
	return view, nil
}

// TenantTransferViewsNotInstalledError refuses a tenant export or import
// on a store with no data-plane views installed (SetDatabaseViews): a
// database's own Backend() holds none of the data the API wrote to it, so
// reading or writing it there would move nothing.
type TenantTransferViewsNotInstalledError struct{}

func (e *TenantTransferViewsNotInstalledError) Error() string {
	return "service: tenant export and import need the node's data-plane views, and none are installed"
}

// TenantTransferStoreOption configures a TenantTransferStore.
type TenantTransferStoreOption func(*TenantTransferStore)

// WithTenantImportOnboarding names the tenant-create service an import
// creates its tenant through, so an imported tenant gets its first admin
// exactly as a created one does. onboarding is read at each import: a
// node wires its tenant-create service after the store is built.
func WithTenantImportOnboarding(onboarding func() TenantOnboardingServicer) TenantTransferStoreOption {
	return func(s *TenantTransferStore) {
		s.onboarding = onboarding
	}
}

// NewTenantTransferStore returns the store over dbs and tenants.
func NewTenantTransferStore(dbs TenantTransferDatabases, tenants TenantTransferTenants, opts ...TenantTransferStoreOption) *TenantTransferStore {
	s := &TenantTransferStore{dbs: dbs, tenants: tenants}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

var (
	_ TenantDatabaseSource = (*TenantTransferStore)(nil)
	_ TenantImportTarget   = (*TenantTransferStore)(nil)
)

// DescribeTenant returns the tenant's name and isolation rung.
func (s *TenantTransferStore) DescribeTenant(ctx context.Context, tenantID string) (string, tenant.IsolationType, error) {
	info, err := s.tenants.GetTenant(ctx, tenantID)
	if err != nil {
		return "", "", err
	}
	return info.Name, info.IsolationType, nil
}

// ListTenantDatabases returns the names of every database tenantID owns.
func (s *TenantTransferStore) ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error) {
	if _, err := s.tenants.GetTenant(ctx, tenantID); err != nil {
		return nil, err
	}
	return s.dbs.TenantDatabases(ctx, tenantID)
}

// SnapshotTenantDatabase reads one of tenantID's databases whole.
func (s *TenantTransferStore) SnapshotTenantDatabase(ctx context.Context, tenantID, name string) ([]byte, error) {
	db, err := s.dbs.GetOwned(name, tenantID)
	if err != nil {
		return nil, err
	}
	kvs, err := s.snapshotPairs(ctx, db, tenantID, name)
	if err != nil {
		return nil, err
	}
	cfg := db.Config()
	return encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
	}, kvs)
}

// CreateImportedTenant creates the tenant on the given rung through the
// tenant-create service (WithTenantImportOnboarding), with the first admin
// firstAdmin names: the same request, checks and tenant.WithFirstAdmin
// binder a tenant create runs, so an admin that cannot be bound leaves no
// tenant behind. The tenant's id, name and rung are the import's; nothing
// about the admin comes from the bundle. An import that names no admin is
// refused as a create that names none is.
func (s *TenantTransferStore) CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest) (*OnboardTenantResult, error) {
	if firstAdmin == nil || firstAdmin.AdminUsername == "" {
		return nil, &TenantOnboardingFieldError{Field: "admin_username"}
	}
	var onboarding TenantOnboardingServicer
	if s.onboarding != nil {
		onboarding = s.onboarding()
	}
	if onboarding == nil {
		return nil, &TenantOnboardingNotConfiguredError{}
	}
	req := *firstAdmin
	req.ID, req.Name, req.IsolationType = tenantID, name, isolation
	return onboarding.OnboardTenant(ctx, &req)
}

// RestoreTenantDatabase creates the database for tenantID and writes the
// snapshot's pairs into it.
func (s *TenantTransferStore) RestoreTenantDatabase(ctx context.Context, tenantID, name string, data []byte) error {
	cfg, kvs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		return err
	}
	if s.views.Load() == nil {
		return &TenantTransferViewsNotInstalledError{}
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	dbCfg := database.DatabaseConfig{
		Name:         name,
		Backend:      cfg.Backend,
		Protocol:     cfg.Protocol,
		Mode:         cfg.Mode,
		StorageCodec: cfg.StorageCodec,
	}
	if p := s.provisioner(); p != nil {
		_, err = p.CreateForTenant(tctx, dbCfg)
	} else {
		_, err = s.dbs.CreateForTenant(tctx, dbCfg)
	}
	if err != nil {
		return err
	}
	if len(kvs) == 0 {
		return nil
	}
	view, err := s.databaseView(tenantID, name)
	if err != nil {
		return err
	}
	for _, kv := range kvs {
		if err := view.Put(tctx, string(kv.Key), kv.Value); err != nil {
			return err
		}
	}
	return nil
}

// snapshotPairs returns every key-value pair of (tenantID, name), sorted
// by key: read through the database's view when a resolver is installed
// (keys relative to the database's namespace), else from its backend.
// ListAll, not List: the database's internal records (time-series
// indexes, collection documents) are its data too.
func (s *TenantTransferStore) snapshotPairs(ctx context.Context, db *database.Database, tenantID, name string) ([]database.KeyValue, error) {
	view, err := s.databaseView(tenantID, name)
	if err != nil {
		return nil, err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	keys, err := view.ListAll(tctx, "")
	if err != nil {
		return nil, err
	}
	sort.Strings(keys)
	kvs := make([]database.KeyValue, 0, len(keys))
	for _, key := range keys {
		value, err := view.Get(tctx, key)
		if err != nil {
			var missing *KeyNotFoundError
			if errors.As(err, &missing) {
				// Deleted between the listing and the read: the pairs
				// read so far are no longer one point in time.
				return nil, &TenantDatabaseChangedError{TenantID: tenantID, Database: name}
			}
			return nil, err
		}
		kvs = append(kvs, database.KeyValue{Key: []byte(key), Value: value})
	}
	return kvs, nil
}

// DeleteImportedTenant drops every database of tenantID, then undoes the
// tenant's create.
func (s *TenantTransferStore) DeleteImportedTenant(ctx context.Context, tenantID string) error {
	names, err := s.dbs.TenantDatabases(ctx, tenantID)
	if err != nil {
		return err
	}
	tctx := tenant.WithTenantID(ctx, tenantID)
	drop := s.dbs.DropForTenant
	if p := s.provisioner(); p != nil {
		drop = p.DropForTenant
	}
	var errs []error
	for _, name := range names {
		if err := drop(tctx, name); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	if u, ok := s.tenants.(tenantUndoer); ok {
		return u.UndoCreateTenant(ctx, tenantID)
	}
	return s.tenants.DeleteTenant(ctx, tenantID)
}

// tenantDatabaseSnapshotVersion is the format version of a tenant
// database snapshot.
const tenantDatabaseSnapshotVersion = 1

// tenantDatabaseSnapshotConfig is the part of a database's configuration
// a snapshot carries. Node-local placement (data directory, owner node,
// shard) is the importing node's to choose.
type tenantDatabaseSnapshotConfig struct {
	Backend      database.BackendType    `json:"backend,omitempty"`
	Protocol     database.ProtocolConfig `json:"protocol"`
	Mode         database.DatabaseMode   `json:"mode,omitempty"`
	StorageCodec string                  `json:"storage_codec,omitempty"`
}

// encodeTenantDatabaseSnapshot frames a snapshot: version byte, the
// length-prefixed JSON configuration, the pair count, then each key and
// value length-prefixed.
func encodeTenantDatabaseSnapshot(cfg tenantDatabaseSnapshotConfig, kvs []database.KeyValue) ([]byte, error) {
	header, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	if err := lenPrefixedFits("snapshot configuration", header); err != nil {
		return nil, err
	}
	for _, kv := range kvs {
		if err := lenPrefixedFits("key", kv.Key); err != nil {
			return nil, err
		}
		if err := lenPrefixedFits("value of a key", kv.Value); err != nil {
			return nil, err
		}
	}
	var buf bytes.Buffer
	buf.WriteByte(tenantDatabaseSnapshotVersion)
	writeLenPrefixed(&buf, header)
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(kvs)))
	buf.Write(n[:])
	for _, kv := range kvs {
		writeLenPrefixed(&buf, kv.Key)
		writeLenPrefixed(&buf, kv.Value)
	}
	return buf.Bytes(), nil
}

// TenantDatabaseChangedError refuses a snapshot of a database that
// changed while it was read: a key it listed was gone when read. The
// export is retried, never completed with the key skipped.
type TenantDatabaseChangedError struct {
	TenantID string
	Database string
}

func (e *TenantDatabaseChangedError) Error() string {
	return "service: tenant " + e.TenantID + " database " + e.Database + " changed while it was exported; retry the export"
}

// TenantDatabaseSnapshotError refuses a tenant database snapshot that
// does not decode.
type TenantDatabaseSnapshotError struct {
	Reason string
}

func (e *TenantDatabaseSnapshotError) Error() string {
	return "service: tenant database snapshot: " + e.Reason
}

func decodeTenantDatabaseSnapshot(data []byte) (tenantDatabaseSnapshotConfig, []database.KeyValue, error) {
	var cfg tenantDatabaseSnapshotConfig
	if len(data) < 1 || data[0] != tenantDatabaseSnapshotVersion {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "unknown format version"}
	}
	rest := data[1:]
	next := func() ([]byte, bool) {
		if len(rest) < 4 {
			return nil, false
		}
		n := uint64(binary.BigEndian.Uint32(rest))
		if uint64(len(rest)-4) < n {
			return nil, false
		}
		end := 4 + int(n)
		field := rest[4:end]
		rest = rest[end:]
		return field, true
	}
	header, ok := next()
	if !ok {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated configuration"}
	}
	if err := json.Unmarshal(header, &cfg); err != nil {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "configuration does not decode"}
	}
	if len(rest) < 8 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated pair count"}
	}
	count := binary.BigEndian.Uint64(rest)
	rest = rest[8:]
	// Every pair takes at least two 4-byte length prefixes.
	if count > uint64(len(rest))/8 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "pair count exceeds the snapshot"}
	}
	kvs := make([]database.KeyValue, 0, count)
	for i := uint64(0); i < count; i++ {
		k, ok := next()
		if !ok {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated key"}
		}
		v, ok := next()
		if !ok {
			return cfg, nil, &TenantDatabaseSnapshotError{Reason: "truncated value"}
		}
		kvs = append(kvs, database.KeyValue{Key: append([]byte(nil), k...), Value: append([]byte(nil), v...)})
	}
	if len(rest) != 0 {
		return cfg, nil, &TenantDatabaseSnapshotError{Reason: "trailing bytes"}
	}
	return cfg, kvs, nil
}

// tenantTransfer is the store a BackupService exports from and imports
// into on behalf of a transport (SetTenantTransferStore).
type tenantTransfer struct {
	mu  sync.RWMutex
	src TenantDatabaseSource
	dst TenantImportTarget
}

// TenantTransferServicer is the tenant export/import surface the wire
// transports serve. *BackupService implements it over the store
// SetTenantTransferStore installs; a transport whose BackupServicer does
// not implement it refuses both verbs as unimplemented.
type TenantTransferServicer interface {
	// ExportTenantBundle seals every database of opts.TenantID into a
	// signed bundle. TenantName and Isolation default to the tenant's own.
	ExportTenantBundle(ctx context.Context, opts ExportTenantOptions) (*TenantExportResult, error)
	// ImportTenantBundle verifies a bundle and creates its tenant, with
	// its databases, on opts.Isolation.
	ImportTenantBundle(ctx context.Context, opts ImportTenantOptions) (*TenantImportResult, error)
}

var _ TenantTransferServicer = (*BackupService)(nil)

// tenantDescriber is a TenantDatabaseSource that also knows a tenant's
// name and isolation rung (TenantTransferStore).
type tenantDescriber interface {
	DescribeTenant(ctx context.Context, tenantID string) (string, tenant.IsolationType, error)
}

// SetTenantTransferStore installs the source ExportTenantBundle reads and
// the target ImportTenantBundle writes. A nil svc, a svc that is not a
// *BackupService, or a nil src or dst leaves it unchanged.
func SetTenantTransferStore(svc BackupServicer, src TenantDatabaseSource, dst TenantImportTarget) {
	bs, ok := svc.(*BackupService)
	if !ok || bs == nil || src == nil || dst == nil {
		return
	}
	bs.transfer.mu.Lock()
	bs.transfer.src, bs.transfer.dst = src, dst
	bs.transfer.mu.Unlock()
}

// TenantTransferNotConfiguredError refuses a tenant export or import on
// a node with no tenant service or database manager to serve it.
type TenantTransferNotConfiguredError struct{}

func (e *TenantTransferNotConfiguredError) Error() string {
	return "service: tenant export and import are not configured on this node"
}

// ExportTenantBundle implements TenantTransferServicer.
func (s *BackupService) ExportTenantBundle(ctx context.Context, opts ExportTenantOptions) (*TenantExportResult, error) {
	s.transfer.mu.RLock()
	src := s.transfer.src
	s.transfer.mu.RUnlock()
	if src == nil {
		return nil, &TenantTransferNotConfiguredError{}
	}
	if d, ok := src.(tenantDescriber); ok && opts.TenantID != "" && (opts.TenantName == "" || opts.Isolation == "") {
		name, isolation, err := d.DescribeTenant(ctx, opts.TenantID)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
		if opts.TenantName == "" {
			opts.TenantName = name
		}
		if opts.Isolation == "" {
			opts.Isolation = isolation
		}
	}
	return s.ExportTenant(ctx, src, opts)
}

// ImportTenantBundle implements TenantTransferServicer.
func (s *BackupService) ImportTenantBundle(ctx context.Context, opts ImportTenantOptions) (*TenantImportResult, error) {
	s.transfer.mu.RLock()
	dst := s.transfer.dst
	s.transfer.mu.RUnlock()
	if dst == nil {
		return nil, &TenantTransferNotConfiguredError{}
	}
	return s.ImportTenant(ctx, dst, opts)
}
