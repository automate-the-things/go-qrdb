//go:build qrdb_sql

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

package provider

import (
	"context"
	"errors"
	"sort"
	"strings"

	sqle "github.com/dolthub/go-mysql-server/sql"
	"github.com/dolthub/vitess/go/mysql"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/entity"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/sql/pgcatalog"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// Compile-time interface assertions.
var (
	_ sqle.DatabaseProvider        = (*Provider)(nil)
	_ sqle.MutableDatabaseProvider = (*Provider)(nil)
	_ sqle.Database                = (*Database)(nil)
)

// ProtocolType identifies a SQL wire protocol for filtering which
// databases are visible to a given listener.
type ProtocolType string

const (
	// ProtocolAny matches all databases regardless of SQL configuration.
	ProtocolAny ProtocolType = ""

	// ProtocolMySQL matches databases that have MySQL wire protocol enabled.
	ProtocolMySQL ProtocolType = "mysql"

	// ProtocolPostgreSQL matches databases that have PostgreSQL wire protocol enabled.
	ProtocolPostgreSQL ProtocolType = "postgresql"
)

// Provider implements sql.DatabaseProvider and sql.MutableDatabaseProvider
// for QRDB. In legacy mode it serves a single database (configured name,
// default "qrdb") whose tables are backed by the KV service layer. When
// backed by a database.Manager, it exposes all managed databases and
// supports CREATE DATABASE / DROP DATABASE operations.
type Provider struct {
	dbName        string                     // legacy single-database name
	kvSvc         service.KVServicer         // shared KV service for table access
	manager       *database.Manager          // nil when using legacy single-database mode
	protocol      ProtocolType               // empty means allow all databases
	collectionSvc service.CollectionServicer // nil when collections are not available
	indexSvc      index.IndexServicer        // nil when index acceleration is not available
	readOnly      bool                       // true strips write capability from every served table
	prescopedKV   bool                       // true when kvSvc is already scoped to the caller's namespace
	registry      service.Registry           // nil when relational tables are not available

	// databaseSvc is the tenant-scoped database lifecycle CREATE DATABASE
	// and DROP DATABASE go through -- the same service every API transport
	// uses, so ownership, quota and entitlement are enforced once. nil
	// confines the lifecycle to system-tenant sessions (see CreateDatabase).
	databaseSvc service.DatabaseServicer

	// lifecycleAuthz authorizes CREATE DATABASE (databases:create) and DROP
	// DATABASE (databases:delete) against the session's tenant. nil confines
	// the lifecycle to system-tenant sessions, which only exist on a listener
	// with no authentication configured.
	lifecycleAuthz DatabaseLifecycleAuthorizer

	// sharedDefaultDB is the configured default SQL database
	// (sql.default_database), which exists for every tenant: each session
	// sees its own tenant's "<tenant>/<db>/" namespace of it, exactly as the
	// service registry resolves it. Empty shares nothing.
	sharedDefaultDB string
	sqlConfigOf     SQLConfigResolver // nil means every database runs the default (optimistic)

	// estimates is the planner row-count estimate cache every relational
	// table this provider serves answers RowCount and DataLength from (see
	// row_estimate.go). One per provider, so it lives as long as the engine
	// the provider fronts.
	estimates *rowEstimates
}

// WithSharedDefaultDatabase marks name, the configured default SQL
// database, as existing for every tenant, as the service registry treats it
// (server.WithSharedSQLDefaultDatabase). Every other database is visible only
// to the tenant that owns it.
func WithSharedDefaultDatabase(name string) func(*Provider) {
	return func(prov *Provider) {
		prov.sharedDefaultDB = name
	}
}

// DatabaseLifecycleAuthorizer authorizes a database lifecycle statement for
// the identity carried by ctx against an explicit target tenant. It is
// satisfied by *middleware.AuthMiddleware, the same authorizer every API
// transport consults for databases:create and databases:delete.
type DatabaseLifecycleAuthorizer interface {
	AuthorizeTenant(ctx context.Context, targetTenantID string, perm permission.Permission) error
}

// WithDatabaseService returns a functional option that routes CREATE
// DATABASE and DROP DATABASE through svc's tenant-scoped CreateForTenant and
// DropForTenant, so a SQL session creates a database its own tenant owns,
// inside that tenant's quota, and can drop only a database its tenant owns.
func WithDatabaseService(svc service.DatabaseServicer) func(*Provider) {
	return func(prov *Provider) {
		prov.databaseSvc = svc
	}
}

// WithLifecycleAuthorizer returns a functional option that checks
// databases:create and databases:delete for CREATE DATABASE and DROP
// DATABASE -- the RBAC half of the lifecycle, which the SQL privilege plane
// defers to by design (see pkg/sql/privilege).
func WithLifecycleAuthorizer(a DatabaseLifecycleAuthorizer) func(*Provider) {
	return func(prov *Provider) {
		prov.lifecycleAuthz = a
	}
}

// SQLConfigResolver returns the SQL settings of database name owned by
// tenantID, nil when it has none (the defaults).
type SQLConfigResolver func(tenantID, name string) *database.SQLConfig

// WithSQLConfig returns a functional option that supplies how a database's
// SQL settings -- its sql.concurrency -- are resolved. A provider built with
// NewManagerProvider resolves them from its manager without this option.
func WithSQLConfig(resolve SQLConfigResolver) func(*Provider) {
	return func(prov *Provider) {
		prov.sqlConfigOf = resolve
	}
}

// WithProtocol returns a functional option that sets the protocol filter
// on the Provider. When set, only databases that have the corresponding
// SQL wire protocol enabled will be visible.
func WithProtocol(p ProtocolType) func(*Provider) {
	return func(prov *Provider) {
		prov.protocol = p
	}
}

// WithCollectionService returns a functional option that sets the
// CollectionServicer on the Provider. When set, collection tables
// are dynamically resolved alongside static engine tables.
func WithCollectionService(svc service.CollectionServicer) func(*Provider) {
	return func(prov *Provider) {
		prov.collectionSvc = svc
	}
}

// WithIndexService returns a functional option that sets the
// IndexServicer on the Provider. When set, KV and collection tables
// can use secondary indexes to accelerate SQL WHERE clause evaluation.
func WithIndexService(svc index.IndexServicer) func(*Provider) {
	return func(prov *Provider) {
		prov.indexSvc = svc
	}
}

// WithReadOnly returns a functional option that makes every table served by
// the Provider read-only: the InsertableTable, UpdatableTable,
// DeletableTable, and ReplaceableTable capability interfaces are stripped
// structurally (see readOnlyTable), regardless of what the underlying
// concrete table implementation supports. DML statements (INSERT/UPDATE/
// DELETE/REPLACE) therefore fail during analysis rather than reaching the
// KV/entity writers, independent of the caller's granted permission.
func WithReadOnly() func(*Provider) {
	return func(prov *Provider) {
		prov.readOnly = true
	}
}

// WithPrescopedKV returns a functional option indicating that kvSvc is
// already scoped to the caller's composite (tenant, database) namespace —
// for example, resolved through service.Registry.KVService, which enforces
// per-tenant barrier/quota/isolation and routes IsolationRaft/
// IsolationVolume tenants to their dedicated backend. When set, KV and
// entity table implementations use bare keys instead of composing their own
// "<tenant>/<db>/" prefix, avoiding a second (incorrect) layer of
// namespacing on top of the one the registry already applied.
func WithPrescopedKV() func(*Provider) {
	return func(prov *Provider) {
		prov.prescopedKV = true
	}
}

// WithRegistry returns a functional option that sets the service.Registry on
// the Provider. When set, GetTableInsensitive additionally resolves
// user-defined relational tables (the tables CREATE TABLE produces) through
// reg.TableService/MVCCService/KVService, scoped to the SQL session's
// tenant. Resolution happens lazily, per call to GetTableInsensitive, rather
// than once at Provider/Database construction time: unlike the ad-hoc SQL
// query service (pkg/sql/query), which builds one Provider per query and
// therefore already knows its caller's tenant up front, a Provider serving
// the MySQL/PostgreSQL wire-protocol listeners is long-lived and multiplexes
// many connections -- and therefore many different tenants -- over its
// lifetime, so the tenant is only known once a session (via *sqle.Context)
// is available. See Database.relationalTable.
func WithRegistry(reg service.Registry) func(*Provider) {
	return func(prov *Provider) {
		prov.registry = reg
	}
}

// NewProvider creates a new Provider that serves a single database with the
// given name, backed by the provided KV service. This is the legacy
// constructor that does not support CREATE/DROP DATABASE; it is also used
// outside a database.Manager context (the Wails SQL binding, the ad-hoc SQL
// query service, and similar embedded contexts). Optional functional options
// (e.g. WithReadOnly, WithPrescopedKV, WithRegistry) configure the served
// tables' capabilities and namespace scoping. Every compiled-in engine's
// tables are always exposed under reserved qrdb_ names (OD-12 B): there is
// no per-database engine selector to scope them by.
func NewProvider(dbName string, kvSvc service.KVServicer, opts ...func(*Provider)) *Provider {
	p := &Provider{
		dbName:    dbName,
		kvSvc:     kvSvc,
		estimates: newRowEstimates(),
	}
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// NewManagerProvider creates a Provider backed by a database.Manager.
// It exposes all databases from the manager as SQL databases and supports
// CREATE DATABASE / DROP DATABASE via the MutableDatabaseProvider interface.
// Optional functional options (e.g., WithProtocol) can be used to configure
// protocol-level filtering.
func NewManagerProvider(manager *database.Manager, kvSvc service.KVServicer, opts ...func(*Provider)) *Provider {
	p := &Provider{
		manager:   manager,
		kvSvc:     kvSvc,
		estimates: newRowEstimates(),
	}
	p.sqlConfigOf = p.managerSQLConfig
	for _, opt := range opts {
		opt(p)
	}
	return p
}

// managerSQLConfig resolves the SQL settings of name as tenantID addresses
// it (tenantDatabase) from the manager's catalog.
func (p *Provider) managerSQLConfig(tenantID, name string) *database.SQLConfig {
	db, err := p.tenantDatabase(tenantID, name)
	if err != nil {
		return nil
	}
	return db.SQLConfig()
}

// isAllowed reports whether the given database is visible under the
// provider's current protocol filter. ProtocolAny allows all databases.
func (p *Provider) isAllowed(db *database.Database) bool {
	return p.servesProtocol(db.ProtocolConfig())
}

// servesProtocol reports whether a database with protocol configuration cfg
// is served by this provider's wire protocol.
func (p *Provider) servesProtocol(cfg database.ProtocolConfig) bool {
	switch p.protocol {
	case ProtocolAny:
		return true
	case ProtocolMySQL:
		return cfg.MySQL
	case ProtocolPostgreSQL:
		return cfg.PostgreSQL
	default:
		return true
	}
}

// newDatabase builds the sql.Database served for name, carrying the
// provider's service wiring and scoping flags. When the provider is
// read-only the result is wrapped so that DDL-capability interfaces are
// structurally unreachable (see readOnlyDatabase); this is the single place
// that decision is made, so no construction site can forget it.
func (p *Provider) newDatabase(name string) sqle.Database {
	db := &Database{
		name:          name,
		kvSvc:         p.kvSvc,
		collectionSvc: p.collectionSvc,
		indexSvc:      p.indexSvc,
		readOnly:      p.readOnly,
		prescopedKV:   p.prescopedKV,
		registry:      p.registry,
		sqlConfigOf:   p.sqlConfigOf,
		postgres:      p.servesPGCatalog(),
		estimates:     p.estimates,
	}
	if p.readOnly {
		return newReadOnlyDatabase(db)
	}
	return db
}

// Registry returns the service.Registry the provider was built with, or nil
// when relational tables are not available (see WithRegistry).
//
// It exists so that components which are handed the go-mysql-server catalog
// rather than the Provider -- the SQL authorization handler and the
// GRANT/REVOKE rewrite rule, both of which reach the provider through
// analyzer.Catalog.DbProvider and a narrow local interface -- can resolve the
// per-(tenant, database) privilege catalog without importing this package.
func (p *Provider) Registry() service.Registry {
	return p.registry
}

// Database returns a sql.Database for the given name. When backed by a
// manager, it looks up the database by name and applies protocol filtering;
// otherwise it falls back to legacy single-database mode.
//
// MySQLSchemaName is reserved and always resolves to the empty stand-in
// schema (see mysql_schema.go), never to a user database: go-mysql-server's
// plan builder resolves it while building every GRANT, REVOKE, and SHOW
// GRANTS statement. CreateDatabase refuses the name for the same reason, so
// the reservation cannot shadow a database a caller was allowed to create.
func (p *Provider) Database(ctx *sqle.Context, name string) (sqle.Database, error) {
	if strings.EqualFold(name, MySQLSchemaName) {
		return mysqlSchema{}, nil
	}
	if p.servesPGCatalog() && strings.EqualFold(name, pgcatalog.SchemaName) {
		return pgcatalog.New(), nil
	}
	if p.manager != nil {
		db, ok := p.sessionDatabase(ctx, name)
		if !ok {
			return nil, &DatabaseNotFoundError{Name: name}
		}
		if !p.isAllowed(db) {
			return nil, &DatabaseNotFoundError{Name: name}
		}
		return p.newDatabase(name), nil
	}
	// Legacy single-database mode.
	if !strings.EqualFold(name, p.dbName) {
		return nil, &DatabaseNotFoundError{Name: name}
	}
	return p.newDatabase(p.dbName), nil
}

// servesPGCatalog reports whether this provider serves the PostgreSQL
// system catalogue (see pkg/sql/pgcatalog).
//
// It is gated on the protocol filter rather than served unconditionally so
// that the MySQL endpoint's namespace is untouched: pg_type is a
// PostgreSQL relation, and a MySQL client has no more business resolving
// it than a PostgreSQL client has resolving MySQL's grant tables. The
// pgcatalog relations exist to answer PostgreSQL clients' introspection
// queries, and only the PostgreSQL listener has any.
func (p *Provider) servesPGCatalog() bool {
	return p.protocol == ProtocolPostgreSQL
}

// HasDatabase reports whether the named database exists for the session.
// When backed by a manager it answers only for databases the session's
// tenant owns -- another tenant's database is reported absent, exactly like a
// name nobody holds, because database names are one node-wide namespace and
// answering for every tenant told a session which names other tenants use.
// Otherwise it checks the single legacy database name.
//
// pg_catalog answers true on a PostgreSQL provider for the same reason
// Database resolves it: a schema a caller can select from is a schema that
// exists.
func (p *Provider) HasDatabase(ctx *sqle.Context, name string) bool {
	if p.servesPGCatalog() && strings.EqualFold(name, pgcatalog.SchemaName) {
		return true
	}
	if p.manager != nil {
		_, ok := p.sessionDatabase(ctx, name)
		return ok
	}
	return strings.EqualFold(name, p.dbName)
}

// AllDatabases returns all available databases. When backed by a manager,
// it returns all managed databases filtered by the provider's protocol
// setting; otherwise it returns just the single legacy database.
//
// pg_catalog is deliberately absent, exactly as MySQLSchemaName is: this
// method is what SHOW DATABASES and information_schema enumerate, and
// pg_catalog is an implicit per-session schema qrdb serves so PostgreSQL
// clients can introspect, not a database anything created or can drop.
// Listing it would also make pg_class report on pg_class.
//
// The result is scoped to the session's tenant. The database manager is
// node-local and holds every tenant's databases side by side, so an
// unfiltered enumeration disclosed one tenant's database names to every
// other tenant through SHOW DATABASES, information_schema, and
// pg_catalog.pg_namespace/pg_class -- the last of which also names their
// tables. Data access was never reachable that way (service.Registry
// resolves every read and write against the session's own tenant, so a
// cross-tenant name 404s), but the names themselves were, and a tenant's
// schema is its own business.
func (p *Provider) AllDatabases(ctx *sqle.Context) []sqle.Database {
	if p.manager == nil {
		return []sqle.Database{p.newDatabase(p.dbName)}
	}
	// The replicated catalog, not what this node has opened: a database
	// created through another node is listed before anything here opens it.
	tenantID := providerSessionTenantID(ctx)
	metas, err := p.manager.TenantRecords(providerContext(ctx), tenantID)
	if err != nil {
		p.warnEnumeration(ctx, &DatabaseEnumerationError{TenantID: tenantID, Err: err})
		return nil
	}
	names := make([]string, 0, len(metas)+1)
	shadowed := false
	for _, meta := range metas {
		// A tenant's own database of the shared default's name is the one
		// its session resolves (tenantDatabase), so it hides the shared one
		// -- open here or not, and whichever protocols it serves.
		if p.sharedDefaultDB != "" && strings.EqualFold(meta.Name, p.sharedDefaultDB) {
			shadowed = true
		}
		// A fenced database fails every lookup (GetOwned), so it is not listed.
		if meta.Dropping || !p.servesProtocol(meta.Protocol) {
			continue
		}
		names = append(names, meta.Name)
	}
	if p.sharedDefaultDB != "" && !shadowed && tenantid.Normalize(tenantID) != tenantid.System {
		if db, err := p.tenantDatabase(tenantID, p.sharedDefaultDB); err == nil && p.isAllowed(db) {
			names = append(names, p.sharedDefaultDB)
			sort.Strings(names)
		}
	}
	dbs := make([]sqle.Database, 0, len(names))
	for _, name := range names {
		dbs = append(dbs, p.newDatabase(name))
	}
	return dbs
}

// warnEnumeration raises err, a failed database enumeration, as an
// error-level warning on the session: AllDatabases has no error return, and
// an empty list on its own would read as a tenant with no databases.
func (p *Provider) warnEnumeration(ctx *sqle.Context, err *DatabaseEnumerationError) {
	if ctx == nil || ctx.Session == nil {
		return
	}
	ctx.Session.Warn(&sqle.Warning{Level: "Error", Message: err.Error(), Code: mysql.ERUnknownError})
}

// sessionDatabase returns the managed database name when the session's tenant
// owns it, with the same ownership rule AllDatabases lists by.
func (p *Provider) sessionDatabase(ctx *sqle.Context, name string) (*database.Database, bool) {
	db, err := p.tenantDatabase(providerSessionTenantID(ctx), name)
	if err != nil {
		return nil, false
	}
	return db, true
}

// tenantDatabase resolves name as tenantID addresses it: tenantID's own
// database of that name (GetOwned), or -- for the shared default database,
// which the system tenant owns and every tenant sees -- the system tenant's
// when tenantID has none of that name. A name two tenants hold resolves to
// the caller's own, never to *database.AmbiguousNameError.
func (p *Provider) tenantDatabase(tenantID, name string) (*database.Database, error) {
	db, err := p.manager.GetOwned(name, tenantID)
	var notFound *database.NotFoundError
	if errors.As(err, &notFound) && p.sharedDefaultDB != "" && strings.EqualFold(name, p.sharedDefaultDB) && tenantID != tenantid.System {
		return p.manager.GetOwned(name, tenantid.System)
	}
	return db, err
}

// providerSessionTenantID returns the tenant of the session driving ctx,
// falling back to the system tenant for a context carrying no QRDB session --
// the same fallback, for the same reason, as Database.sessionTenantID.
func providerSessionTenantID(ctx *sqle.Context) string {
	if ctx == nil || ctx.Session == nil {
		return tenantid.System
	}
	if sess, ok := ctx.Session.(*QRDBSession); ok {
		return sess.TenantID()
	}
	return tenantid.System
}

// CreateDatabase creates a new database for the session's tenant. The
// statement names only the database: its backend comes from the node's
// database_defaults (else the run mode's default: raft in raft mode, pebble
// standalone), applied once at create and recorded in the catalog, so a later
// change of the defaults or of --sm changes no existing database. Returns MutableOperationNotSupportedError in legacy
// single-database mode.
//
// The statement is the API's database create in SQL clothing, and is held to
// the same rules: the caller needs databases:create, the database is owned by
// the session's tenant, and the tenant's database quota and entitlements
// apply -- all enforced by the tenant-scoped DatabaseService, never by a
// second implementation here. Without that service or an authorizer only a
// system-tenant session may create, because nothing else could meter or
// attribute the database.
func (p *Provider) CreateDatabase(ctx *sqle.Context, name string) error {
	if strings.EqualFold(name, MySQLSchemaName) || strings.EqualFold(name, pgcatalog.SchemaName) {
		return reservedDatabaseSQLError(name)
	}
	if p.manager == nil {
		return &MutableOperationNotSupportedError{Operation: "CREATE DATABASE"}
	}
	tenantID := providerSessionTenantID(ctx)
	lctx := p.lifecycleContext(ctx, tenantID)
	if err := p.authorizeLifecycle(lctx, tenantID, "CREATE DATABASE", permission.DatabasesCreate); err != nil {
		return &CreateDatabaseError{Name: name, Err: err}
	}
	cfg := database.DatabaseConfig{Name: name}
	var err error
	switch {
	case p.databaseSvc != nil:
		_, err = p.databaseSvc.CreateForTenant(lctx, cfg)
	case tenantid.IsSystem(tenantID):
		_, err = p.manager.Create(cfg)
	default:
		err = &DatabaseLifecycleUnavailableError{Operation: "CREATE DATABASE", TenantID: tenantID}
	}
	if err != nil {
		return &CreateDatabaseError{Name: name, Err: err}
	}
	return nil
}

// lifecycleContext returns the context a lifecycle statement runs under: the
// SQL context's own (so a drop's replicated reclamation stays cancellable),
// scoped to the session's tenant and carrying the session's authenticated
// identity for the authorizer.
func (p *Provider) lifecycleContext(ctx *sqle.Context, tenantID string) context.Context {
	lctx := tenant.WithTenantID(providerContext(ctx), tenantID)
	if ctx != nil && ctx.Session != nil {
		if sess, ok := ctx.Session.(*QRDBSession); ok && sess.Identity() != nil {
			lctx = auth.WithIdentity(lctx, sess.Identity())
		}
	}
	return lctx
}

// authorizeLifecycle checks perm for the session's tenant. With no
// authorizer configured only a system-tenant session passes: that session
// exists only on a listener with no authentication, where the operator owns
// every connection, and every other session would otherwise run the
// statement unchecked.
func (p *Provider) authorizeLifecycle(ctx context.Context, tenantID, operation string, perm permission.Permission) error {
	if p.lifecycleAuthz != nil {
		return p.lifecycleAuthz.AuthorizeTenant(ctx, tenantID, perm)
	}
	if tenantid.IsSystem(tenantID) {
		return nil
	}
	return &DatabaseLifecycleUnavailableError{Operation: operation, TenantID: tenantID}
}

// DropDatabase drops an existing database via the manager. Returns
// MutableOperationNotSupportedError in legacy single-database mode, and
// ReservedDatabaseNameError for the reserved system schemas -- the only
// write against pg_catalog that is syntactically reachable at all, since
// none of its relations implements a write-capability interface.
//
// The statement is the API's database drop and is held to the same rules:
// the caller needs databases:delete, and every session -- a system-tenant one
// included -- may drop only a database its own tenant owns: through
// DatabaseService.DropForTenant, or, on a system-tenant session with no
// database service, database.Manager.DropForTenant. Another tenant's
// database answers *database.NotFoundError, exactly as a missing one does:
// there is no cross-tenant database access. It used to call
// database.Manager.Drop by name, so any session could drop any tenant's
// database. The SQL context's own context.Context is threaded through,
// because the drop reclaims the database's keys from the shared store and
// that is a replicated operation that must stay cancellable.
func (p *Provider) DropDatabase(ctx *sqle.Context, name string) error {
	if strings.EqualFold(name, MySQLSchemaName) || strings.EqualFold(name, pgcatalog.SchemaName) {
		return reservedDatabaseSQLError(name)
	}
	if p.manager == nil {
		return &MutableOperationNotSupportedError{Operation: "DROP DATABASE"}
	}
	tenantID := providerSessionTenantID(ctx)
	lctx := p.lifecycleContext(ctx, tenantID)
	if err := p.authorizeLifecycle(lctx, tenantID, "DROP DATABASE", permission.DatabasesDelete); err != nil {
		return &DropDatabaseError{Name: name, Err: err}
	}
	var err error
	switch {
	case p.databaseSvc != nil:
		err = p.databaseSvc.DropForTenant(lctx, name)
	case tenantid.IsSystem(tenantID):
		// Metering, not ownership: as for CREATE DATABASE, only a system
		// session may act without the service that meters a tenant.
		err = p.manager.DropForTenant(lctx, name)
	default:
		err = &DatabaseLifecycleUnavailableError{Operation: "DROP DATABASE", TenantID: tenantID}
	}
	if err != nil {
		return &DropDatabaseError{Name: name, Err: err}
	}
	if p.estimates != nil {
		p.estimates.forgetStore(storeID{tenant: tenantID, db: name})
	}
	return nil
}

// Database is a sql.Database backed by the QRDB KV service. Every
// compiled-in engine's tables are exposed under reserved qrdb_ names
// (OD-12 B: there is no per-database engine selector to scope them by, and
// an engine that is not compiled in has no table). When collectionSvc is set, collection
// names are dynamically resolved as additional SQL tables. When indexSvc is
// set, KV and collection tables use secondary index acceleration for WHERE
// clause evaluation.
type Database struct {
	name          string
	kvSvc         service.KVServicer
	collectionSvc service.CollectionServicer // nil when collections are not available
	indexSvc      index.IndexServicer        // nil when index acceleration is not available
	readOnly      bool                       // true strips write capability from served tables
	prescopedKV   bool                       // true when kvSvc is already scoped to the caller's namespace
	registry      service.Registry           // nil when relational tables are not available
	sqlConfigOf   SQLConfigResolver          // nil means the default SQL settings

	// postgres is true when this database is served over the PostgreSQL
	// wire protocol (provider.protocol == ProtocolPostgreSQL). It drives
	// two dialect-specific behaviors: unqualified pg_catalog relations
	// resolve here (see GetTableInsensitive), and relational tables built
	// from this database follow PostgreSQL's TRUNCATE semantics rather
	// than MySQL's (see RelationalTable.Truncate / WithPostgreSQLDialect).
	postgres bool

	// estimates is the provider's row-count estimate cache; nil for a
	// Database built without a provider, whose tables then keep their own.
	estimates *rowEstimates
}

// Name returns the database name.
func (d *Database) Name() string {
	return d.name
}

// builtinTable is one table every database serves without a catalog entry:
// the kv table, and the tables of each compiled-in engine.
type builtinTable struct {
	// name is the table's SQL name.
	name string
	// feature is the capability that compiles the table in; "" means the
	// table is always present.
	feature string
}

// builtinTables lists every built-in table, in alphabetical order. The
// engine tables carry reserved qrdb_ names (OD-12 B) so that a user table,
// entity or collection named metrics, vectors, datapoints or namespaces
// keeps working, and each is served only when its engine is compiled in.
var builtinTables = []builtinTable{
	{name: tableName},
	{name: datapointsTableName, feature: "timeSeries"},
	{name: metricsTableName, feature: "timeSeries"},
	{name: namespacesTableName, feature: "vector"},
	{name: vectorsTableName, feature: "vector"},
}

// reservedTableNames are the engine table names no CREATE TABLE or RENAME
// TABLE may take, whether or not the engine is compiled in.
var reservedTableNames = []string{
	datapointsTableName,
	metricsTableName,
	namespacesTableName,
	vectorsTableName,
}

// isReservedTableName reports whether name, compared case-insensitively, is
// one of the reserved engine table names.
func isReservedTableName(name string) bool {
	lower := strings.ToLower(name)
	for _, t := range reservedTableNames {
		if t == lower {
			return true
		}
	}
	return false
}

// servedBuiltinTableNames returns the names of the built-in tables this
// binary serves, in alphabetical order: the kv table and the tables of every
// compiled-in engine.
func servedBuiltinTableNames() []string {
	names := make([]string, 0, len(builtinTables))
	for _, t := range builtinTables {
		if t.feature == "" || capabilities.Has(t.feature) {
			names = append(names, t.name)
		}
	}
	return names
}

// hasTable reports whether the given table name is one of the database's
// built-in tables: the kv table, or a compiled-in engine's table under its
// reserved qrdb_ name (OD-12 B: every database exposes every compiled-in
// engine's tables; there is no per-database engine selector to scope them
// by, and an engine that is not compiled in has no table).
func (d *Database) hasTable(name string) bool {
	for _, t := range builtinTables {
		if t.name == name {
			return t.feature == "" || capabilities.Has(t.feature)
		}
	}
	return false
}

// GetTableInsensitive returns the named table using case-insensitive
// lookup. The KV and entity tables are scoped to namespacePrefix — normally
// the composite (tenant, database) namespace derived from the session's
// tenant and d.name, using the same physical key prefix every other
// protocol uses (see tenant.ComposeNamespace); or the empty string when
// d.kvSvc is already scoped to the caller's namespace (prescopedKV). When
// the database has an engine type set, only tables belonging to that engine
// are accessible. When d.readOnly is set, every returned table has its
// write-capability interfaces stripped (see readOnlyTable).
//
// Resolution order is the PostgreSQL system catalogue (PostgreSQL listener
// only), then static engine tables, then DAO-registered entity types, then
// the relational catalog (see relationalTable), then dynamic collections.
// Relational tables take precedence over collections so that a CREATE TABLE
// deterministically shadows a legacy same-named collection rather than
// silently continuing to serve the collection's inferred document schema.
// Among collections the exact spelling wins; see collectionInfo.
//
// pg_catalog comes first because PostgreSQL puts it first on every
// session's implicit search_path: an unqualified pg_type arrives here as an
// ordinary lookup in whatever database the session is connected to, and
// resolving it to a user table of that name would be the wrong answer on
// the surface that spelling belongs to. These names are not listed by
// GetTableNames, for the same reason PostgreSQL does not list pg_catalog's
// relations among the current schema's.
func (d *Database) GetTableInsensitive(ctx *sqle.Context, name string) (sqle.Table, bool, error) {
	lower := strings.ToLower(name)

	if d.postgres {
		if tbl, ok := pgcatalog.Relation(lower); ok {
			return tbl, true, nil
		}
	}

	// Check static engine tables first.
	if d.hasTable(lower) {
		switch lower {
		case tableName:
			kv, prefix, err := d.kvService(ctx)
			if err != nil {
				return nil, false, err
			}
			tbl := NewKVTable(kv, prefix, d.indexSvc)
			return d.maybeReadOnly(tbl), true, nil
		case datapointsTableName:
			return NewDatapointsTable(), true, nil
		case metricsTableName:
			return NewMetricsTable(), true, nil
		case namespacesTableName:
			return NewNamespacesTable(), true, nil
		case vectorsTableName:
			return NewVectorsTable(), true, nil
		}
	}

	// Check the entity types this database serves.
	if reg := d.servedEntity(name); reg != nil {
		kv, prefix, err := d.kvService(ctx)
		if err != nil {
			return nil, false, err
		}
		idx, err := d.entityIndexService(ctx)
		if err != nil {
			return nil, false, err
		}
		tbl := NewEntityTable(kv, prefix, reg, idx)
		return d.maybeReadOnly(tbl), true, nil
	}

	// Check the relational catalog for a user-defined table. The catalog
	// stores a name as CREATE TABLE spelled it, so a name with capitals is
	// looked up as written too: a collection must not open in place of the
	// table just created over it.
	if d.registry != nil {
		tbl, found, err := d.relationalTable(ctx, lower)
		if err == nil && !found && name != lower {
			tbl, found, err = d.relationalTable(ctx, name)
		}
		if err != nil {
			return nil, false, err
		}
		if found {
			return d.maybeReadOnly(tbl), true, nil
		}
	}

	// Fall back to dynamic collection lookup. A refused resolution and a
	// failed read both fail the lookup; only a collection that is not there
	// is reported by returning found=false.
	collectionSvc, err := d.collectionService(ctx)
	if err != nil {
		return nil, false, err
	}
	if collectionSvc != nil {
		info, err := d.collectionInfo(ctx, collectionSvc, name)
		if err != nil {
			return nil, false, err
		}
		if info != nil {
			tbl := NewCollectionTable(collectionSvc, d.name, info.Name, info.Schema, d.indexSvc)
			return d.maybeReadOnly(tbl), true, nil
		}
	}

	return nil, false, nil
}

// collectionInfo returns the collection that name opens, or nil when svc
// holds none. The exact spelling wins, then the all-lower-case one, then the
// first in byte order of those that differ from name only in case, so the
// answer does not depend on the order collections are listed in. The listing
// is read only when neither spelling is held, and it is svc's own: the one
// GetTableNames reports to the same session.
//
// A read that fails is returned as an error. Going on to another spelling
// would open a different collection than the one that could not be read.
func (d *Database) collectionInfo(ctx *sqle.Context, svc service.CollectionServicer, name string) (*service.CollectionInfo, error) {
	spellings := []string{name}
	if lower := strings.ToLower(name); lower != name {
		spellings = append(spellings, lower)
	}
	for _, spelling := range spellings {
		info, err := svc.GetCollectionInfo(ctx, d.name, spelling)
		if err == nil && info != nil {
			return info, nil
		}
		var notFound *service.CollectionNotFoundError
		if err != nil && !errors.As(err, &notFound) {
			return nil, err
		}
	}

	resp, err := svc.ListCollections(ctx, &service.ListCollectionsRequest{Database: d.name})
	if err != nil {
		return nil, err
	}
	var folded *service.CollectionInfo
	for i := range resp.Collections {
		held := &resp.Collections[i]
		if strings.EqualFold(held.Name, name) && (folded == nil || held.Name < folded.Name) {
			folded = held
		}
	}
	return folded, nil
}

// sessionTenantID returns the tenant carried by the QRDBSession installed on
// ctx, or tenantid.System when no such session is present. It is a
// thin wrapper over the package-level sessionTenantIDOf, which exists
// because RelationalTable (relational_writer.go's Truncate, which has no
// *Database to call this method on) needs the identical fallback rule.
func (d *Database) sessionTenantID(ctx *sqle.Context) string {
	return sessionTenantIDOf(ctx)
}

// sessionTenantIDOf returns the tenant carried by the QRDBSession installed
// on ctx, or tenantid.System when no such session is present. It is
// the single place that fallback is applied, so every tenant-scoped
// resolution path (Database.sessionTenantID, RelationalTable.Truncate)
// agrees on it.
func sessionTenantIDOf(ctx *sqle.Context) string {
	if sess, ok := ctx.Session.(*QRDBSession); ok {
		return sess.TenantID()
	}
	return tenantid.System
}

// collectionService returns the CollectionServicer this session's collection
// tables are served from, or a nil servicer with a nil error when collections
// are not available at all.
//
// When a registry is configured it is resolved per (session tenant, database),
// exactly as relationalTable resolves the relational catalog. The
// provider-level d.collectionSvc is a PROCESS-WIDE servicer built over the raw,
// un-namespaced engines, so serving collection tables from it let two tenants
// connected to the same database name read and write each other's documents
// over the MySQL and PostgreSQL wire protocols (go-qrdb#441) -- the relational
// half of the same database was already tenant-scoped, and the collection half
// was not.
//
// It falls back to the provider-level servicer when no registry is configured,
// which is the single-tenant, legacy-provider composition.
//
// A REFUSED resolution is returned, not swallowed. An earlier draft returned a
// nil servicer on error, which turned "this tenant's barrier is sealed" and
// "this database is not yours" into "there is no such table" -- the fail-OPEN
// answer, given by a keyspace that was never consulted, in the one PR whose
// whole subject is not answering for a keyspace you did not resolve. It also
// matches relationalTable one frame above, which propagates its own resolution
// errors and swallows only the specific not-found that means "no such table".
func (d *Database) collectionService(ctx *sqle.Context) (service.CollectionServicer, error) {
	if d.registry == nil {
		return d.collectionSvc, nil
	}
	return d.registryFor(ctx).CollectionService(d.sessionTenantID(ctx), d.name)
}

// kvService returns the KV servicer the kv and entity tables of this session
// are served from, and the key prefix they apply on top of it.
//
// When a registry is configured the servicer is resolved per (session
// tenant, database) on every table lookup, exactly as collectionService and
// relationalTable resolve theirs, and the prefix is empty: the registry has
// already scoped the servicer to the database's keyspace, and resolving it is
// what applies the database's seal, ownership, quota and isolation routing.
// Serving these tables from the provider-level d.kvSvc under a composed
// prefix skipped all four -- a sealed database stayed readable and writable
// over the MySQL and PostgreSQL wire, and a volume- or raft-isolated tenant's
// kv table was served from the shared store instead of its own. A refused
// resolution is returned, never swallowed into "no such table".
//
// Without a registry -- the single-tenant, legacy-provider composition -- the
// provider-level servicer and the composed prefix are used as before.
func (d *Database) kvService(ctx *sqle.Context) (service.KVServicer, string, error) {
	if d.registry == nil {
		return d.kvSvc, d.namespacePrefix(ctx), nil
	}
	kv, err := d.registryFor(ctx).KVService(d.sessionTenantID(ctx), d.name)
	if err != nil {
		return nil, "", err
	}
	return kv, "", nil
}

// entityIndexService returns the index servicer the entity tables of this
// session look their indexes up in, or a nil servicer with a nil error when
// there is none and the tables are scanned.
//
// It covers the same scope as the servicer and prefix kvService returns. With
// a registry it is resolved per (session tenant, database), so index names and
// keys need no prefix; a database served without an index subsystem has none,
// and any other refused resolution is returned. Without a registry the
// provider-level servicer holds full names and keys, which the composed prefix
// matches; a prescoped KV servicer has no such prefix to match them with, so
// its entity tables have no index.
func (d *Database) entityIndexService(ctx *sqle.Context) (index.IndexServicer, error) {
	if d.indexSvc == nil {
		return nil, nil
	}
	if d.registry == nil {
		if d.prescopedKV {
			return nil, nil
		}
		return d.indexSvc, nil
	}
	idx, err := d.registryFor(ctx).IndexService(d.sessionTenantID(ctx), d.name)
	if err != nil {
		var unsupported *service.CapabilityUnsupportedError
		var notConfigured *service.SubsystemNotConfiguredError
		if errors.As(err, &unsupported) || errors.As(err, &notConfigured) {
			return nil, nil
		}
		return nil, err
	}
	return idx, nil
}

// namespacePrefix returns the composite key prefix used to scope KV and
// entity table access. When prescopedKV is set, d.kvSvc has already been
// resolved to the caller's (tenant, database) namespace by the caller (e.g.
// via service.Registry.KVService), so no additional prefix is applied and
// bare keys pass straight through. Otherwise the prefix is derived from
// sessionTenantID composed with this database's name.
func (d *Database) namespacePrefix(ctx *sqle.Context) string {
	if d.prescopedKV {
		return ""
	}
	return tenant.ComposeNamespace(d.sessionTenantID(ctx), d.name)
}

// maybeReadOnly wraps t so that write-capability interfaces implemented by
// the underlying concrete table are not reachable when the database is
// configured read-only. Otherwise t is returned unchanged.
func (d *Database) maybeReadOnly(t sqle.Table) sqle.Table {
	if d.readOnly {
		return newReadOnlyTable(t)
	}
	return t
}

// servedEntities returns the registered entity types this database serves as
// tables: those scoped to it, then those registered without a database, which
// every database serves. Listing and lookup both read it, so they agree.
func (d *Database) servedEntities() []*entity.Registration {
	regs := entity.Global().ListForDatabase(d.name)
	if d.name != "" {
		regs = append(regs, entity.Global().ListForDatabase("")...)
	}
	return regs
}

// servedEntity returns the served entity type called name, or nil when this
// database serves none. An exact match wins over one that differs in case, so
// two types that differ only in case each open under their own name.
func (d *Database) servedEntity(name string) *entity.Registration {
	var folded *entity.Registration
	for _, reg := range d.servedEntities() {
		if reg.EntityType == name {
			return reg
		}
		if folded == nil && strings.EqualFold(reg.EntityType, name) {
			folded = reg
		}
	}
	return folded
}

// GetTableNames returns available table names: the kv table and every
// compiled-in engine's tables under their reserved qrdb_ names (OD-12 B:
// there is no per-database engine selector to scope them by), plus every
// entity, relational and collection table the database serves.
func (d *Database) GetTableNames(ctx *sqle.Context) ([]string, error) {
	tables := servedBuiltinTableNames()

	for _, reg := range d.servedEntities() {
		tables = append(tables, reg.EntityType)
	}

	// Append relational table names from the catalog, scoped to the
	// session's tenant exactly as GetTableInsensitive scopes lookups.
	if d.registry != nil {
		if tableSvc, err := d.registryFor(ctx).TableService(d.sessionTenantID(ctx), d.name); err == nil {
			if names, lerr := tableSvc.ListTables(ctx, d.name); lerr == nil {
				tables = append(tables, names...)
			}
		}
	}

	// Append collection names if the service is available. A refused
	// resolution fails the listing rather than returning a silently
	// incomplete one -- see collectionService.
	collectionSvc, err := d.collectionService(ctx)
	if err != nil {
		return nil, err
	}
	if collectionSvc != nil {
		resp, lerr := collectionSvc.ListCollections(ctx, &service.ListCollectionsRequest{
			Database: d.name,
		})
		if lerr == nil {
			for _, col := range resp.Collections {
				tables = append(tables, col.Name)
			}
		}
	}

	return tables, nil
}

// providerContext returns the context.Context a *sqle.Context carries, or
// context.Background() when the engine handed us a nil one. go-mysql-server
// embeds a context.Context in every *sqle.Context, so the fallback is for the
// test and analyser paths that construct one without.
func providerContext(ctx *sqle.Context) context.Context {
	if ctx == nil || ctx.Context == nil {
		return context.Background()
	}
	return ctx.Context
}
