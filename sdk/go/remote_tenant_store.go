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

package sdk

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"sync/atomic"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TenantCredentialSource gives a RemoteTenantStoreResolver the credential of
// each tenant. Where the credentials are kept is the program's own matter. A
// source is used by several goroutines at once.
type TenantCredentialSource interface {
	// TenantCredential returns the client certificate a tenant issued to this
	// program, with its key. The key may be any crypto.Signer. tenantID is
	// never empty: the system tenant is asked for as SystemTenantID.
	//
	// A nil certificate with a nil error says that the source has none for the
	// tenant; a *TenantCredentialNotFoundError says the same.
	TenantCredential(ctx context.Context, tenantID string) (*tls.Certificate, error)
}

// RemoteTenantStoreConfig configures NewRemoteTenantStoreResolver. Every field
// is required.
type RemoteTenantStoreConfig struct {
	// Credentials gives the credential of each tenant.
	Credentials TenantCredentialSource

	// Dial returns a transport to the cluster for one tenant. It returns the
	// transport as its constructor does, not connected: the resolver confines
	// it to Database, connects it and closes it. The transport must use
	// tlsConfig, which presents the tenant's certificate and trusts RootCAs. The
	// configuration belongs to this one call, so Dial may set the ServerName a
	// tenant is reached by. A transport is never used for a second tenant.
	Dial func(ctx context.Context, tenantID string, tlsConfig *tls.Config) (transport.Transport, error)

	// Database names the database of each tenant that holds this program's
	// records. The resolver creates none, and there is no default: a tenant's
	// default database ("system") and the names reserved for node state are
	// refused.
	Database string

	// TrustDomain is the cluster's SPIFFE trust domain, by which the tenant of
	// a certificate is read (TenantFromCert).
	TrustDomain string

	// RootCAs verify the cluster's server certificates.
	RootCAs *x509.CertPool
}

// validate returns *transport.ConfigError for the first field that is missing
// or cannot be used.
func (c *RemoteTenantStoreConfig) validate() error {
	const missing = "required"
	switch {
	case c.Credentials == nil:
		return &transport.ConfigError{Field: "Credentials", Reason: missing}
	case c.Dial == nil:
		return &transport.ConfigError{Field: "Dial", Reason: missing}
	case c.Database == "":
		return &transport.ConfigError{Field: "Database", Reason: missing}
	case transport.NormalizeDatabaseScope(c.Database) == "":
		return &transport.ConfigError{Field: "Database", Reason: "a tenant's default database holds the tenant's own records: name another"}
	case database.IsReservedName(c.Database):
		return &transport.ConfigError{Field: "Database", Reason: "the name is reserved for node state"}
	case c.TrustDomain == "":
		return &transport.ConfigError{Field: "TrustDomain", Reason: missing}
	case c.RootCAs == nil:
		return &transport.ConfigError{Field: "RootCAs", Reason: missing}
	}
	return nil
}

// RemoteTenantStoreResolver is the TenantStoreResolver of a program that dials
// a cluster. A tenant's store is one named database of that tenant, reached
// over a connection of the tenant's own that is authenticated with a
// certificate the tenant issued. No connection serves two tenants, and no call
// is answered from another tenant's store.
//
// It is safe for concurrent use.
type RemoteTenantStoreResolver struct {
	cfg RemoteTenantStoreConfig

	mu sync.Mutex
	// conns holds the open connection of each tenant, by normalized id.
	conns  map[string]*remoteTenantConn
	closed bool
}

var _ TenantStoreResolver = (*RemoteTenantStoreResolver)(nil)

// NewRemoteTenantStoreResolver returns a resolver that opens a tenant's
// connection when the tenant is first resolved. A field of cfg that is missing
// or cannot be used is refused with *transport.ConfigError.
func NewRemoteTenantStoreResolver(cfg RemoteTenantStoreConfig) (*RemoteTenantStoreResolver, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &RemoteTenantStoreResolver{cfg: cfg, conns: make(map[string]*remoteTenantConn)}, nil
}

// Resolve returns the store of tenantID, and opens the tenant's connection when
// there is none. An empty id is the system tenant, which needs a credential
// like any other.
//
// The certificate is checked before anything is sent. A tenant without one is
// refused with *TenantCredentialNotFoundError, and a certificate that is not
// the tenant's own with *TenantCredentialMismatchError. The connection is then
// opened and the database looked up, for which the program's principal needs
// databases:read. A tenant without the database is refused with
// *transport.DatabaseNotFoundError. A sealed tenant is refused with an error
// that matches ErrTenantStoreSealed, and one that cannot be reached with
// *TenantStoreUnreachableError, which matches it too.
//
// On an open connection Resolve asks nothing: each operation of the store
// reports the seal itself. An operation that matches ErrTenantStoreSealed has
// written nothing; one whose answer was lost is reported as the transport
// reports it.
//
// Resolve a tenant for each use and do not keep the store: a connection that
// has ended is replaced here.
func (r *RemoteTenantStoreResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	id := NormalizeTenantID(tenantID)
	current, err := r.connection(id)
	if err != nil {
		return nil, err
	}
	if current != nil && current.usable(ctx) {
		return current.store, nil
	}
	opened, err := r.open(ctx, id)
	if err != nil {
		return nil, err
	}
	kept, err := r.keep(id, current, opened)
	if err != nil {
		return nil, err
	}
	return kept.store, nil
}

// Close closes every connection. The stores that were resolved stop working,
// and Resolve answers *ClientClosedError. A second Close is a no-op.
func (r *RemoteTenantStoreResolver) Close() error {
	r.mu.Lock()
	conns := r.conns
	r.conns, r.closed = nil, true
	r.mu.Unlock()

	var errs []error
	for id, c := range conns {
		if err := c.close(); err != nil {
			errs = append(errs, &tenantStoreCloseError{tenantID: id, err: err})
		}
	}
	return errors.Join(errs...)
}

// connection returns the open connection of a tenant, nil when there is none.
func (r *RemoteTenantStoreResolver) connection(id string) (*remoteTenantConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, &ClientClosedError{}
	}
	return r.conns[id], nil
}

// keep makes opened the connection of a tenant in place of replaced and closes
// replaced. When another Resolve has opened one meanwhile, that one stays and
// opened is closed, as it is when the resolver was closed. The connection to
// use is returned.
func (r *RemoteTenantStoreResolver) keep(id string, replaced, opened *remoteTenantConn) (*remoteTenantConn, error) {
	kept, unused, err := r.swap(id, replaced, opened)
	if unused != nil {
		// No answer depends on it any more: it was never used, or it has ended.
		_ = unused.close()
	}
	return kept, err
}

// swap is keep's change to the table of connections. It returns the connection
// to use and the one to close.
func (r *RemoteTenantStoreResolver) swap(id string, replaced, opened *remoteTenantConn) (kept, unused *remoteTenantConn, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, opened, &ClientClosedError{}
	}
	if now := r.conns[id]; now != replaced {
		return now, opened, nil
	}
	r.conns[id] = opened
	return opened, replaced, nil
}

// open connects to a tenant with its own credential and checks that the
// database is there.
func (r *RemoteTenantStoreResolver) open(ctx context.Context, id string) (*remoteTenantConn, error) {
	cert, err := r.credential(ctx, id)
	if err != nil {
		// The source's own failure says nothing about the tenant's store.
		return nil, openError(id, err)
	}
	conn, err := r.dial(ctx, id, r.tlsConfig(cert))
	if err != nil {
		return nil, openError(id, connectError(ctx, id, err))
	}
	if err := conn.check(ctx, id, r.cfg.Database); err != nil {
		_ = conn.close()
		return nil, openError(id, connectError(ctx, id, err))
	}
	return conn, nil
}

// connectError returns why a connection was not opened, as a
// TenantStoreResolver answers it. A caller that gave up is told so, and not
// that the tenant is unreachable.
func connectError(ctx context.Context, id string, err error) error {
	if errors.Is(ctx.Err(), context.Canceled) {
		return context.Canceled
	}
	return tenantStoreError(id, err)
}

// openError returns the refusal of a Resolve that names the tenant.
func openError(id string, err error) error {
	if _, ok := errors.AsType[*TenantCredentialNotFoundError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*TenantCredentialMismatchError](err); ok {
		return err
	}
	if _, ok := errors.AsType[*TenantStoreUnreachableError](err); ok {
		return err
	}
	return &tenantStoreOpenError{tenantID: id, err: err}
}

// credential returns the certificate the source has for a tenant once it is
// known to be that tenant's own.
func (r *RemoteTenantStoreResolver) credential(ctx context.Context, id string) (*tls.Certificate, error) {
	cert, err := r.cfg.Credentials.TenantCredential(ctx, id)
	if err != nil {
		return nil, err
	}
	if cert == nil {
		return nil, &TenantCredentialNotFoundError{TenantID: id}
	}
	if err := checkTenantCredential(cert, id, r.cfg.TrustDomain); err != nil {
		return nil, err
	}
	return cert, nil
}

// checkTenantCredential refuses with *TenantCredentialMismatchError a
// certificate that does not make its holder a principal of tenant id. It reads
// the certificate that will be presented, and not the parsed copy beside it.
func checkTenantCredential(cert *tls.Certificate, id, trustDomain string) error {
	if len(cert.Certificate) == 0 {
		return &TenantCredentialMismatchError{TenantID: id, Err: &emptyCertificateError{}}
	}
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		return &TenantCredentialMismatchError{TenantID: id, Err: err}
	}
	named, err := TenantFromCert(leaf, trustDomain)
	if err != nil {
		return &TenantCredentialMismatchError{TenantID: id, Err: err}
	}
	named = NormalizeTenantID(named)
	// A delegation lets a principal of another tenant act. Here the principal is
	// the tenant's own.
	if _, found, err := DelegationFromCertificate(leaf); found || err != nil {
		return &TenantCredentialMismatchError{TenantID: id, CertificateTenantID: named, Err: &delegationCredentialError{err: err}}
	}
	if named != id {
		return &TenantCredentialMismatchError{TenantID: id, CertificateTenantID: named}
	}
	return nil
}

// tlsConfig returns the TLS configuration of one dial. The certificate is
// presented whatever authorities the server names: a connection without it
// would be decided by something else than the tenant's credential.
func (r *RemoteTenantStoreResolver) tlsConfig(cert *tls.Certificate) *tls.Config {
	return &tls.Config{
		GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			return cert, nil
		},
		RootCAs:    r.cfg.RootCAs,
		MinVersion: tls.VersionTLS13,
	}
}

// dial returns a client confined to the database. It is not connected.
func (r *RemoteTenantStoreResolver) dial(ctx context.Context, id string, cfg *tls.Config) (*remoteTenantConn, error) {
	parent, err := r.cfg.Dial(ctx, id, cfg)
	if err != nil {
		return nil, err
	}
	if parent == nil {
		return nil, &nilTenantTransportError{}
	}
	// The transport is confined before it is connected: a connected one would
	// open a second connection for the database.
	client, err := confinedClient(parent, r.cfg.Database)
	if err != nil {
		_ = parent.Close()
		return nil, err
	}
	conn := &remoteTenantConn{client: client, parent: parent}
	conn.store = &remoteTenantStore{
		tenantID: id,
		inner:    &kvStoreAdapter{kv: client.KV(), index: client.Index()},
		suspect:  &conn.suspect,
	}
	return conn, nil
}

// confinedClient returns a client over t that addresses one database.
func confinedClient(t transport.Transport, name string) (*Client, error) {
	scoper, ok := t.(transport.DatabaseScoper)
	if !ok {
		return nil, &transport.DatabaseScopeUnsupportedError{Database: name, Reason: "the transport cannot be confined to a database"}
	}
	scoped, err := scoper.WithDatabase(name)
	if err != nil {
		return nil, err
	}
	return NewClient(scoped)
}

// remoteTenantConn is the connection of one tenant.
type remoteTenantConn struct {
	client *Client
	// parent is the transport Dial returned, from which client's was derived.
	parent transport.Transport
	store  *remoteTenantStore
	// suspect is set when an operation failed in a way that an ended
	// connection could explain.
	suspect atomic.Bool
}

// check connects and looks the database up in the tenant the server
// authenticated the connection in.
func (c *remoteTenantConn) check(ctx context.Context, id, name string) error {
	if err := c.client.Connect(ctx); err != nil {
		return err
	}
	info, err := c.client.Database().GetDatabase(ctx, name)
	if err != nil {
		// Some transports report every missing record as a missing key.
		if _, ok := errors.AsType[*transport.KeyNotFoundError](err); ok {
			return &transport.DatabaseNotFoundError{Name: name}
		}
		return serverRefusal(err)
	}
	if info == nil {
		return &transport.DatabaseNotFoundError{Name: name}
	}
	if owner := NormalizeTenantID(info.TenantID); owner != id {
		return &TenantCredentialMismatchError{TenantID: id, CertificateTenantID: owner}
	}
	return nil
}

// usable reports whether the connection can serve another operation. Only one
// that failed is asked.
func (c *remoteTenantConn) usable(ctx context.Context) bool {
	if !c.suspect.Load() {
		return true
	}
	if !c.client.Healthy(ctx) {
		return false
	}
	c.suspect.Store(false)
	return true
}

// close releases the connection.
func (c *remoteTenantConn) close() error {
	return errors.Join(c.client.Close(), c.parent.Close())
}

// tenantStoreCloseError names the tenant whose connection failed to close.
type tenantStoreCloseError struct {
	tenantID string
	err      error
}

// Error returns a human-readable description.
func (e *tenantStoreCloseError) Error() string {
	return "sdk: close the connection of tenant " + e.tenantID + ": " + e.err.Error()
}

// Unwrap returns the transport's error.
func (e *tenantStoreCloseError) Unwrap() error { return e.err }

// remoteTenantStore is the store of one tenant. It is the store of the
// tenant's client, with the errors of a TenantStoreResolver's store, and it
// does not offer the client.
type remoteTenantStore struct {
	tenantID string
	inner    *kvStoreAdapter
	suspect  *atomic.Bool
}

// Compile-time interface assertions.
var (
	_ kvstore.AtomicKVStore            = (*remoteTenantStore)(nil)
	_ kvstore.MultiGuardedBatchKVStore = (*remoteTenantStore)(nil)
	_ kvstore.GuardedBatchReporter     = (*remoteTenantStore)(nil)
)

// result returns the error of an operation as the store answers it, and marks
// the connection when its end could be the cause. A refusal of a sealed tenant,
// a capability the server does not have and a caller that gave up say nothing
// about the connection.
func (s *remoteTenantStore) result(err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrTenantStoreSealed) && !errors.Is(err, kvstore.ErrIndexUnsupported) && !errors.Is(err, context.Canceled) {
		s.suspect.Store(true)
	}
	return tenantStoreError(s.tenantID, err)
}

// HasGuardedBatch reports whether the transport runs a guarded batch as one
// transaction.
func (s *remoteTenantStore) HasGuardedBatch() bool { return s.inner.HasGuardedBatch() }

// Put implements kvstore.KVStore.
func (s *remoteTenantStore) Put(ctx context.Context, key string, value []byte) error {
	return s.result(s.inner.Put(ctx, key, value))
}

// Get implements kvstore.KVStore.
func (s *remoteTenantStore) Get(ctx context.Context, key string) ([]byte, error) {
	value, err := s.inner.Get(ctx, key)
	return value, s.result(err)
}

// Delete implements kvstore.KVStore.
func (s *remoteTenantStore) Delete(ctx context.Context, key string) error {
	return s.result(s.inner.Delete(ctx, key))
}

// Scan implements kvstore.KVStore. An error of fn ends the scan and is
// returned as it is.
func (s *remoteTenantStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	var stopped error
	err := s.inner.Scan(ctx, prefix, func(key string, value []byte) error {
		stopped = fn(key, value)
		return stopped
	})
	if stopped != nil {
		return err
	}
	return s.result(err)
}

// List implements kvstore.KVStore.
func (s *remoteTenantStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.inner.List(ctx, prefix)
	return keys, s.result(err)
}

// Exists implements kvstore.KVStore.
func (s *remoteTenantStore) Exists(ctx context.Context, key string) (bool, error) {
	found, err := s.inner.Exists(ctx, key)
	return found, s.result(err)
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	stored, err := s.inner.PutIfAbsent(ctx, key, value)
	return stored, s.result(err)
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	deleted, err := s.inner.CompareAndDelete(ctx, key, expected)
	return deleted, s.result(err)
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	swapped, err := s.inner.CompareAndSwap(ctx, key, expected, next)
	return swapped, s.result(err)
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore.
func (s *remoteTenantStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	applied, err := s.inner.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
	return applied, s.result(err)
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore.
func (s *remoteTenantStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	applied, err := s.inner.PutAllIfAllUnchanged(ctx, guards, writes)
	return applied, s.result(err)
}

// RegisterEntityIndexes implements kvstore.KVStore.
func (s *remoteTenantStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return s.result(s.inner.RegisterEntityIndexes(entityType, indexes))
}

// QueryIndex implements kvstore.KVStore.
func (s *remoteTenantStore) QueryIndex(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	keys, err := s.inner.QueryIndex(ctx, indexName, value)
	return keys, s.result(err)
}

// ScanIndex implements kvstore.KVStore.
func (s *remoteTenantStore) ScanIndex(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	keys, err := s.inner.ScanIndex(ctx, indexName, start, end)
	return keys, s.result(err)
}

// QueryCompoundIndex implements kvstore.KVStore.
func (s *remoteTenantStore) QueryCompoundIndex(ctx context.Context, indexName string, values [][]byte) ([][]byte, error) {
	keys, err := s.inner.QueryCompoundIndex(ctx, indexName, values)
	return keys, s.result(err)
}

// ScanCompoundIndex implements kvstore.KVStore.
func (s *remoteTenantStore) ScanCompoundIndex(ctx context.Context, indexName string, prefixValues [][]byte, rangeStart, rangeEnd []byte) (map[string][][]byte, error) {
	keys, err := s.inner.ScanCompoundIndex(ctx, indexName, prefixValues, rangeStart, rangeEnd)
	return keys, s.result(err)
}
