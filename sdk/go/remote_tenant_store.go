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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TenantCredentialSource gives a RemoteTenantStoreResolver the credential of
// each tenant. Where the credentials are kept is the program's own matter. A
// source is asked each time a tenant is resolved, and by several goroutines at
// once.
type TenantCredentialSource interface {
	// TenantCredential returns the client certificate a tenant issued to this
	// program, with its key. The key may be any crypto.Signer. tenantID is
	// never empty: the system tenant is asked for as SystemTenantID. A
	// certificate that was returned must not be changed afterwards: a renewed one
	// is returned as another value.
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
	// tenant is reached by. A transport is never used for a second tenant. Dial
	// runs for several tenants at once. It must not resolve the tenant it dials:
	// that would wait for itself.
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

// tenantConnIdleTime is how long the connection of a tenant that is not used
// stays open.
const tenantConnIdleTime = 5 * time.Minute

// RemoteTenantStoreResolver is the TenantStoreResolver of a program that dials
// a cluster. A tenant's store is one named database of that tenant, reached
// over a connection of the tenant's own that is authenticated with a
// certificate the tenant issued. No connection serves two tenants, and no call
// is answered from another tenant's store.
//
// A tenant has one connection in use at a time. It is opened when the tenant is
// resolved, replaced when the credential source gives another certificate, and
// closed when the source has none any more, when it has not been used for five
// minutes, and by Close.
//
// It is safe for concurrent use.
type RemoteTenantStoreResolver struct {
	cfg RemoteTenantStoreConfig

	// ctx ends when the resolver is closed, and the calls in progress with it.
	ctx context.Context
	end context.CancelFunc

	// mu guards what follows, and the fields of remoteTenant,
	// remoteTenantOpening and remoteTenantConn that say so. Nothing is sent and
	// no function of the program is called while it is held.
	mu sync.Mutex
	// tenants holds each tenant that has a connection or is being resolved, by
	// normalized id.
	tenants map[string]*remoteTenant
	closed  bool
}

// remoteTenant is what a resolver knows of one tenant. The resolver's mu guards
// it.
type remoteTenant struct {
	id string
	// conn is the connection in use, nil when there is none.
	conn *remoteTenantConn
	// opening is the one attempt to get a connection that is under way, nil when
	// there is none.
	opening *remoteTenantOpening
	// changes counts the connections taken into use and the credentials
	// withdrawn. An answer of the source that was asked for before the last
	// change may be older than it.
	changes uint64
	// resolving counts the Resolve calls that hold this tenant.
	resolving int
}

// remoteTenantOpening is one attempt to get a connection for a tenant. The
// Resolve that made it opens the connection, and the others wait for done.
type remoteTenantOpening struct {
	cert   *tls.Certificate
	cancel context.CancelFunc
	done   chan struct{}
	// suspect is the connection in use when it has the same certificate and has
	// to be asked first. The attempt counts as a call on it.
	suspect *remoteTenantConn
	// withdrawn is set when the source had no credential for the tenant any more
	// while the attempt was under way. The resolver's mu guards it.
	withdrawn bool

	// What follows is set before done is closed. again says that the attempt
	// decided nothing for the others.
	store *remoteTenantStore
	err   error
	again bool
}

var _ TenantStoreResolver = (*RemoteTenantStoreResolver)(nil)

// NewRemoteTenantStoreResolver returns a resolver that opens a tenant's
// connection when the tenant is first resolved. A field of cfg that is missing
// or cannot be used is refused with *transport.ConfigError.
func NewRemoteTenantStoreResolver(cfg RemoteTenantStoreConfig) (*RemoteTenantStoreResolver, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	ctx, end := context.WithCancel(context.Background())
	return &RemoteTenantStoreResolver{cfg: cfg, ctx: ctx, end: end, tenants: make(map[string]*remoteTenant)}, nil
}

// Resolve returns the store of tenantID, and opens the tenant's connection when
// there is none. An empty id is the system tenant, which needs a credential
// like any other.
//
// The credential source is asked each time. While it gives the certificate the
// connection was opened with, the connection stays. Another certificate opens a
// new connection, and the old one closes when the calls on it have ended. When
// the source has no certificate for the tenant any more, or one that is not the
// tenant's own, the tenant is refused and its connection closes in the same
// way. Calls that resolve one tenant at the same time share one dial, and no
// call waits for the dial of another tenant.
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
// On an open connection Resolve asks the server nothing: each operation of the
// store reports the seal itself. An operation that matches ErrTenantStoreSealed
// has written nothing; one whose answer was lost is reported as the transport
// reports it.
//
// Resolve a tenant for each use and do not keep the store. The store uses the
// connection its tenant has at the time of each call, so a new certificate does
// not disturb it; a call when the tenant has none is refused with
// *TenantStoreUnreachableError. A connection that has ended is replaced here.
func (r *RemoteTenantStoreResolver) Resolve(ctx context.Context, tenantID string) (kvstore.KVStore, error) {
	t, err := r.enter(NormalizeTenantID(tenantID))
	if err != nil {
		return nil, err
	}
	defer r.leave(t)
	for {
		store, again, err := r.resolve(ctx, t)
		if again {
			continue
		}
		if err != nil {
			return nil, err
		}
		return store, nil
	}
}

// resolve asks the source once and acts on its answer. again says that the
// tenant's connection changed meanwhile, so that the source has to be asked
// again.
func (r *RemoteTenantStoreResolver) resolve(ctx context.Context, t *remoteTenant) (store *remoteTenantStore, again bool, err error) {
	changes := r.changes(t)
	cert, err := r.credential(ctx, t.id)
	if err != nil {
		// A source that failed has not said that the credential is gone.
		if noTenantCredential(err) && !r.withdraw(t, changes) {
			return nil, true, nil
		}
		return nil, false, openError(t.id, err)
	}
	return r.connection(ctx, t, changes, cert)
}

// connection returns the store over the connection the tenant has with cert, or
// gets one: by itself, or from the Resolve that is at it already.
func (r *RemoteTenantStoreResolver) connection(ctx context.Context, t *remoteTenant, changes uint64, cert *tls.Certificate) (store *remoteTenantStore, again bool, err error) {
	r.mu.Lock()
	switch {
	case r.closed:
		r.mu.Unlock()
		return nil, false, &ClientClosedError{}
	case t.changes != changes:
		r.mu.Unlock()
		return nil, true, nil
	case t.opening != nil:
		o := t.opening
		r.mu.Unlock()
		return o.wait(ctx, t.id, cert)
	}
	same := t.conn != nil && sameCertificate(t.conn.cert, cert)
	if same && !t.conn.suspect.Load() {
		defer r.mu.Unlock()
		t.conn.used = time.Now()
		return t.conn.store, false, nil
	}
	openCtx, cancel := context.WithCancel(ctx)
	o := &remoteTenantOpening{cert: cert, cancel: cancel, done: make(chan struct{})}
	if same {
		o.suspect = t.conn
		o.suspect.calls++
	}
	t.opening = o
	r.mu.Unlock()
	return r.lead(ctx, openCtx, t, o)
}

// wait waits for the attempt of another Resolve. Its outcome is this one's too
// when both were given the same certificate.
func (o *remoteTenantOpening) wait(ctx context.Context, id string, cert *tls.Certificate) (store *remoteTenantStore, again bool, err error) {
	select {
	case <-o.done:
	case <-ctx.Done():
		return nil, false, openError(id, connectError(ctx, id, ctx.Err()))
	}
	if o.again || !sameCertificate(o.cert, cert) {
		return nil, true, nil
	}
	return o.store, false, o.err
}

// lead makes the attempt o. ctx is the caller's, and openCtx ends with the
// attempt.
func (r *RemoteTenantStoreResolver) lead(ctx, openCtx context.Context, t *remoteTenant, o *remoteTenantOpening) (store *remoteTenantStore, again bool, err error) {
	var conn *remoteTenantConn
	// Deferred, so that a Dial that panics leaves no one waiting.
	defer func() { store, again, err = r.finish(ctx, t, o, conn, err) }()
	if o.suspect != nil && o.suspect.healthy(openCtx) {
		conn = o.suspect
		return nil, false, nil
	}
	conn, err = r.open(openCtx, t.id, o.cert)
	return nil, false, err
}

// finish ends the attempt o, which gave conn or err. A connection that was
// opened is taken into use in place of the one before it, unless the resolver
// was closed or the credential withdrawn meanwhile: then it is closed.
func (r *RemoteTenantStoreResolver) finish(ctx context.Context, t *remoteTenant, o *remoteTenantOpening, conn *remoteTenantConn, err error) (*remoteTenantStore, bool, error) {
	o.cancel()
	var unused []*remoteTenantConn
	r.mu.Lock()
	t.opening = nil
	opened := conn != nil && conn != o.suspect
	again := false
	switch {
	case r.closed:
		o.err = &ClientClosedError{}
	case o.withdrawn:
		again, o.again = true, true
	case conn == nil:
		// The others do not share the end of this caller's own patience.
		o.err, o.again = err, err == nil || ctx.Err() != nil
	default:
		o.store = conn.store
		conn.used = time.Now()
		if opened {
			if t.conn != nil && t.conn.retire() {
				unused = append(unused, t.conn)
			}
			t.conn, opened = conn, false
			t.changes++
			conn.idle = time.AfterFunc(tenantConnIdleTime, func() { r.closeIdle(t, conn) })
		}
	}
	if opened {
		unused = append(unused, conn)
	}
	if o.suspect != nil && o.suspect.endCall() {
		unused = append(unused, o.suspect)
	}
	close(o.done)
	r.mu.Unlock()
	for _, c := range unused {
		// No answer depends on it any more.
		_ = c.close()
	}
	return o.store, again, o.err
}

// Close closes every connection. A call in progress is ended, and its
// connection closes with it; whether a write among them was applied is not
// known. The stores that were resolved stop working, and Resolve answers
// *ClientClosedError. A second Close is a no-op.
func (r *RemoteTenantStoreResolver) Close() error {
	r.mu.Lock()
	var unused []*remoteTenantConn
	for _, t := range r.tenants {
		if t.opening != nil {
			t.opening.cancel()
		}
		if t.conn != nil && t.conn.retire() {
			unused = append(unused, t.conn)
		}
		t.conn = nil
	}
	r.tenants, r.closed = nil, true
	r.mu.Unlock()
	r.end()

	// Side by side, because a transport may take leave of its server.
	errs := make([]error, len(unused))
	var wg sync.WaitGroup
	for i, c := range unused {
		wg.Go(func() {
			if err := c.close(); err != nil {
				errs[i] = &tenantStoreCloseError{tenantID: c.store.tenantID, err: err}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// enter returns the tenant id for a Resolve, which ends with leave.
func (r *RemoteTenantStoreResolver) enter(id string) (*remoteTenant, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, &ClientClosedError{}
	}
	t := r.tenants[id]
	if t == nil {
		t = &remoteTenant{id: id}
		r.tenants[id] = t
	}
	t.resolving++
	return t, nil
}

// leave ends a Resolve.
func (r *RemoteTenantStoreResolver) leave(t *remoteTenant) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t.resolving--
	r.forget(t)
}

// forget drops a tenant that has no connection and is not being resolved. The
// caller holds mu.
func (r *RemoteTenantStoreResolver) forget(t *remoteTenant) {
	if t.conn == nil && t.resolving == 0 {
		delete(r.tenants, t.id)
	}
}

// changes returns how often the tenant's connection has changed.
func (r *RemoteTenantStoreResolver) changes(t *remoteTenant) uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return t.changes
}

// withdraw takes the tenant's connection out of use and gives up the attempt to
// open one, because the source has no credential for it. It reports false, and
// does nothing, when a connection was taken into use since the source was
// asked.
func (r *RemoteTenantStoreResolver) withdraw(t *remoteTenant, changes uint64) bool {
	r.mu.Lock()
	if t.changes != changes {
		defer r.mu.Unlock()
		return t.conn == nil && t.opening == nil
	}
	t.changes++
	if t.opening != nil {
		t.opening.withdrawn = true
		t.opening.cancel()
	}
	conn := t.conn
	t.conn = nil
	unused := conn != nil && conn.retire()
	r.mu.Unlock()
	if unused {
		_ = conn.close()
	}
	return true
}

// closeIdle closes a connection that has not been used for tenantConnIdleTime,
// and looks again later at one that has.
func (r *RemoteTenantStoreResolver) closeIdle(t *remoteTenant, conn *remoteTenantConn) {
	r.mu.Lock()
	if conn.retired {
		r.mu.Unlock()
		return
	}
	left := tenantConnIdleTime - time.Since(conn.used)
	if conn.calls > 0 {
		left = tenantConnIdleTime
	}
	if left > 0 {
		conn.idle.Reset(left)
		r.mu.Unlock()
		return
	}
	conn.retire()
	t.conn = nil
	r.forget(t)
	r.mu.Unlock()
	_ = conn.close()
}

// beginCall returns the connection a tenant has for one call, which ends with
// endCall. Without one nothing is sent.
func (r *RemoteTenantStoreResolver) beginCall(id string) (*remoteTenantConn, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.tenants[id]
	if t == nil || t.conn == nil {
		return nil, &TenantStoreUnreachableError{TenantID: id, Err: &ClientClosedError{}}
	}
	t.conn.calls++
	return t.conn, nil
}

// endCall ends a call, and closes its connection when that is out of use and
// this was the last call on it.
func (r *RemoteTenantStoreResolver) endCall(conn *remoteTenantConn) {
	r.mu.Lock()
	unused := conn.endCall()
	r.mu.Unlock()
	if unused {
		_ = conn.close()
	}
}

// open connects to a tenant with its own credential and checks that the
// database is there.
func (r *RemoteTenantStoreResolver) open(ctx context.Context, id string, cert *tls.Certificate) (*remoteTenantConn, error) {
	conn, err := r.dial(ctx, id, cert)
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

// noTenantCredential reports whether the source answered that it has no
// credential of the tenant's own.
func noTenantCredential(err error) bool {
	if _, ok := errors.AsType[*TenantCredentialNotFoundError](err); ok {
		return true
	}
	_, ok := errors.AsType[*TenantCredentialMismatchError](err)
	return ok
}

// sameCertificate reports whether a and b present the same certificates.
func sameCertificate(a, b *tls.Certificate) bool {
	return slices.EqualFunc(a.Certificate, b.Certificate, bytes.Equal)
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
func (r *RemoteTenantStoreResolver) dial(ctx context.Context, id string, cert *tls.Certificate) (*remoteTenantConn, error) {
	parent, err := r.cfg.Dial(ctx, id, r.tlsConfig(cert))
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
	conn := &remoteTenantConn{
		cert:    cert,
		client:  client,
		parent:  parent,
		adapter: &kvStoreAdapter{kv: client.KV(), index: client.Index()},
	}
	conn.store = &remoteTenantStore{tenantID: id, resolver: r, guarded: conn.adapter.HasGuardedBatch()}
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
	cert   *tls.Certificate
	client *Client
	// parent is the transport Dial returned, from which client's was derived.
	parent  transport.Transport
	adapter *kvStoreAdapter
	store   *remoteTenantStore
	// suspect is set when an operation failed in a way that an ended
	// connection could explain.
	suspect atomic.Bool

	// The resolver's mu guards what follows. calls counts the calls in progress,
	// and used is when the connection was last resolved or a call on it ended.
	calls int
	used  time.Time
	// idle closes the connection when it is not used.
	idle *time.Timer
	// retired is set when the connection is out of use. No call begins on it.
	retired bool
}

// retire takes the connection out of use. It reports whether the caller has to
// close it, which is so when no call is in progress; otherwise the last one
// does. The caller holds the resolver's mu.
func (c *remoteTenantConn) retire() bool {
	c.retired = true
	c.idle.Stop()
	return c.calls == 0
}

// endCall counts a call as ended. It reports whether the caller has to close
// the connection. The caller holds the resolver's mu.
func (c *remoteTenantConn) endCall() bool {
	c.calls--
	c.used = time.Now()
	return c.retired && c.calls == 0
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

// healthy asks a suspect connection whether it can serve another operation.
func (c *remoteTenantConn) healthy(ctx context.Context) bool {
	// Cleared first, so that a call that fails meanwhile is not forgotten.
	c.suspect.Store(false)
	if c.client.Healthy(ctx) {
		return true
	}
	c.suspect.Store(true)
	return false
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

// remoteTenantStore is the store of one tenant. Each operation is a call on the
// connection the tenant has at that time, with the errors of a
// TenantStoreResolver's store. It does not offer the client.
type remoteTenantStore struct {
	tenantID string
	resolver *RemoteTenantStoreResolver
	guarded  bool
}

// Compile-time interface assertions.
var (
	_ kvstore.AtomicKVStore            = (*remoteTenantStore)(nil)
	_ kvstore.MultiGuardedBatchKVStore = (*remoteTenantStore)(nil)
	_ kvstore.GuardedBatchReporter     = (*remoteTenantStore)(nil)
)

// storeCall runs one operation on the connection of s's tenant and returns its
// error as the store answers it. The connection stays open until op returns. An
// error of a call during which the resolver was closed is that end's, whatever
// the transport makes of it: each has its own for a call that was cut off.
func storeCall[T any](ctx context.Context, s *remoteTenantStore, op func(ctx context.Context, kv *kvStoreAdapter) (T, error)) (T, error) {
	conn, err := s.resolver.beginCall(s.tenantID)
	if err != nil {
		var none T
		return none, err
	}
	defer s.resolver.endCall(conn)
	callCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(s.resolver.ctx, cancel)()

	result, err := op(callCtx, conn.adapter)
	if err != nil && ctx.Err() == nil && s.resolver.ctx.Err() != nil {
		return result, &tenantStoreClosedError{tenantID: s.tenantID, err: err}
	}
	return result, conn.result(err)
}

// storeDo is storeCall for an operation that returns an error alone.
func storeDo(ctx context.Context, s *remoteTenantStore, op func(ctx context.Context, kv *kvStoreAdapter) error) error {
	_, err := storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (struct{}, error) {
		return struct{}{}, op(ctx, kv)
	})
	return err
}

// result returns the error of an operation as the store answers it, and marks
// the connection when its end could be the cause. A refusal of a sealed tenant,
// a capability the server does not have and a caller that gave up say nothing
// about the connection.
func (c *remoteTenantConn) result(err error) error {
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrTenantStoreSealed) && !errors.Is(err, kvstore.ErrIndexUnsupported) && !errors.Is(err, context.Canceled) {
		c.suspect.Store(true)
	}
	return tenantStoreError(c.store.tenantID, err)
}

// HasGuardedBatch reports whether the transport runs a guarded batch as one
// transaction.
func (s *remoteTenantStore) HasGuardedBatch() bool { return s.guarded }

// Put implements kvstore.KVStore.
func (s *remoteTenantStore) Put(ctx context.Context, key string, value []byte) error {
	return storeDo(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) error {
		return kv.Put(ctx, key, value)
	})
}

// Get implements kvstore.KVStore.
func (s *remoteTenantStore) Get(ctx context.Context, key string) ([]byte, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) ([]byte, error) {
		return kv.Get(ctx, key)
	})
}

// Delete implements kvstore.KVStore.
func (s *remoteTenantStore) Delete(ctx context.Context, key string) error {
	return storeDo(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) error {
		return kv.Delete(ctx, key)
	})
}

// Scan implements kvstore.KVStore. An error of fn ends the scan and is
// returned as it is.
func (s *remoteTenantStore) Scan(ctx context.Context, prefix string, fn func(key string, value []byte) error) error {
	// stopped is the scan's error when fn ended it, and nil otherwise.
	stopped, err := storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (stopped, err error) {
		var failed error
		err = kv.Scan(ctx, prefix, func(key string, value []byte) error {
			failed = fn(key, value)
			return failed
		})
		if failed != nil {
			return err, nil
		}
		return nil, err
	})
	if stopped != nil {
		return stopped
	}
	return err
}

// List implements kvstore.KVStore.
func (s *remoteTenantStore) List(ctx context.Context, prefix string) ([]string, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) ([]string, error) {
		return kv.List(ctx, prefix)
	})
}

// Exists implements kvstore.KVStore.
func (s *remoteTenantStore) Exists(ctx context.Context, key string) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.Exists(ctx, key)
	})
}

// PutIfAbsent implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) PutIfAbsent(ctx context.Context, key string, value []byte) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.PutIfAbsent(ctx, key, value)
	})
}

// CompareAndDelete implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) CompareAndDelete(ctx context.Context, key string, expected []byte) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.CompareAndDelete(ctx, key, expected)
	})
}

// CompareAndSwap implements kvstore.AtomicKVStore.
func (s *remoteTenantStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.CompareAndSwap(ctx, key, expected, next)
	})
}

// PutAllIfUnchanged implements kvstore.GuardedBatchKVStore.
func (s *remoteTenantStore) PutAllIfUnchanged(ctx context.Context, guardKey string, guardValue []byte, writes []kvstore.KV) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.PutAllIfUnchanged(ctx, guardKey, guardValue, writes)
	})
}

// PutAllIfAllUnchanged implements kvstore.MultiGuardedBatchKVStore.
func (s *remoteTenantStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (bool, error) {
		return kv.PutAllIfAllUnchanged(ctx, guards, writes)
	})
}

// RegisterEntityIndexes implements kvstore.KVStore.
func (s *remoteTenantStore) RegisterEntityIndexes(entityType string, indexes []kvstore.EntityIndex) error {
	return storeDo(context.Background(), s, func(ctx context.Context, kv *kvStoreAdapter) error {
		call := &kvStoreAdapter{kv: kv.kv, index: callIndexClient{IndexClient: kv.index, ctx: ctx}}
		return call.RegisterEntityIndexes(entityType, indexes)
	})
}

// callIndexClient creates indexes under the context of one call.
// kvstore.KVStore gives RegisterEntityIndexes none, and the end of the resolver
// ends the registration too.
type callIndexClient struct {
	transport.IndexClient
	ctx context.Context
}

// IndexCreate implements transport.IndexClient.
func (c callIndexClient) IndexCreate(_ context.Context, name, fieldName string, config transport.IndexConfig) error {
	return c.IndexClient.IndexCreate(c.ctx, name, fieldName, config)
}

// QueryIndex implements kvstore.KVStore.
func (s *remoteTenantStore) QueryIndex(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) ([][]byte, error) {
		return kv.QueryIndex(ctx, indexName, value)
	})
}

// ScanIndex implements kvstore.KVStore.
func (s *remoteTenantStore) ScanIndex(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (map[string][][]byte, error) {
		return kv.ScanIndex(ctx, indexName, start, end)
	})
}

// QueryCompoundIndex implements kvstore.KVStore.
func (s *remoteTenantStore) QueryCompoundIndex(ctx context.Context, indexName string, values [][]byte) ([][]byte, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) ([][]byte, error) {
		return kv.QueryCompoundIndex(ctx, indexName, values)
	})
}

// ScanCompoundIndex implements kvstore.KVStore.
func (s *remoteTenantStore) ScanCompoundIndex(ctx context.Context, indexName string, prefixValues [][]byte, rangeStart, rangeEnd []byte) (map[string][][]byte, error) {
	return storeCall(ctx, s, func(ctx context.Context, kv *kvStoreAdapter) (map[string][][]byte, error) {
		return kv.ScanCompoundIndex(ctx, indexName, prefixValues, rangeStart, rangeEnd)
	})
}
