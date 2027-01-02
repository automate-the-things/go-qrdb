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

package sdk_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// scriptedTransport is a transport of tenant acme whose answers a test sets.
// It is its own confined copy: WithDatabase returns a second one that shares
// the script.
type scriptedTransport struct {
	transport.KVClient
	transport.IndexClient
	transport.DatabaseClient

	script   *script
	database string
	closed   int
}

// script is what a scriptedTransport answers.
type script struct {
	scopeErr, connectErr, databaseErr, getErr, closeErr error
	info                                                *transport.DatabaseInfo
	unhealthy                                           bool
	// onConnect, onGet and onClose run in the call they name.
	onConnect, onGet, onClose func()
	// onIndexCreate gives the outcome of an IndexCreate.
	onIndexCreate func(ctx context.Context) error
	healthChecks  int
	// connected holds the database each connected transport was confined to.
	connected []string
	confined  *scriptedTransport
}

func newScripted(s *script) *scriptedTransport {
	if s.info == nil {
		s.info = &transport.DatabaseInfo{TenantID: "acme", Name: recordsDB}
	}
	return &scriptedTransport{script: s}
}

func (s *scriptedTransport) WithDatabase(name string) (transport.Transport, error) {
	if s.script.scopeErr != nil {
		return nil, s.script.scopeErr
	}
	s.script.confined = &scriptedTransport{script: s.script, database: name}
	return s.script.confined, nil
}

func (s *scriptedTransport) Connect(context.Context) error {
	s.script.connected = append(s.script.connected, s.database)
	runHook(s.script.onConnect)
	return s.script.connectErr
}

func (s *scriptedTransport) Close() error {
	s.closed++
	runHook(s.script.onClose)
	return s.script.closeErr
}

func runHook(hook func()) {
	if hook != nil {
		hook()
	}
}

func (s *scriptedTransport) Healthy(context.Context) bool {
	s.script.healthChecks++
	return !s.script.unhealthy
}

func (s *scriptedTransport) Request(context.Context, string, any, any) error { return nil }

func (s *scriptedTransport) GetDatabase(context.Context, string) (*transport.DatabaseInfo, error) {
	return s.script.info, s.script.databaseErr
}

func (s *scriptedTransport) Get(context.Context, string, ...transport.ReadOption) ([]byte, error) {
	runHook(s.script.onGet)
	return []byte("v"), s.script.getErr
}

func (s *scriptedTransport) IndexCreate(ctx context.Context, _, _ string, _ transport.IndexConfig) error {
	return s.script.onIndexCreate(ctx)
}

// unconfinable is a transport that cannot be confined to a database.
type unconfinable struct {
	transport.Transport
	closed int
}

func (u *unconfinable) Close() error { u.closed++; return nil }

// scriptedResolver returns a resolver whose dials answer with next in turn.
func scriptedResolver(t *testing.T, next ...transport.Transport) *remoteResolver {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	certs := map[string]*tls.Certificate{"acme": issue(t, ca, "program", "acme")}
	return newRemoteResolver(t, remoteKind{dial: func(string, *tls.Config) (transport.Transport, error) {
		if len(next) == 0 {
			return nil, errors.New("one dial too many")
		}
		tr := next[0]
		next = next[1:]
		return tr, nil
	}}, "", ca.Pool, certs)
}

// assertClosed checks that a transport and the copy confined to the database
// were closed the same number of times.
func assertClosed(t *testing.T, tr *scriptedTransport, want int) {
	t.Helper()
	if tr.closed != want {
		t.Errorf("the dialed transport was closed %d times, want %d", tr.closed, want)
	}
	if c := tr.script.confined; c != nil && c.closed != want {
		t.Errorf("the confined transport was closed %d times, want %d", c.closed, want)
	}
}

func TestNewRemoteTenantStoreResolver_ConfigRefused(t *testing.T) {
	for _, tc := range []struct {
		name, field string
		change      func(*sdk.RemoteTenantStoreConfig)
	}{
		{"no credentials", "Credentials", func(c *sdk.RemoteTenantStoreConfig) { c.Credentials = nil }},
		{"no dial", "Dial", func(c *sdk.RemoteTenantStoreConfig) { c.Dial = nil }},
		{"no database", "Database", func(c *sdk.RemoteTenantStoreConfig) { c.Database = "" }},
		{"the default database", "Database", func(c *sdk.RemoteTenantStoreConfig) { c.Database = "system" }},
		{"a reserved database", "Database", func(c *sdk.RemoteTenantStoreConfig) { c.Database = "wal" }},
		{"no trust domain", "TrustDomain", func(c *sdk.RemoteTenantStoreConfig) { c.TrustDomain = "" }},
		{"no roots", "RootCAs", func(c *sdk.RemoteTenantStoreConfig) { c.RootCAs = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := sdk.RemoteTenantStoreConfig{
				Credentials: &credentialMap{},
				Dial: func(context.Context, string, *tls.Config) (transport.Transport, error) {
					return nil, errors.New("not dialed")
				},
				Database: recordsDB, TrustDomain: "qrdb.cluster", RootCAs: x509.NewCertPool(),
			}
			if _, err := sdk.NewRemoteTenantStoreResolver(cfg); err != nil {
				t.Fatalf("a complete configuration is refused: %v", err)
			}
			tc.change(&cfg)
			r, err := sdk.NewRemoteTenantStoreResolver(cfg)
			refused, ok := errors.AsType[*transport.ConfigError](err)
			if r != nil || !ok || refused.Field != tc.field || refused.Reason == "" {
				t.Errorf("= %v, %T %v, want a *transport.ConfigError of %s", r, err, err, tc.field)
			}
		})
	}
}

// The certificate is presented to a server that asks for one of an authority
// the certificate is not from, and the server is verified by the configured
// roots alone.
func TestRemoteTenantStore_TLSConfigPresentsTheTenantsCertificate(t *testing.T) {
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	cert := issue(t, ca, "program", "acme")
	var seen []*tls.Config
	stop := errors.New("stop")
	r := newRemoteResolver(t, remoteKind{dial: func(_ string, cfg *tls.Config) (transport.Transport, error) {
		seen = append(seen, cfg)
		return nil, stop
	}}, "", ca.Pool, map[string]*tls.Certificate{"acme": cert})
	for range 2 {
		if _, err := r.Resolve(t.Context(), "acme"); !errors.Is(err, stop) || errors.Is(err, sdk.ErrTenantStoreSealed) {
			t.Fatalf("Resolve: err = %v, want Dial's own error", err)
		}
	}
	if len(seen) != 2 || seen[0] == seen[1] {
		t.Fatalf("%d configurations, want one of its own for each dial", len(seen))
	}
	got, err := seen[0].GetClientCertificate(&tls.CertificateRequestInfo{AcceptableCAs: [][]byte{[]byte("another")}})
	if err != nil || got != cert {
		t.Errorf("the certificate presented = %v, %v, want the tenant's", got, err)
	}
	if seen[0].RootCAs != ca.Pool || seen[0].InsecureSkipVerify || seen[0].MinVersion != tls.VersionTLS13 {
		t.Errorf("RootCAs, InsecureSkipVerify or MinVersion differ: %v, %#x", seen[0].InsecureSkipVerify, seen[0].MinVersion)
	}
}

// A connection that is not opened is closed, and its error says why.
func TestRemoteTenantStore_FailedOpenClosesTheTransport(t *testing.T) {
	refused := errors.New("refused")
	sealed := &transport.RequestError{Method: "tool", Reason: "TENANT_SEALED"}
	for _, tc := range []struct {
		name   string
		script script
		sealed bool
		check  func(err error) bool
	}{
		{"cannot be confined", script{scopeErr: refused}, false, func(err error) bool { return errors.Is(err, refused) }},
		{"certificate refused", script{connectErr: refused}, false, func(err error) bool { return errors.Is(err, refused) }},
		{"no connection", script{connectErr: &transport.ConnectionError{Err: refused}}, true, func(err error) bool {
			_, ok := errors.AsType[*sdk.TenantStoreUnreachableError](err)
			return ok && errors.Is(err, refused)
		}},
		{"tenant sealed", script{databaseErr: sealed}, true, transport.IsTenantSealed},
		{"tenant sealed, inside the call's own error", script{databaseErr: &transport.RequestError{Method: "GetDatabase", Err: sealed}}, true, transport.IsTenantSealed},
		{"no database", script{databaseErr: &transport.KeyNotFoundError{}}, false, func(err error) bool {
			missing, ok := errors.AsType[*transport.DatabaseNotFoundError](err)
			return ok && missing.Name == recordsDB
		}},
		{"answered for another tenant", script{info: &transport.DatabaseInfo{TenantID: "vault"}}, false, func(err error) bool {
			mismatch, ok := errors.AsType[*sdk.TenantCredentialMismatchError](err)
			return ok && mismatch.TenantID == "acme" && mismatch.CertificateTenantID == "vault"
		}},
		{"answered for no tenant", script{info: &transport.DatabaseInfo{}}, false, func(err error) bool {
			mismatch, ok := errors.AsType[*sdk.TenantCredentialMismatchError](err)
			return ok && mismatch.CertificateTenantID == sdk.SystemTenantID
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := newScripted(&tc.script)
			store, err := scriptedResolver(t, tr).Resolve(t.Context(), "acme")
			if store != nil || err == nil || !tc.check(err) {
				t.Errorf("Resolve = %v, %T %v", store, err, err)
			}
			if got := errors.Is(err, sdk.ErrTenantStoreSealed); got != tc.sealed {
				t.Errorf("errors.Is(%v, ErrTenantStoreSealed) = %v, want %v", err, got, tc.sealed)
			}
			assertClosed(t, tr, 1)
		})
	}
}

func TestRemoteTenantStore_TransportThatCannotBeUsedRefused(t *testing.T) {
	plain := &unconfinable{}
	store, err := scriptedResolver(t, plain).Resolve(t.Context(), "acme")
	assertRefused(t, store, err)
	if _, ok := errors.AsType[*transport.DatabaseScopeUnsupportedError](err); !ok || plain.closed != 1 {
		t.Errorf("err = %T %v, closed %d times, want *transport.DatabaseScopeUnsupportedError and once", err, err, plain.closed)
	}
	store, err = scriptedResolver(t, nil).Resolve(t.Context(), "acme")
	assertRefused(t, store, err)
}

// failingSource is a credential source that fails.
type failingSource struct{ err error }

func (s failingSource) TenantCredential(context.Context, string) (*tls.Certificate, error) {
	return nil, s.err
}

// A source that cannot answer says nothing about the tenant's store.
func TestRemoteTenantStore_SourceErrorIsNotSealed(t *testing.T) {
	failed := &transport.ConnectionError{Err: errors.New("the key store is away")}
	r := newRemoteResolver(t, remoteKind{}, "", x509.NewCertPool(), nil, func(cfg *sdk.RemoteTenantStoreConfig) {
		cfg.Credentials = failingSource{failed}
	})
	store, err := r.Resolve(t.Context(), "acme")
	assertRefused(t, store, err)
	if !errors.Is(err, failed) || len(r.dials.counts()) != 0 {
		t.Errorf("err = %v after %v dials, want the source's error and none", err, r.dials.counts())
	}
}

// A caller that gives up is told so, and not that the tenant is unreachable.
func TestRemoteTenantStore_CanceledResolveIsNotUnreachable(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	tr := newScripted(&script{connectErr: &transport.ConnectionError{Err: errors.New("operation was canceled")}})
	store, err := scriptedResolver(t, tr).Resolve(ctx, "acme")
	assertRefused(t, store, err)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err = %v, want context.Canceled", err)
	}
	assertClosed(t, tr, 1)
}

// After a failed operation the next Resolve asks the connection once. One that
// works stays, and one that has ended is replaced and closed.
func TestRemoteTenantStore_EndedConnectionReplaced(t *testing.T) {
	first, second := newScripted(&script{}), newScripted(&script{})
	r := scriptedResolver(t, first, second)
	use := func(want error) {
		t.Helper()
		if _, err := r.mustResolve(t, "acme").Get(t.Context(), "k"); !errors.Is(err, want) {
			t.Fatalf("Get: err = %v, want %v", err, want)
		}
	}
	use(nil)
	use(nil)
	if first.script.healthChecks != 0 {
		t.Errorf("a connection that works was asked %d times", first.script.healthChecks)
	}

	lost := &transport.RequestError{Method: "Get", Err: errors.New("lost")}
	first.script.getErr = lost
	use(lost)
	first.script.getErr = nil
	use(nil)
	use(nil)
	if first.script.healthChecks != 1 || r.dials.counts()["acme"] != 1 {
		t.Errorf("asked %d times and dialed %v, want once and once", first.script.healthChecks, r.dials.counts())
	}
	assertClosed(t, first, 0)

	first.script.getErr, first.script.unhealthy = lost, true
	use(lost)
	use(nil)
	if got := r.dials.counts()["acme"]; got != 2 {
		t.Errorf("dialed %d times, want 2", got)
	}
	assertClosed(t, first, 1)
	assertClosed(t, second, 0)
	if got := second.script.connected; len(got) != 1 || got[0] != recordsDB {
		t.Errorf("connected to %q, want the one confined transport", got)
	}
}

// Close closes both transports of a connection and says which tenant's failed.
func TestRemoteTenantStore_ResolveAfterCloseRefused(t *testing.T) {
	failed := errors.New("close failed")
	tr := newScripted(&script{closeErr: failed})
	r := scriptedResolver(t, tr)
	r.mustResolve(t, "acme")
	if err := r.Close(); !errors.Is(err, failed) {
		t.Errorf("Close: err = %v, want the transport's", err)
	}
	assertClosed(t, tr, 1)
	if err := r.Close(); err != nil {
		t.Errorf("a second Close: %v", err)
	}
	store, err := r.Resolve(t.Context(), "acme")
	assertRefused(t, store, err)
	if _, ok := errors.AsType[*sdk.ClientClosedError](err); !ok {
		t.Errorf("err = %T %v, want *ClientClosedError", err, err)
	}
}

// RegisterEntityIndexes is given no context of its caller. Close ends it as it
// ends every other call, and its connection closes with it.
func TestRemoteTenantStore_CloseEndsAnIndexRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := newScripted(&script{onIndexCreate: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return &transport.RequestError{Method: "IndexCreate", Err: ctx.Err()}
			case <-time.After(time.Hour):
				return nil
			}
		}})
		r, _ := perTenant(t, map[string][]*scriptedTransport{"acme": {tr}})
		store := r.mustResolve(t, "acme")
		registered := make(chan error, 1)
		go func() {
			registered <- store.RegisterEntityIndexes("account", []kvstore.EntityIndex{{FieldName: "Email", JSONFieldName: "email"}})
		}()
		synctest.Wait()
		if err := r.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
		err := <-registered
		if _, ok := errors.AsType[*sdk.ClientClosedError](err); !ok || errors.Is(err, sdk.ErrTenantStoreSealed) {
			t.Errorf("the registration in progress: err = %T %v, want *ClientClosedError alone", err, err)
		}
		synctest.Wait()
		assertClosed(t, tr, 1)
	})
}

// A connection that is opened while the resolver closes, or while the tenant's
// credential is withdrawn, is closed and serves no one.
func TestRemoteTenantStore_LateConnectionClosed(t *testing.T) {
	t.Run("resolver closed", func(t *testing.T) {
		var r *remoteResolver
		late := newScripted(&script{})
		r = scriptedResolver(t, &dialHook{scriptedTransport: late, onScope: func() { _ = r.Close() }})
		store, err := r.Resolve(t.Context(), "acme")
		assertRefused(t, store, err)
		if _, ok := errors.AsType[*sdk.ClientClosedError](err); !ok {
			t.Errorf("err = %T %v, want *ClientClosedError", err, err)
		}
		assertClosed(t, late, 1)
	})
	t.Run("credential withdrawn", func(t *testing.T) {
		var r *remoteResolver
		late := newScripted(&script{})
		r = scriptedResolver(t, &dialHook{scriptedTransport: late, onScope: func() {
			r.creds.set("acme", nil)
			store, err := r.Resolve(t.Context(), "acme")
			assertNoCredential(t, store, err)
		}})
		store, err := r.Resolve(t.Context(), "acme")
		assertNoCredential(t, store, err)
		assertClosed(t, late, 1)
	})
}

// perTenant returns a resolver whose dials for a tenant answer with the
// transports next has for it in turn, and the authority of its certificates.
func perTenant(t *testing.T, next map[string][]*scriptedTransport) (*remoteResolver, *qrdbdharness.CA) {
	t.Helper()
	ca, err := qrdbdharness.NewCA(t.TempDir())
	if err != nil {
		t.Fatalf("CA: %v", err)
	}
	certs := make(map[string]*tls.Certificate)
	for id, transports := range next {
		certs[id] = issue(t, ca, "program", id)
		for _, tr := range transports {
			tr.script.info = &transport.DatabaseInfo{TenantID: id, Name: recordsDB}
		}
	}
	var r *remoteResolver
	var mu sync.Mutex
	r = newRemoteResolver(t, remoteKind{}, "", ca.Pool, certs, func(cfg *sdk.RemoteTenantStoreConfig) {
		cfg.Dial = func(_ context.Context, id string, _ *tls.Config) (transport.Transport, error) {
			mu.Lock()
			defer mu.Unlock()
			r.dials.add(id)
			if len(next[id]) == 0 {
				return nil, errors.New("one dial too many")
			}
			tr := next[id][0]
			next[id] = next[id][1:]
			return r.dials.record(id, tr), nil
		}
	})
	return r, ca
}

// resolved is what a Resolve returned.
type resolved struct {
	store kvstore.KVStore
	err   error
}

// resolveAll starts n calls of Resolve for acme and returns where their
// outcomes arrive.
func (r *remoteResolver) resolveAll(ctx context.Context, n int) <-chan resolved {
	out := make(chan resolved, n)
	for range n {
		go func() {
			store, err := r.Resolve(ctx, "acme")
			out <- resolved{store, err}
		}()
	}
	return out
}

// Calls that resolve one tenant at the same time share one dial and its
// outcome: for the first connection, for a renewed certificate and for a dial
// that fails.
func TestRemoteTenantStore_ConcurrentResolveDialsOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const callers = 32
		release := make(chan struct{})
		wait := func() { <-release }
		refused := errors.New("refused")
		first, second := newScripted(&script{onConnect: wait}), newScripted(&script{onConnect: wait})
		third := newScripted(&script{onConnect: wait, connectErr: refused})
		r, ca := perTenant(t, map[string][]*scriptedTransport{"acme": {first, second, third}})
		for i, want := range []error{nil, nil, refused} {
			r.creds.set("acme", issue(t, ca, "program", "acme"))
			out := r.resolveAll(t.Context(), callers)
			// Every caller is now blocked: one in the dial and the others on it.
			synctest.Wait()
			r.assertConnections(t, "during the dial", i+1, max(0, i-1))
			if len(out) != 0 {
				t.Errorf("dial %d: %d calls returned before it ended", i+1, len(out))
			}
			release <- struct{}{}
			var store kvstore.KVStore
			for range callers {
				got := <-out
				if !errors.Is(got.err, want) || (got.store == nil) != (want != nil) {
					t.Fatalf("dial %d: Resolve = %v, %v, want the error %v", i+1, got.store, got.err, want)
				}
				if store != nil && got.store != store {
					t.Errorf("dial %d: two callers have different stores", i+1)
				}
				store = got.store
			}
		}
		r.assertConnections(t, "after three certificates", 3, 2)
		assertClosed(t, first, 1)
		assertClosed(t, second, 0)
		assertClosed(t, third, 1)
	})
}

// A caller that gives up during its dial takes no one with it: another one that
// waits dials.
func TestRemoteTenantStore_CallerThatGivesUpIsReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		leading, giveUp := context.WithCancel(t.Context())
		given := newScripted(&script{connectErr: &transport.ConnectionError{Err: context.Canceled}, onConnect: func() { <-leading.Done() }})
		kept := newScripted(&script{})
		r, _ := perTenant(t, map[string][]*scriptedTransport{"acme": {given, kept}})
		leader := r.resolveAll(leading, 1)
		synctest.Wait()
		impatient, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		late := r.resolveAll(impatient, 1)
		others := r.resolveAll(t.Context(), 8)
		got := <-late
		assertUnreachable(t, "a caller whose deadline passed", got.err, "acme")
		if got.store != nil || !errors.Is(got.err, context.DeadlineExceeded) {
			t.Errorf("a caller whose deadline passed: %v, %v, want no store and its deadline", got.store, got.err)
		}

		giveUp()
		got = <-leader
		assertRefused(t, got.store, got.err)
		if !errors.Is(got.err, context.Canceled) {
			t.Errorf("the caller that gave up: err = %v, want context.Canceled", got.err)
		}
		for range 8 {
			if got := <-others; got.err != nil {
				t.Errorf("a caller that waited: %v", got.err)
			}
		}
		r.assertConnections(t, "one caller gave up", 2, 1)
		assertClosed(t, kept, 0)
	})
}

// While the connection of one tenant is being opened, checked or closed, every
// other tenant is resolved and served, and so are the calls on a connection the
// tenant still has.
func TestRemoteTenantStore_OneTenantsDialDoesNotHoldAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		wait := func() { <-release }
		first := newScripted(&script{onClose: wait})
		second := newScripted(&script{onConnect: wait})
		vault, other := newScripted(&script{}), newScripted(&script{})
		r, ca := perTenant(t, map[string][]*scriptedTransport{"acme": {first, second}, "vault": {vault}, "other": {other}})
		acme := r.mustResolve(t, "acme")
		r.mustResolve(t, "vault")
		r.creds.set("acme", issue(t, ca, "program", "acme"))
		out := r.resolveAll(t.Context(), 1)
		synctest.Wait()

		served := func(when string, store kvstore.KVStore) {
			t.Helper()
			if got, err := store.Get(t.Context(), "k"); err != nil || string(got) != "v" {
				t.Errorf("%s: Get = %q, %v, want v", when, got, err)
			}
		}
		// A call that is held would end this test as a deadlock.
		served("a renewal under way, the tenant itself", acme)
		served("a renewal under way, a tenant with a connection", r.mustResolve(t, "vault"))
		served("a renewal under way, a tenant without one", r.mustResolve(t, "other"))
		if len(out) != 0 {
			t.Error("Resolve returned before its dial ended")
		}

		release <- struct{}{}
		synctest.Wait()
		// The first connection's Close is now the one that waits.
		if first.script.confined.closed != 1 {
			t.Error("the replaced connection is not being closed")
		}
		served("a close under way, the tenant itself", acme)
		served("a close under way, another tenant", r.mustResolve(t, "vault"))
		close(release)
		if got := <-out; got.err != nil {
			t.Errorf("Resolve with the renewed certificate: %v", got.err)
		}
		assertClosed(t, first, 1)
	})
}

// A connection closes when it was not used for five minutes. Resolving the
// tenant and the end of a call are uses, and a call in progress keeps the
// connection open for as long as it takes.
func TestRemoteTenantStore_IdleConnectionClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const idle = 5 * time.Minute
		pass := func(d time.Duration) {
			time.Sleep(d)
			synctest.Wait()
		}
		first, second := newScripted(&script{}), newScripted(&script{})
		r, _ := perTenant(t, map[string][]*scriptedTransport{"acme": {first, second}})
		store := r.mustResolve(t, "acme")
		get := func() {
			t.Helper()
			if _, err := store.Get(t.Context(), "k"); err != nil {
				t.Fatalf("Get: %v", err)
			}
		}
		pass(idle - time.Second)
		r.mustResolve(t, "acme")
		pass(idle - time.Second)
		get()
		pass(idle - time.Second)
		r.assertConnections(t, "used before each five minutes were over", 1, 0)

		first.script.onGet = func() { pass(3 * idle) }
		get()
		first.script.onGet = nil
		r.assertConnections(t, "a call of fifteen minutes", 1, 0)
		pass(idle - time.Second)
		r.assertConnections(t, "just under five minutes after it", 1, 0)
		pass(time.Second)
		r.assertConnections(t, "five minutes after it", 1, 1)
		assertClosed(t, first, 1)

		_, err := store.Get(t.Context(), "k")
		assertUnreachable(t, "Get after the close", err, "acme")
		r.assertConnections(t, "a call without a connection", 1, 1)
		r.mustResolve(t, "acme")
		get()
		r.assertConnections(t, "resolved again", 2, 1)
	})
}

// A certificate that is not the tenant's own takes the connection away as a
// missing one does. A source that fails does not: it has not said that the
// credential is gone.
func TestRemoteTenantStore_RefusedCredentialAndTheOpenConnection(t *testing.T) {
	first := newScripted(&script{})
	r, ca := perTenant(t, map[string][]*scriptedTransport{"acme": {first}})
	store := r.mustResolve(t, "acme")
	r.creds.fail(errors.New("the key store is away"))
	got, err := r.Resolve(t.Context(), "acme")
	assertRefused(t, got, err)
	if _, err := store.Get(t.Context(), "k"); err != nil {
		t.Errorf("Get after the source failed: %v", err)
	}
	r.assertConnections(t, "the source failed", 1, 0)

	r.creds.fail(nil)
	r.creds.set("acme", issue(t, ca, "program", "vault"))
	got, err = r.Resolve(t.Context(), "acme")
	assertRefused(t, got, err)
	assertMismatch(t, err, "acme", "vault")
	r.assertConnections(t, "the certificate of another tenant", 1, 1)
	_, err = store.Get(t.Context(), "k")
	assertUnreachable(t, "Get", err, "acme")
}

// An answer of the source that arrives after a later one was acted on is not
// acted on: the source is asked again.
func TestRemoteTenantStore_LateAnswerOfTheSourceAskedAgain(t *testing.T) {
	// late resolves acme, holds the answer it gets until between has run, and
	// returns the outcome.
	late := func(t *testing.T, r *remoteResolver, between func()) resolved {
		t.Helper()
		release := make(chan struct{})
		r.creds.onAnswer(func() { <-release })
		out := r.resolveAll(t.Context(), 1)
		synctest.Wait()
		r.creds.onAnswer(nil)
		between()
		close(release)
		return <-out
	}
	t.Run("a certificate that was withdrawn", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, _ := perTenant(t, map[string][]*scriptedTransport{"acme": {newScripted(&script{})}})
			r.mustResolve(t, "acme")
			got := late(t, r, func() {
				r.creds.set("acme", nil)
				store, err := r.Resolve(t.Context(), "acme")
				assertNoCredential(t, store, err)
			})
			assertNoCredential(t, got.store, got.err)
			r.assertConnections(t, "withdrawn", 1, 1)
		})
	})
	t.Run("none before there was one", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r, ca := perTenant(t, map[string][]*scriptedTransport{"acme": {newScripted(&script{})}})
			r.creds.set("acme", nil)
			var store kvstore.KVStore
			got := late(t, r, func() {
				r.creds.set("acme", issue(t, ca, "program", "acme"))
				store = r.mustResolve(t, "acme")
			})
			if got.err != nil || got.store != store {
				t.Errorf("Resolve = %v, %v, want the store in use", got.store, got.err)
			}
			r.assertConnections(t, "in use", 1, 0)
		})
	})
}

// dialHook runs onScope while a connection is being opened.
type dialHook struct {
	*scriptedTransport
	onScope func()
}

func (d *dialHook) WithDatabase(name string) (transport.Transport, error) {
	d.onScope()
	return d.scriptedTransport.WithDatabase(name)
}
