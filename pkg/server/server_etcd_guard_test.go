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

//go:build qrdb_etcd

package server

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterseal"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// The etcd listener guards its streams with its database: the guard closes
// when the database is sealed, and the stream then ends with the sealed
// refusal (Unavailable); when the database is dropped, with its not-found.
func TestEtcdRequestAuthorizer_GuardStream(t *testing.T) {
	cases := []struct {
		name string
		stop func(*database.Database)
		want codes.Code
	}{
		{"sealed", func(db *database.Database) { db.SetStatus(database.StatusSealed) }, codes.Unavailable},
		{"dropped", func(db *database.Database) { _ = db.Close() }, codes.NotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newEtcdScopeFixture(t, true)
			a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "app"}
			unserved, refusal, err := a.GuardStream(context.Background())
			if err != nil {
				t.Fatalf("GuardStream: %v", err)
			}
			select {
			case <-unserved:
				t.Fatal("the guard is closed while the database serves")
			default:
			}
			db, _ := f.mgr.Get("app")
			c.stop(db)
			select {
			case <-unserved:
			default:
				t.Fatal("the guard did not close when the database stopped serving")
			}
			if got := status.Code(refusal()); got != c.want {
				t.Fatalf("refusal = %v, want %v", refusal(), c.want)
			}
		})
	}
}

// A listener whose database is gone cannot guard a stream, and refuses it.
func TestEtcdRequestAuthorizer_GuardStreamUnknownDatabase(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "nosuchdb"}
	if _, _, err := a.GuardStream(context.Background()); status.Code(err) != codes.NotFound {
		t.Fatalf("GuardStream on a missing database = %v, want NotFound", err)
	}
}

// A listener guards its owner's database by the (owner, name) pair: another
// tenant holding a database of the same name neither makes the guard
// ambiguous nor ends the stream when that other database stops serving.
func TestEtcdRequestAuthorizer_GuardStreamGuardsTheOwnersDatabase(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	other, err := f.mgr.Create(database.DatabaseConfig{Name: "app", TenantID: "globex", Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create globex's app: %v", err)
	}
	a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "app"}
	unserved, _, err := a.GuardStream(context.Background())
	if err != nil {
		t.Fatalf("GuardStream with a second tenant's app: %v", err)
	}
	other.SetStatus(database.StatusSealed)
	select {
	case <-unserved:
		t.Fatal("another tenant's database of the same name ended the stream")
	default:
	}
	own, err := f.mgr.GetOwned("app", "acme")
	if err != nil {
		t.Fatalf("acme's app: %v", err)
	}
	own.SetStatus(database.StatusSealed)
	select {
	case <-unserved:
	default:
		t.Fatal("the guard did not close when the owner's database stopped serving")
	}
}

// With cluster sealing, the etcd stream guard also closes when the database's
// tenant is sealed, or the node is cut off, and the stream ends with that
// refusal; a database that stops serving still ends it with its own. The
// subscription is released when the stream ends.
func TestEtcdRequestAuthorizer_GuardStreamEndsOnClusterSeal(t *testing.T) {
	cases := []struct {
		name string
		end  func(*clusterseal.Streams, *database.Database)
		want codes.Code
	}{
		{"tenant sealed", func(s *clusterseal.Streams, _ *database.Database) {
			s.EndTenant("acme", &clusterseal.SealedError{Barrier: clusterseal.TenantBarrier("acme")})
		}, codes.Unavailable},
		{"cut off", func(s *clusterseal.Streams, _ *database.Database) {
			s.EndAll(&clusterseal.SealStateUnconfirmedError{})
		}, codes.Unavailable},
		{"database dropped", func(_ *clusterseal.Streams, db *database.Database) { _ = db.Close() }, codes.NotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newEtcdScopeFixture(t, true)
			streams := clusterseal.NewStreams()
			a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "app", streams: streams}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			unserved, refusal, err := a.GuardStream(ctx)
			if err != nil {
				t.Fatalf("GuardStream: %v", err)
			}
			db, _ := f.mgr.Get("app")
			c.end(streams, db)
			select {
			case <-unserved:
			case <-time.After(5 * time.Second):
				t.Fatal("the guard did not close")
			}
			if got := status.Code(refusal()); got != c.want {
				t.Fatalf("refusal = %v, want %v", refusal(), c.want)
			}
		})
	}
	t.Run("stream end releases the subscription", func(t *testing.T) {
		f := newEtcdScopeFixture(t, true)
		streams := clusterseal.NewStreams()
		a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "app", streams: streams}
		ctx, cancel := context.WithCancel(context.Background())
		if _, _, err := a.GuardStream(ctx); err != nil {
			t.Fatalf("GuardStream: %v", err)
		}
		if streams.Len() != 1 {
			t.Fatalf("subscriptions = %d", streams.Len())
		}
		cancel()
		require.Eventually(t, func() bool { return streams.Len() == 0 }, 5*time.Second, time.Millisecond,
			"the subscription outlived its stream")
	})
}

// TestEtcdRequestAuthorizer_GuardStreamSealLandingAsItOpens: a seal that lands
// just after the stream's open was admitted -- the node-refusal check passed,
// the seal then closes the gate and ends every stream -- must still end the
// stream. The refusal check below answers "serving" once and lands the seal as
// it returns, which is the narrowest point of the window.
func TestEtcdRequestAuthorizer_GuardStreamSealLandingAsItOpens(t *testing.T) {
	f := newEtcdScopeFixture(t, true)
	streams := clusterseal.NewStreams()
	cause := &clusterseal.SealStateUnconfirmedError{}
	var calls atomic.Int32
	refusal := func() error {
		if calls.Add(1) == 1 {
			// Admitted; the seal lands right behind the check, as the
			// monitor lands it: gate closed (later calls refuse), then End*.
			streams.EndAll(cause)
			return nil
		}
		return cause
	}
	a := &etcdRequestAuthorizer{mgr: f.mgr, owner: "acme", db: "app", streams: streams, nodeRefusal: refusal}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ended, _, err := a.GuardStream(ctx)
	if err != nil {
		return // refusing the open outright is as good as ending it
	}
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("an etcd stream opened as the seal landed outlived the seal")
	}
}

// Compaction through a database's etcd listener is the owning tenant's
// alone: mvcc:compact is ScopeSelfStrict, and the listener admits no other
// tenant -- the system tenant included, which has no cross-tenant database
// access on any surface (docs/databases). The owner's identity is admitted to
// compact and to a ScopeSelf verb; the system tenant to neither.
func TestEtcdRequestAuthorizer_CompactIsTheOwningTenantsAlone(t *testing.T) {
	f := newEtcdScopeFixture(t, false)
	roles := authtest.BuiltInRoles(t, tenantid.System, "acme")
	grant := []permission.Permission{permission.MVCCCompact, permission.KVRange}
	operator := authtest.Grant(t, roles, &auth.Identity{Subject: "root", TenantID: tenantid.System}, grant...)
	owner := authtest.Grant(t, roles, &auth.Identity{Subject: "alice", TenantID: "acme"}, grant...)

	authorize := func(id *auth.Identity, perm permission.Permission) error {
		t.Helper()
		fa := authtest.NewFixedAuthenticator(id)
		a := &etcdRequestAuthorizer{
			mw:    authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles), authmw.WithAuthenticator(fa), authmw.WithUserService(fa.Users())),
			reg:   f.srv.buildServiceRegistry(),
			mgr:   f.mgr,
			owner: "acme",
			db:    "app",
		}
		_, err := a.AuthorizeRequest(context.Background(), perm)
		return err
	}

	for _, perm := range []permission.Permission{permission.MVCCCompact, permission.KVRange} {
		if err := authorize(operator, perm); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("the system tenant's %s through acme's listener = %v, want PermissionDenied", perm, err)
		}
	}
	// The control: the owner is admitted to both, so the refusals above are
	// the tenancy rule and not a fixture that refuses everything.
	for _, perm := range []permission.Permission{permission.MVCCCompact, permission.KVRange} {
		if err := authorize(owner, perm); err != nil {
			t.Fatalf("acme's %s on its own database = %v, want admitted", perm, err)
		}
	}
}

// The tests below cover the re-entry the review of #2069 found: starting a
// listener resolves the database (GetOwned), which reconciles it with its
// catalog record, and that reconcile can notify the etcd observer --
// applyEtcdConfig itself -- on the same goroutine: when it adopts an etcd
// setting another node wrote, and when it releases a replaced incarnation
// and opens its successor. A listener start under etcdMu then waited for
// etcdMu forever.

// reentryWait bounds one applyEtcdConfig call: a re-entry deadlock never
// returns, and the test fails on the bound instead of hanging the package.
const reentryWait = 30 * time.Second

// etcdReentryNodes is two raft nodes over one catalog, acme/app created on
// node A with etcd off and opened on node B, and a started Server over node
// B.
func etcdReentryNodes(t *testing.T) (nodeA, nodeB *database.Manager, srvB *etcdPathServer) {
	t.Helper()
	dirA := t.TempDir()
	nodeA = claimingManager(t, etcdPathLogger(), dirA)
	t.Cleanup(func() { _ = nodeA.Close() })
	nodeB = database.NewManager(etcdPathLogger(), t.TempDir())
	nodeB.SetCatalog(databasetest.Catalog(dirA))
	nodeB.SetShardIDClaimer(testShardClaimer(t))
	t.Cleanup(func() { _ = nodeB.Close() })

	if _, err := nodeA.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant on node A: %v", err)
	}
	if _, err := nodeB.GetOwned("app", "acme"); err != nil {
		t.Fatalf("GetOwned on node B: %v", err)
	}
	srvB = startEtcdPathServer(t, nodeB)
	assertEtcdStopped(t, srvB, "")
	return nodeA, nodeB, srvB
}

// applyWithin runs srv.applyEtcdConfig(acme, app, cfg) and fails the test if
// it has not returned within reentryWait.
func applyWithin(t *testing.T, srv *etcdPathServer, cfg *database.EtcdConfig) error {
	t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- srv.applyEtcdConfig("acme", "app", cfg) }()
	select {
	case err := <-errc:
		return err
	case <-time.After(reentryWait):
		t.Fatalf("applyEtcdConfig did not return within %s: a notification re-entered etcdMu", reentryWait)
		return nil
	}
}

// TestEtcdListener_StartAdoptingAnotherNodesSettingDoesNotDeadlock starts a
// listener on node B while the catalog holds an etcd setting node A wrote
// and node B has not adopted: resolving the database adopts it and notifies
// on the same goroutine. The start returns, and node B serves the setting it
// now holds -- node A's, the latest -- not the one the start carried.
func TestEtcdListener_StartAdoptingAnotherNodesSettingDoesNotDeadlock(t *testing.T) {
	nodeA, _, srvB := etcdReentryNodes(t)

	latest := freeTCPAddr(t)
	if err := nodeA.UpdateEtcdForTenant(etcdPathCtx(), "app", &database.EtcdConfig{Enabled: true, ListenAddr: latest}); err != nil {
		t.Fatalf("UpdateEtcdForTenant on node A: %v", err)
	}

	stale := freeTCPAddr(t)
	if err := applyWithin(t, srvB, &database.EtcdConfig{Enabled: true, ListenAddr: stale}); err != nil {
		t.Fatalf("applyEtcdConfig on node B: %v", err)
	}
	if got := assertEtcdServing(t, srvB); got != latest {
		t.Fatalf("EtcdAddr on node B = %q, want node A's setting %q (the start carried %q)", got, latest, stale)
	}
}

// TestEtcdListener_StartReleasingAReplacedIncarnationDoesNotDeadlock starts
// a listener on node B after node A dropped acme/app and created it again
// with etcd on: resolving the database releases node B's old incarnation
// (a nil notification) and opens the new one (an enabled notification),
// both on the same goroutine. The start returns, and node B serves the new
// incarnation's setting.
func TestEtcdListener_StartReleasingAReplacedIncarnationDoesNotDeadlock(t *testing.T) {
	nodeA, _, srvB := etcdReentryNodes(t)

	ctx := etcdPathCtx()
	if err := nodeA.DropForTenant(ctx, "app"); err != nil {
		t.Fatalf("DropForTenant on node A: %v", err)
	}
	latest := freeTCPAddr(t)
	if _, err := nodeA.CreateForTenant(ctx, raftDB(&database.EtcdConfig{Enabled: true, ListenAddr: latest})); err != nil {
		t.Fatalf("CreateForTenant again on node A: %v", err)
	}

	if err := applyWithin(t, srvB, &database.EtcdConfig{Enabled: true, ListenAddr: freeTCPAddr(t)}); err != nil {
		t.Fatalf("applyEtcdConfig on node B: %v", err)
	}
	if got := assertEtcdServing(t, srvB); got != latest {
		t.Fatalf("EtcdAddr on node B = %q, want the new incarnation's %q", got, latest)
	}
}

// refusingRegistry is a registry that refuses stream opens for one database.
type refusingRegistry struct {
	service.Registry
	tenant, db string
	refusal    error
}

var _ service.StreamRefuser = (*refusingRegistry)(nil)

func (r *refusingRegistry) StreamRefusal(tenantID, db string) error {
	if tenantID == r.tenant && db == r.db {
		return r.refusal
	}
	return nil
}

// TestEtcdStreamRefusal_BindsTheDatabase proves the stream-refusal check is
// bound to the listener's owner and database when the registry can refuse,
// and absent when it cannot.
func TestEtcdStreamRefusal_BindsTheDatabase(t *testing.T) {
	boom := errors.New("database is being dropped")
	reg := &refusingRegistry{tenant: "acme", db: "app", refusal: boom}

	if check := etcdStreamRefusal(reg, "acme", "app"); check == nil || !errors.Is(check(), boom) {
		t.Fatal("the bound check did not report the registry's refusal for acme/app")
	}
	if check := etcdStreamRefusal(reg, "acme", "other"); check == nil || check() != nil {
		t.Fatal("the bound check refused a database the registry serves")
	}
	if check := etcdStreamRefusal(struct{ service.Registry }{}, "acme", "app"); check != nil {
		t.Fatal("a registry that cannot refuse streams produced a refusal check")
	}
}

// TestEtcdRequestAuthorizer_OpenRefusal proves a stream open is refused, as a
// gRPC status naming the cause, by the node gate first and then by the
// database's own stream refusal, and admitted when neither refuses.
func TestEtcdRequestAuthorizer_OpenRefusal(t *testing.T) {
	nodeErr := errors.New("node sealed")
	dbErr := errors.New("database is being dropped")
	cases := map[string]struct {
		node, stream func() error
		want         string
	}{
		"admitted":        {nil, nil, ""},
		"both pass":       {func() error { return nil }, func() error { return nil }, ""},
		"node refuses":    {func() error { return nodeErr }, func() error { return dbErr }, nodeErr.Error()},
		"stream refuses":  {nil, func() error { return dbErr }, dbErr.Error()},
		"node passes too": {func() error { return nil }, func() error { return dbErr }, dbErr.Error()},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a := &etcdRequestAuthorizer{nodeRefusal: tc.node, streamRefusal: tc.stream}
			err := a.openRefusal()
			if tc.want == "" {
				if err != nil {
					t.Fatalf("openRefusal = %v, want nil", err)
				}
				return
			}
			if status.Code(err) == codes.OK || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("openRefusal = %v, want a gRPC status naming %q", err, tc.want)
			}
		})
	}
}

// TestEtcdRequestAuthorizer_ClosedWhileReleasePending: the etcd authorizer
// composed as the server builds it (nodeRefusal = Server.nodeRefusal) on a
// node with no cluster seal refuses requests and stream opens while the
// node's probe reports (sealed, unconfirmed) -- an embedded node its restart
// release check has not admitted -- before it authenticates anyone, and
// stops refusing once the probe opens.
func TestEtcdRequestAuthorizer_ClosedWhileReleasePending(t *testing.T) {
	probe := &stateProbe{sealed: true, unconfirmed: true}
	s := &Server{opts: serverOptions{sealedWindowProbe: probe}}
	a := &etcdRequestAuthorizer{nodeRefusal: s.nodeRefusal}

	err := a.openRefusal()
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("pending node: stream open = %v, want codes.Unavailable", err)
	}
	// AuthorizeRequest refuses before it reaches the (absent) auth middleware.
	if _, err := a.AuthorizeRequest(context.Background(), permission.Permission("kv:get")); status.Code(err) != codes.Unavailable {
		t.Fatalf("pending node: request = %v, want codes.Unavailable", err)
	}

	probe.sealed, probe.unconfirmed = false, false
	if err := a.openRefusal(); err != nil {
		t.Fatalf("admitted node: stream open = %v, want nil", err)
	}
}

// The tests below cover go-qrdb#2015 on the paths the review of #2069 named:
// REST PATCH /v1/databases/{name}/etcd on a started Server, which used to
// call the orchestrator directly and now reaches it through the manager's
// EtcdObserver, and a notification that races Server.Stop.

// startEtcdRESTServer is startEtcdPathServer with REST on, serving the
// database service over mgr that every transport calls.
func startEtcdRESTServer(t *testing.T, mgr *database.Manager) *etcdPathServer {
	t.Helper()
	return startEtcdPathServerWith(t, testConfig(t, true, false), mgr,
		WithDatabaseService(service.NewDatabaseService(mgr)))
}

// patchEtcd sends REST PATCH /v1/databases/app/etcd with body to srv as
// acme, and returns the response status.
func patchEtcd(t *testing.T, srv *etcdPathServer, body string) int {
	t.Helper()
	tlsCfg := srv.clientTLS.Clone()
	hc := &http.Client{Timeout: 30 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsCfg}}
	t.Cleanup(hc.CloseIdleConnections)
	req, err := http.NewRequest(http.MethodPatch, "https://"+srv.RESTAddr()+"/v1/databases/app/etcd", strings.NewReader(body))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := hc.Do(req)
	if err != nil {
		t.Fatalf("PATCH etcd: %v", err)
	}
	msg, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	t.Logf("PATCH %s: %d %s", body, resp.StatusCode, msg)
	return resp.StatusCode
}

// TestEtcdListener_RESTPatchEnablesAndDisables replaces the handler tests
// that checked the REST server's own etcd callback: the PATCH now reaches
// the listener through the manager, so it is checked on a started Server.
func TestEtcdListener_RESTPatchEnablesAndDisables(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdRESTServer(t, mgr)
	if srv.RESTAddr() == "" {
		t.Fatal("REST not running")
	}
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	assertEtcdStopped(t, srv, "")

	if code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"127.0.0.1:0"}`); code != http.StatusOK {
		t.Fatalf("PATCH enable = %d, want 200", code)
	}
	addr := assertEtcdServing(t, srv)

	if code := patchEtcd(t, srv, `{"enabled":false}`); code != http.StatusOK {
		t.Fatalf("PATCH disable = %d, want 200", code)
	}
	assertEtcdStopped(t, srv, addr)
}

// TestEtcdListener_RESTPatchListenerFailureIsAnError proves a listener that
// cannot start -- its address is taken -- reaches the REST caller as an
// error status, not a 200 for a setting the node does not serve.
func TestEtcdListener_RESTPatchListenerFailureIsAnError(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdRESTServer(t, mgr)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = taken.Close() })

	code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"`+taken.Addr().String()+`"}`)
	if code < http.StatusBadRequest {
		t.Fatalf("PATCH enable on a taken port = %d, want an error status", code)
	}
	assertEtcdStopped(t, srv, "")

	// The same PATCH on a free address succeeds, so the error above was the
	// listener's and not the route's.
	if code := patchEtcd(t, srv, `{"enabled":true,"listenAddr":"127.0.0.1:0"}`); code != http.StatusOK {
		t.Fatalf("PATCH enable on a free port = %d, want 200", code)
	}
	assertEtcdServing(t, srv)
}

// TestEtcdListener_NotificationRacingStopLeavesNoListener holds a
// notification after the manager handed it to the server's observer and
// before the observer applies it, stops the server meanwhile, and then lets
// the notification go on: the stopped server must not start a listener, and
// the address must stay free.
func TestEtcdListener_NotificationRacingStopLeavesNoListener(t *testing.T) {
	mgr := newEtcdPathManager(t)
	srv := startEtcdPathServer(t, mgr)
	if _, err := mgr.CreateForTenant(etcdPathCtx(), raftDB(nil)); err != nil {
		t.Fatalf("CreateForTenant: %v", err)
	}

	// The barrier sits where notifyEtcd has loaded the observer and not yet
	// called it: the server's own observer, applyEtcdConfig, runs after it.
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	mgr.SetEtcdObserver(func(tenantID, name string, cfg *database.EtcdConfig) error {
		once.Do(func() { close(entered) })
		<-release
		return srv.applyEtcdConfig(tenantID, name, cfg)
	})

	addr := freeTCPAddr(t)
	errc := make(chan error, 1)
	go func() {
		errc <- mgr.UpdateEtcdForTenant(etcdPathCtx(), "app", &database.EtcdConfig{Enabled: true, ListenAddr: addr})
	}()
	<-entered
	srv.Stop()
	close(release)
	if err := <-errc; !errors.Is(err, errEtcdServerStopped) {
		t.Fatalf("UpdateEtcdForTenant racing Stop = %v, want %v", err, errEtcdServerStopped)
	}

	assertEtcdStopped(t, srv, addr)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatalf("listen on %s after Stop: %v (a listener kept the port)", addr, err)
	}
	_ = l.Close()
}

// TestEtcdRequestAuthorizer_SystemTenantIsRefused: a database's etcd
// listener serves its owning tenant and no one else. A system-tenant
// identity -- Admin, Security Officer or a read-only Auditor -- is refused
// exactly as another tenant's is: there is no cross-tenant database access.
func TestEtcdRequestAuthorizer_SystemTenantIsRefused(t *testing.T) {
	f := newEtcdScopeFixture(t, false)
	callers := map[string]*auth.Identity{
		"system admin":   authtest.AdminIdentity(tenantid.System, "root"),
		"system so":      authtest.SOIdentity(tenantid.System, "so"),
		"system auditor": {Subject: "ro", TenantID: tenantid.System, Roles: []string{role.SystemRoleID(tenantid.System, role.RoleNameAuditor)}},
		"globex admin":   authtest.AdminIdentity("globex", "g"),
	}
	for name, id := range callers {
		mw := authmw.New(allowAll{}, authmw.WithRoleResolver(authtest.BuiltInRoles(t)), authmw.WithAuthenticator(authtest.NewFixedAuthenticator(id)))
		a := &etcdRequestAuthorizer{mw: mw, mgr: f.mgr, owner: "acme", db: "app"}
		if _, err := a.AuthorizeRequest(context.Background(), permission.KVGet); status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s on acme's etcd listener = %v, want PermissionDenied", name, err)
		}
	}
}

// sharedTxn is a transaction service over a sharedMVCC's raw keys, the way
// the system shard's is: it applies whatever keys it is handed, so what an
// etcd Txn can reach is decided by the namespace the listener wraps it in.
// It records every key and range bound it receives.
type sharedTxn struct {
	service.TransactionServicer
	m    *sharedMVCC
	mu   sync.Mutex
	seen []string
}

func (s *sharedTxn) note(keys ...[]byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		if len(k) > 0 {
			s.seen = append(s.seen, string(k))
		}
	}
}

func (s *sharedTxn) Execute(_ context.Context, compares []service.Compare, success, _ []service.Op) (*service.TransactionResponse, error) {
	for _, c := range compares {
		s.note(c.Key, c.RangeEnd)
	}
	// The store holds no lease: like the engine, it refuses a put of the
	// branch that runs naming one (the namespaced wrapper's sentinel for a
	// lease the database does not own) before applying anything.
	for _, op := range success {
		if op.Type == service.OpPut && op.LeaseID != 0 {
			s.note(op.Key)
			return nil, &service.LeaseNotFoundError{LeaseID: op.LeaseID}
		}
	}
	s.m.mu.Lock()
	defer s.m.mu.Unlock()
	// An etcd Txn's entry is in the extended format, whose deletes answer
	// the keys they removed in Deleted (DeletedCounted), as the engine's do.
	out := &service.TransactionResponse{Succeeded: true, DeletedCounted: true}
	for _, op := range success {
		s.note(op.Key, op.RangeEnd)
		var r service.OpResponse
		switch op.Type {
		case service.OpPut:
			s.m.put(string(op.Key), op.Value)
		case service.OpGet:
			if v, ok := s.m.data[string(op.Key)]; ok {
				r.Kvs = []*service.KeyValue{{Key: append([]byte(nil), op.Key...), Value: v}}
				r.Count = 1
			}
		case service.OpRange, service.OpDelete:
			keys := make([]string, 0, len(s.m.data))
			for k := range s.m.data {
				if inRange([]byte(k), op.Key, op.RangeEnd) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			for _, k := range keys {
				if op.Type == service.OpDelete {
					delete(s.m.data, k)
					r.Deleted++
					continue
				}
				r.Kvs = append(r.Kvs, &service.KeyValue{Key: []byte(k), Value: s.m.data[k]})
			}
			r.Count = int64(len(r.Kvs))
		}
		out.Responses = append(out.Responses, r)
	}
	out.Revision = s.m.rev
	return out, nil
}

// TestEtcdListener_TxnScopedToItsDatabase: the etcd Txn runs through the
// listener's transaction service, which must be confined to its database's
// keyspace exactly as its MVCC service is. A Txn on acme/app's listener that
// compares, writes, reads every key and deletes every key reaches acme/app's
// keys only: other databases', other tenants' and the system's keys are
// neither read nor deleted, and every key the shared store is handed lies
// inside "acme/app/".
func TestEtcdListener_TxnScopedToItsDatabase(t *testing.T) {
	shared := newSharedMVCC()
	tx := &sharedTxn{m: shared}
	reg := NewDatabaseServiceRegistry("default")
	reg.Register("default", &DatabaseServices{Name: "default", KV: shared, MVCC: shared, Transaction: tx})
	f := newEtcdScopeFixture(t, true, WithDatabaseServiceRegistry(reg))
	for _, k := range []string{"acme/app/visible", "acme/other/hidden", "globex/app/hidden", "system/system/hidden", "__sys:roles/hidden"} {
		shared.put(k, []byte("v"))
	}

	etcdSrv, err := startEtcd(f.srv, "acme", "app", &database.EtcdConfig{Enabled: true, ListenAddr: "127.0.0.1:0"})
	if err != nil {
		t.Fatalf("startEtcd: %v", err)
	}
	t.Cleanup(func() { stopEtcd(etcdSrv) })
	kv := f.kv(t, etcdSrv.Addr(), f.clientTLS)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	all := []byte{0}
	resp, err := kv.Txn(ctx, &pb.TxnRequest{
		Compare: []*pb.Compare{{Key: []byte("visible"), Target: pb.Compare_VERSION, Result: pb.Compare_GREATER,
			TargetUnion: &pb.Compare_Version{Version: 0}}},
		Success: []*pb.RequestOp{
			{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("written"), Value: []byte("x")}}},
			{Request: &pb.RequestOp_RequestRange{RequestRange: &pb.RangeRequest{Key: all, RangeEnd: all}}},
		},
	})
	if err != nil {
		t.Fatalf("Txn: %v", err)
	}
	// A branch may not put a key its own delete covers (etcd's duplicate
	// key rule), so the all-keys delete is a second Txn.
	del, err := kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestDeleteRange{RequestDeleteRange: &pb.DeleteRangeRequest{Key: all, RangeEnd: all, PrevKv: true}}},
	}})
	if err != nil {
		t.Fatalf("delete Txn: %v", err)
	}
	resp.Responses = append(resp.Responses, del.Responses...)

	var read []string
	for _, kv := range resp.Responses[1].GetResponseRange().Kvs {
		read = append(read, string(kv.Key))
	}
	if strings.Join(read, ",") != "visible,written" {
		t.Errorf("Txn all-keys range read %q, want exactly [visible written]", read)
	}
	if got := resp.Responses[2].GetResponseDeleteRange().Deleted; got != 2 {
		t.Errorf("Txn all-keys delete removed %d keys, want 2 (acme/app's only)", got)
	}

	shared.mu.Lock()
	left := make([]string, 0, len(shared.data))
	for k := range shared.data {
		left = append(left, k)
	}
	shared.mu.Unlock()
	sort.Strings(left)
	if want := "__sys:roles/hidden,acme/other/hidden,globex/app/hidden,system/system/hidden"; strings.Join(left, ",") != want {
		t.Errorf("after the Txn the shared store holds %q, want %q", left, want)
	}

	// A put may attach only a lease acme/app owns: this database has no
	// lease service, so it owns none, and a lease another database holds on
	// the shared shard never reaches the store: the put runs, so the store's
	// refusal of the sentinel in its place answers as that lease's.
	_, err = kv.Txn(ctx, &pb.TxnRequest{Success: []*pb.RequestOp{
		{Request: &pb.RequestOp_RequestPut{RequestPut: &pb.PutRequest{Key: []byte("leased"), Value: []byte("x"), Lease: 7}}},
	}})
	if err == nil || !strings.Contains(err.Error(), "lease not found") || strings.Contains(err.Error(), "-1") {
		t.Errorf("Txn put with a foreign lease: err = %v, want lease not found", err)
	}
	shared.mu.Lock()
	_, leased := shared.data["acme/app/leased"]
	shared.mu.Unlock()
	if leased {
		t.Error("a Txn put with a foreign lease was stored")
	}

	tx.mu.Lock()
	defer tx.mu.Unlock()
	if len(tx.seen) == 0 {
		t.Fatal("the Txn never reached the transaction service")
	}
	for _, k := range tx.seen {
		if !strings.HasPrefix(k, "acme/app/") && !strings.HasPrefix(k, "acme/app0") {
			t.Errorf("the transaction service was handed %q, outside acme/app's keyspace", k)
		}
	}
}
