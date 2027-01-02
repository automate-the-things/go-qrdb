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

package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	quicserver "github.com/jeremyhahn/go-qrdb/pkg/api/quic"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
	"github.com/jeremyhahn/go-qrdb/pkg/volume/volumetest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// startRoundTripServer starts the real QUIC API server with opts over a
// loopback listener and returns a transport connected to it.
func startRoundTripServer(t *testing.T, opts ...quicserver.ServerOption) *Transport {
	t.Helper()
	serverCfg, clientCfg := e2eTLS(t)
	return startRoundTripServerTLS(t, serverCfg, clientCfg, opts...)
}

// startRoundTripServerTLS is startRoundTripServer over the given server and
// client TLS configurations.
func startRoundTripServerTLS(t *testing.T, serverCfg, clientCfg *tls.Config, opts ...quicserver.ServerOption) *Transport {
	t.Helper()
	return startRoundTripServerAdmin(t, roundTripAdmin{}, serverCfg, clientCfg, opts...)
}

// startRoundTripServerAdmin is startRoundTripServerTLS with admin as the
// server's admin service.
func startRoundTripServerAdmin(t *testing.T, admin service.AdminServicer, serverCfg, clientCfg *tls.Config, opts ...quicserver.ServerOption) *Transport {
	t.Helper()
	opts = append([]quicserver.ServerOption{quicserver.WithTLS(serverCfg)}, opts...)
	srv := quicserver.NewServer(nil, admin, "127.0.0.1:0", opts...)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)

	tr, err := New(transport.WithAddress(srv.Addr()), transport.WithTLSConfig(clientCfg), transport.WithTimeout(5*time.Second))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := tr.Connect(ctx); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// requireQUICRequestError fails t unless err is a *transport.RequestError for
// method.
func requireQUICRequestError(t *testing.T, err error, method string) {
	t.Helper()
	var re *transport.RequestError
	if !errors.As(err, &re) || re.Method != method {
		t.Fatalf("%s: err = %v, want *transport.RequestError for %s", method, err, method)
	}
}

// fakeSQLSvc is a service.SQLServicer that records what it was asked to run
// and answers with a fixed result set or error.
type fakeSQLSvc struct {
	result *service.SQLQueryResult
	err    error

	// mu guards what follows: the QUIC server calls the double on a handler
	// goroutine while the test reads it.
	mu                    sync.Mutex
	gotDatabase, gotQuery string
}

var _ service.SQLServicer = (*fakeSQLSvc)(nil)

func (f *fakeSQLSvc) Execute(_ context.Context, database, query string) (*service.SQLQueryResult, error) {
	f.mu.Lock()
	f.gotDatabase, f.gotQuery = database, query
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return f.result, nil
}

// received returns the database and query the server passed to Execute.
func (f *fakeSQLSvc) received() (database, query string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotDatabase, f.gotQuery
}

// fakeInvitationSvc is a service.InvitationServicer that records each request
// and answers with a fixed invitation, enrolment or error.
type fakeInvitationSvc struct {
	invitation *service.Invitation
	enrolled   *service.EnrolledCertificate

	// mu guards what follows: the QUIC server calls the double on a handler
	// goroutine while the test reads and sets it.
	mu        sync.Mutex
	err       error
	gotInvite *service.InviteUserRequest
	gotRedeem *service.RedeemInvitationRequest
}

// received returns the last invite and redeem requests the double saw.
func (f *fakeInvitationSvc) received() (*service.InviteUserRequest, *service.RedeemInvitationRequest) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotInvite, f.gotRedeem
}

// fail makes every later call refuse with err.
func (f *fakeInvitationSvc) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

var _ service.InvitationServicer = (*fakeInvitationSvc)(nil)

func (f *fakeInvitationSvc) InviteUser(_ context.Context, req *service.InviteUserRequest) (*service.Invitation, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotInvite = req
	if f.err != nil {
		return nil, f.err
	}
	return f.invitation, nil
}

func (f *fakeInvitationSvc) RedeemInvitation(_ context.Context, req *service.RedeemInvitationRequest) (*service.EnrolledCertificate, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gotRedeem = req
	if f.err != nil {
		return nil, f.err
	}
	return f.enrolled, nil
}

// scaleDatabaseSvc answers ScaleForTenant; every other DatabaseServicer
// method is the nil embedded interface and panics if reached.
type scaleDatabaseSvc struct {
	service.DatabaseServicer
	err error
}

func (s scaleDatabaseSvc) ScaleForTenant(_ context.Context, name string, replicas int) (*database.DatabaseInfo, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &database.DatabaseInfo{Name: name, Replicas: replicas}, nil
}

// importSessionSvc keeps chunked-import sessions in memory; every other
// BatchServicer method is the nil embedded interface.
type importSessionSvc struct {
	service.BatchServicer

	mu       sync.Mutex
	sessions map[string]bool
	next     int
}

func (s *importSessionSvc) ImportBegin(context.Context, service.ImportOptions) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions == nil {
		s.sessions = make(map[string]bool)
	}
	s.next++
	id := strconv.Itoa(s.next)
	s.sessions[id] = true
	return id, nil
}

func (s *importSessionSvc) ImportAbort(_ context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.sessions[id] {
		return &service.ImportSessionNotFoundError{SessionID: id}
	}
	delete(s.sessions, id)
	return nil
}

func (s *importSessionSvc) live(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sessions[id]
}

func TestQUICRoundTrip_SQLQuery(t *testing.T) {
	svc := &fakeSQLSvc{result: &service.SQLQueryResult{
		Columns:  []string{"id", "name"},
		Rows:     []map[string]any{{"id": "1", "name": "ada"}, {"id": "2", "name": "bob"}},
		RowCount: 2,
		Duration: "1ms",
	}}
	tr := startRoundTripServer(t, quicserver.WithSQLService(svc))

	if tr.SQLClient() != transport.SQLClient(tr) {
		t.Fatal("SQLClient does not return the transport itself")
	}
	res, err := tr.Query(context.Background(), "app", "SELECT id, name FROM users")
	if err != nil {
		t.Fatalf("Query: %v", err)
	}
	if db, q := svc.received(); db != "app" || q != "SELECT id, name FROM users" {
		t.Fatalf("server ran %q on %q", q, db)
	}
	if len(res.Columns) != 2 || res.Columns[1] != "name" || res.RowCount != 2 || res.Duration != "1ms" {
		t.Fatalf("result = %+v", res)
	}
	if len(res.Rows) != 2 || res.Rows[0]["name"] != "ada" || res.Rows[1]["id"] != "2" {
		t.Fatalf("Rows = %v", res.Rows)
	}
}

func TestQUICRoundTrip_SQLQuery_Errors(t *testing.T) {
	svc := &fakeSQLSvc{err: &service.SQLExecutionError{Err: errors.New("syntax error")}}
	tr := startRoundTripServer(t, quicserver.WithSQLService(svc))
	ctx := context.Background()

	if _, err := tr.Query(ctx, "app", "SELEC"); err == nil {
		t.Fatal("Query: an engine failure returned no error")
	}
	if _, err := tr.Query(ctx, "app", ""); err == nil {
		t.Fatal("Query: an empty query returned no error")
	}
	if _, q := svc.received(); q != "SELEC" {
		t.Fatalf("an empty query reached the service: %q", q)
	}
	if _, err := startRoundTripServer(t).Query(ctx, "app", "SELECT 1"); err == nil {
		t.Fatal("Query: a server without SQL returned no error")
	}
}

func TestQUICRoundTrip_Invitations(t *testing.T) {
	expires := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	notAfter := expires.AddDate(1, 0, 0)
	svc := &fakeInvitationSvc{
		invitation: &service.Invitation{ID: 7, Token: "tok", ExpiresAt: expires, UserID: 42, Username: "ada",
			TenantID: "acme", Created: true, KeyPinFingerprint: "pin"},
		enrolled: &service.EnrolledCertificate{UserID: 42, Username: "ada", TenantID: "acme",
			CertPEM: []byte("CERT"), Serial: "01", Thumbprint: "thumb", NotAfter: notAfter},
	}
	tr := startRoundTripServer(t, quicserver.WithInvitations(svc))
	ctx := context.Background()

	inv, err := tr.InviteUser(ctx, &transport.InviteUserRequest{
		Username: "ada", Email: "ada@example.com", Name: "Ada", KeyPinFingerprint: "pin",
	})
	if err != nil {
		t.Fatalf("InviteUser: %v", err)
	}
	if g, _ := svc.received(); g == nil || g.Username != "ada" || g.Email != "ada@example.com" || g.Name != "Ada" ||
		g.KeyPinFingerprint != "pin" {
		t.Fatalf("server received %+v", g)
	}
	if inv.ID != 7 || inv.Token != "tok" || inv.UserID != 42 || inv.Username != "ada" || inv.TenantID != "acme" ||
		!inv.Created || inv.KeyPinFingerprint != "pin" || !inv.ExpiresAt.Equal(expires) {
		t.Fatalf("InviteUser = %+v", inv)
	}

	cert, err := tr.RedeemInvitation(ctx, &transport.RedeemInvitationRequest{
		TenantID: "acme", Token: "tok", CSRPEM: "CSR", CertPEM: "OWN", ChainPEM: "CHAIN",
	})
	if err != nil {
		t.Fatalf("RedeemInvitation: %v", err)
	}
	if _, g := svc.received(); g == nil || g.TenantID != "acme" || g.Token != "tok" || string(g.CSRPEM) != "CSR" ||
		string(g.CertPEM) != "OWN" || string(g.ChainPEM) != "CHAIN" {
		t.Fatalf("server received %+v", g)
	}
	if cert.UserID != 42 || cert.Username != "ada" || cert.CertPEM != "CERT" || cert.Serial != "01" ||
		cert.Thumbprint != "thumb" || !cert.NotAfter.Equal(notAfter) {
		t.Fatalf("RedeemInvitation = %+v", cert)
	}

	svc.fail(&service.InvitationInvalidError{})
	requireQUICRequestError(t, func() error {
		_, err := tr.InviteUser(ctx, &transport.InviteUserRequest{Username: "ada"})
		return err
	}(), "user.Invite")
	requireQUICRequestError(t, func() error {
		_, err := tr.RedeemInvitation(ctx, &transport.RedeemInvitationRequest{TenantID: "acme", Token: "bad"})
		return err
	}(), "invitation.Redeem")
}

func TestQUICRoundTrip_ScaleDatabase(t *testing.T) {
	tr := startRoundTripServer(t, quicserver.WithDatabaseService(scaleDatabaseSvc{}))
	info, err := tr.ScaleDatabase(context.Background(), transport.ScaleDatabaseRequest{Name: "db1", TargetReplicas: 5})
	if err != nil {
		t.Fatalf("ScaleDatabase: %v", err)
	}
	if info.Name != "db1" || info.Replicas != 5 {
		t.Fatalf("ScaleDatabase = %+v", info)
	}

	refusing := startRoundTripServer(t, quicserver.WithDatabaseService(scaleDatabaseSvc{err: errors.New("scale refused")}))
	if _, err := refusing.ScaleDatabase(context.Background(), transport.ScaleDatabaseRequest{Name: "db1", TargetReplicas: 3}); err == nil {
		t.Fatal("ScaleDatabase: a refusal returned no error")
	}
}

func TestQUICRoundTrip_ImportAbort(t *testing.T) {
	svc := &importSessionSvc{}
	tr := startRoundTripServer(t, quicserver.WithBatch(svc))
	ctx := context.Background()

	id, err := tr.ImportBegin(ctx, transport.ImportOptions{Format: "jsonl", Filename: "data.jsonl"})
	if err != nil {
		t.Fatalf("ImportBegin: %v", err)
	}
	if err := tr.ImportAbort(ctx, id); err != nil {
		t.Fatalf("ImportAbort: %v", err)
	}
	if svc.live(id) {
		t.Fatalf("session %q survived ImportAbort", id)
	}
	if err := tr.ImportAbort(ctx, id); err == nil {
		t.Fatal("ImportAbort: aborting an aborted session returned no error")
	}
}

func TestQUICRoundTrip_VolumePools(t *testing.T) {
	created := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	reported := created.Add(2 * time.Hour)
	// poolCalls is what the volume service saw. The QUIC server calls it on a
	// handler goroutine, so the test reads it through seen.
	type poolCalls struct {
		create                  volume.CreatePoolRequest
		update                  volume.UpdatePoolRequest
		updateName, tenantsPage string
		deleted                 string
	}
	var (
		mu  sync.Mutex
		rec poolCalls
	)
	seen := func() poolCalls {
		mu.Lock()
		defer mu.Unlock()
		return rec
	}
	svc := &volumetest.Service{T: t,
		ListPoolsFn: func(context.Context) ([]volume.PoolView, error) {
			return []volume.PoolView{{
				Pool:        volume.Pool{Name: "fast", Provider: "dir", CapacityBytes: 100, Overcommit: 1.5, CreatedAt: created},
				UsedBytes:   7,
				TenantCount: 2,
				NodeCounts:  volume.NodeHealthCounts{Ready: 3, Unmapped: 2},
			}}, nil
		},
		GetPoolFn: func(_ context.Context, name string) (*volume.PoolDetail, error) {
			if name != "fast" {
				return nil, &volume.PoolNotFoundError{Pool: name}
			}
			return &volume.PoolDetail{
				PoolView:    volume.PoolView{Pool: volume.Pool{Name: "fast", Provider: "dir"}},
				NodeReports: []volume.NodeReportRow{{NodeID: "n1", State: "ready", SizeBytes: 50, ReportedAt: reported}},
			}, nil
		},
		CreatePoolFn: func(_ context.Context, req volume.CreatePoolRequest) (*volume.Pool, error) {
			mu.Lock()
			rec.create = req
			mu.Unlock()
			return &volume.Pool{Name: req.Name, Provider: req.Provider, CapacityBytes: req.CapacityBytes}, nil
		},
		UpdatePoolFn: func(_ context.Context, name string, req volume.UpdatePoolRequest) (*volume.Pool, error) {
			mu.Lock()
			rec.updateName, rec.update = name, req
			mu.Unlock()
			return &volume.Pool{Name: name, Provider: "dir", CapacityBytes: 200}, nil
		},
		DeletePoolFn: func(_ context.Context, name string) error {
			mu.Lock()
			rec.deleted = name
			mu.Unlock()
			return nil
		},
		ListAssignmentsFn: func(_ context.Context, pool, pageToken string, pageSize int) (*volume.AssignmentPage, error) {
			mu.Lock()
			rec.tenantsPage = pool + "|" + pageToken + "|" + strconv.Itoa(pageSize)
			mu.Unlock()
			return &volume.AssignmentPage{
				Assignments:   []volume.Assignment{{TenantID: "acme", ReservedBytes: 5}, {TenantID: "globex", ReservedBytes: 6}},
				NextPageToken: "next",
			}, nil
		},
	}
	tr := startRoundTripServer(t, quicserver.WithVolumeService(svc))
	ctx := context.Background()

	pools, err := tr.ListPools(ctx)
	if err != nil {
		t.Fatalf("ListPools: %v", err)
	}
	if len(pools) != 1 || pools[0].Name != "fast" || pools[0].CapacityBytes != 100 || pools[0].Overcommit != 1.5 ||
		pools[0].UsedBytes != 7 || pools[0].TenantCount != 2 || !pools[0].CreatedAt.Equal(created) ||
		pools[0].Nodes != (transport.VolumePoolNodeCounts{Ready: 3, Unmapped: 2}) {
		t.Fatalf("ListPools = %+v", pools)
	}

	detail, err := tr.GetPool(ctx, "fast")
	if err != nil {
		t.Fatalf("GetPool: %v", err)
	}
	if detail.Name != "fast" || len(detail.NodeReports) != 1 || detail.NodeReports[0].NodeID != "n1" ||
		detail.NodeReports[0].SizeBytes != 50 || !detail.NodeReports[0].ReportedAt.Equal(reported) {
		t.Fatalf("GetPool = %+v", detail)
	}
	if _, err := tr.GetPool(ctx, "gone"); err == nil {
		t.Fatal("GetPool(gone): no error")
	}

	p, err := tr.CreatePool(ctx, &transport.CreateVolumePoolRequest{Name: "slow", Provider: "dir", CapacityBytes: 10})
	if err != nil {
		t.Fatalf("CreatePool: %v", err)
	}
	if got := seen().create; got.Name != "slow" || got.Provider != "dir" || got.CapacityBytes != 10 || p.Name != "slow" {
		t.Fatalf("CreatePool: server got %+v, returned %+v", got, p)
	}

	capacity := int64(200)
	p, err = tr.UpdatePool(ctx, &transport.UpdateVolumePoolRequest{Name: "slow", CapacityBytes: &capacity})
	if err != nil {
		t.Fatalf("UpdatePool: %v", err)
	}
	if got := seen(); got.updateName != "slow" || got.update.CapacityBytes == nil || *got.update.CapacityBytes != 200 || p.CapacityBytes != 200 {
		t.Fatalf("UpdatePool: server got %+v, returned %+v", got.update, p)
	}

	tenants, err := tr.ListPoolTenants(ctx, &transport.ListVolumePoolTenantsRequest{Pool: "slow", PageToken: "p1", PageSize: 2})
	if err != nil {
		t.Fatalf("ListPoolTenants: %v", err)
	}
	if got := seen().tenantsPage; got != "slow|p1|2" || tenants.NextPageToken != "next" || len(tenants.Tenants) != 2 ||
		tenants.Tenants[0] != (transport.VolumePoolTenant{TenantID: "acme", ReservedBytes: 5}) ||
		tenants.Tenants[1].TenantID != "globex" {
		t.Fatalf("ListPoolTenants: server got %q, returned %+v", got, tenants)
	}
	if _, err := tr.ListPoolTenants(ctx, nil); err != nil || seen().tenantsPage != "||0" {
		t.Fatalf("ListPoolTenants(nil): err = %v, server got %q", err, seen().tenantsPage)
	}
	if err := tr.DeletePool(ctx, "slow"); err != nil || seen().deleted != "slow" {
		t.Fatalf("DeletePool: err = %v, deleted %q", err, seen().deleted)
	}
}

// TestQUICRoundTrip_VolumePools_MoveVerbs: MoveTenant, GetMove and CancelMove
// carry the tenant (and target pool) to the volume service, decode the move
// it answers, and surface its not-found naming the tenant.
func TestQUICRoundTrip_VolumePools_MoveVerbs(t *testing.T) {
	admitted := time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC)
	move := func(id, state string) *volume.Move {
		return &volume.Move{TenantID: id, FromPool: "default", ToPool: "fast", State: state,
			NodesCopied: []string{"n0"}, NodesPending: []string{"n1"}, StepNode: "n1", StepAttempts: 1,
			ReservedBytes: 64, TenantRecorded: true, AdmittedAt: admitted}
	}
	got := make(chan string, 8)
	svc := &volumetest.Service{T: t,
		MoveTenantFn: func(_ context.Context, req volume.MoveTenantRequest) (*volume.Move, error) {
			if req.AllowUnencryptedDestination {
				got <- "MoveTenant " + req.TenantID + "->" + req.ToPool + " allow_unencrypted_destination"
				m := move(req.TenantID, "copying")
				m.EncryptionDropped = true
				return m, nil
			}
			got <- "MoveTenant " + req.TenantID + "->" + req.ToPool
			return move(req.TenantID, "copying"), nil
		},
		GetMoveFn: func(_ context.Context, id string) (*volume.Move, error) {
			got <- "GetMove " + id
			if id != "acme" {
				return nil, &volume.MoveNotFoundError{TenantID: id}
			}
			return move(id, "copying"), nil
		},
		CancelMoveFn: func(_ context.Context, id string) (*volume.Move, error) {
			got <- "CancelMove " + id
			if id != "acme" {
				return nil, &volume.MoveNotFoundError{TenantID: id}
			}
			return move(id, "aborting"), nil
		},
	}
	tr := startRoundTripServer(t, quicserver.WithVolumeService(svc))
	ctx := context.Background()

	check := func(method string, m *transport.VolumePoolMove, err error, wantReq, state string) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		if r := <-got; r != wantReq {
			t.Fatalf("%s: server got %q, want %q", method, r, wantReq)
		}
		if m.TenantID != "acme" || m.FromPool != "default" || m.ToPool != "fast" || m.State != state ||
			len(m.NodesCopied) != 1 || m.NodesCopied[0] != "n0" || len(m.NodesPending) != 1 || m.NodesPending[0] != "n1" ||
			m.StepNode != "n1" || m.StepAttempts != 1 || m.ReservedBytes != 64 || !m.TenantRecorded ||
			!m.AdmittedAt.Equal(admitted) {
			t.Fatalf("%s decoded move = %+v", method, m)
		}
	}
	m, err := tr.MoveTenant(ctx, &transport.MoveVolumePoolTenantRequest{TenantID: "acme", ToPool: "fast"})
	check("MoveTenant", m, err, "MoveTenant acme->fast", "copying")
	if m.EncryptionDropped {
		t.Fatalf("MoveTenant without the flag decoded encryptionDropped: %+v", m)
	}
	m, err = tr.MoveTenant(ctx, &transport.MoveVolumePoolTenantRequest{
		TenantID: "acme", ToPool: "fast", AllowUnencryptedDestination: true,
	})
	check("MoveTenant allow", m, err, "MoveTenant acme->fast allow_unencrypted_destination", "copying")
	if !m.EncryptionDropped {
		t.Fatalf("MoveTenant with the flag: encryptionDropped not decoded: %+v", m)
	}
	m, err = tr.GetMove(ctx, "acme")
	check("GetMove", m, err, "GetMove acme", "copying")
	m, err = tr.CancelMove(ctx, "acme")
	check("CancelMove", m, err, "CancelMove acme", "aborting")

	if _, err := tr.MoveTenant(ctx, nil); err == nil {
		t.Fatal("MoveTenant(nil): want an error")
	}
	for method, call := range map[string]func(context.Context, string) (*transport.VolumePoolMove, error){
		"GetMove": tr.GetMove, "CancelMove": tr.CancelMove,
	} {
		m, err := call(ctx, "nobody")
		if err == nil || m != nil || !strings.Contains(err.Error(), "nobody") {
			t.Fatalf("%s(nobody) = %+v, %v; want a not-found error naming the tenant", method, m, err)
		}
		if r := <-got; r != method+" nobody" {
			t.Fatalf("%s(nobody): server got %q", method, r)
		}
	}
}

func TestQUICRoundTrip_VolumePools_Unconfigured(t *testing.T) {
	tr := startRoundTripServer(t)
	ctx := context.Background()
	calls := map[string]func() error{
		"ListPools":  func() error { _, err := tr.ListPools(ctx); return err },
		"GetPool":    func() error { _, err := tr.GetPool(ctx, "fast"); return err },
		"CreatePool": func() error { _, err := tr.CreatePool(ctx, &transport.CreateVolumePoolRequest{Name: "x"}); return err },
		"UpdatePool": func() error { _, err := tr.UpdatePool(ctx, &transport.UpdateVolumePoolRequest{Name: "x"}); return err },
		"DeletePool": func() error { return tr.DeletePool(ctx, "x") },
		"ListPoolTenants": func() error {
			_, err := tr.ListPoolTenants(ctx, &transport.ListVolumePoolTenantsRequest{Pool: "x"})
			return err
		},
	}
	for name, call := range calls {
		if err := call(); err == nil {
			t.Errorf("%s: a server without the volume service returned no error", name)
		}
	}
}

// TestQUICRoundTrip_ClosedTransport_Services proves each method refuses with
// *transport.ClosedError once the transport is closed, without a round trip.
func TestQUICRoundTrip_ClosedTransport_Services(t *testing.T) {
	tr := startRoundTripServer(t)
	if err := tr.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	ctx := context.Background()
	calls := map[string]func() error{
		"Query": func() error { _, err := tr.Query(ctx, "app", "SELECT 1"); return err },
		"InviteUser": func() error {
			_, err := tr.InviteUser(ctx, &transport.InviteUserRequest{Username: "ada"})
			return err
		},
		"RedeemInvitation": func() error {
			_, err := tr.RedeemInvitation(ctx, &transport.RedeemInvitationRequest{Token: "tok"})
			return err
		},
		"ScaleDatabase": func() error {
			_, err := tr.ScaleDatabase(ctx, transport.ScaleDatabaseRequest{Name: "db1"})
			return err
		},
		"ImportAbort": func() error { return tr.ImportAbort(ctx, "1") },
		"ListPools":   func() error { _, err := tr.ListPools(ctx); return err },
		"GetPool":     func() error { _, err := tr.GetPool(ctx, "fast"); return err },
		"CreatePool":  func() error { _, err := tr.CreatePool(ctx, &transport.CreateVolumePoolRequest{Name: "x"}); return err },
		"UpdatePool":  func() error { _, err := tr.UpdatePool(ctx, &transport.UpdateVolumePoolRequest{Name: "x"}); return err },
		"DeletePool":  func() error { return tr.DeletePool(ctx, "x") },
		"ListPoolTenants": func() error {
			_, err := tr.ListPoolTenants(ctx, &transport.ListVolumePoolTenantsRequest{Pool: "x"})
			return err
		},
		"DatabaseBarrierOfficerRegister": func() error {
			_, err := tr.DatabaseBarrierOfficerRegister(ctx, &transport.DatabaseOfficerRegisterRequest{})
			return err
		},
		"DatabaseBarrierOfficerList": func() error { _, err := tr.DatabaseBarrierOfficerList(ctx, "db1"); return err },
		"DatabaseBarrierShamirInitialize": func() error {
			_, err := tr.DatabaseBarrierShamirInitialize(ctx, &transport.DatabaseShamirInitializeRequest{})
			return err
		},
		"DatabaseBarrierShareClaimBegin": func() error {
			_, err := tr.DatabaseBarrierShareClaimBegin(ctx, &transport.DatabaseShareClaimBeginRequest{})
			return err
		},
		"DatabaseBarrierShareClaimComplete": func() error {
			_, err := tr.DatabaseBarrierShareClaimComplete(ctx, &transport.DatabaseShareClaimCompleteRequest{})
			return err
		},
		"DatabaseBarrierQuorumBegin": func() error {
			_, err := tr.DatabaseBarrierQuorumBegin(ctx, &transport.DatabaseQuorumBeginRequest{})
			return err
		},
		"DatabaseBarrierQuorumSubmit": func() error {
			_, err := tr.DatabaseBarrierQuorumSubmit(ctx, &transport.DatabaseQuorumSubmitRequest{})
			return err
		},
		"DatabaseBarrierRekeyStart": func() error {
			_, err := tr.DatabaseBarrierRekeyStart(ctx, &transport.DatabaseRekeyStartRequest{})
			return err
		},
		"DatabaseBarrierOfficerRevoke": func() error {
			_, err := tr.DatabaseBarrierOfficerRevoke(ctx, &transport.DatabaseOfficerRevokeRequest{})
			return err
		},
		"DatabaseBarrierOfficerUnenrol": func() error {
			return tr.DatabaseBarrierOfficerUnenrol(ctx, &transport.DatabaseOfficerUnenrolRequest{})
		},
	}
	for name, call := range calls {
		var closed *transport.ClosedError
		if err := call(); !errors.As(err, &closed) {
			t.Errorf("%s: err = %v, want *transport.ClosedError", name, err)
		}
	}
}

func TestQUICErrors_HealthCheckAndConnectBound(t *testing.T) {
	if got := (&healthCheckError{}).Error(); got != "health check failed: empty status" {
		t.Fatalf("healthCheckError{} = %q", got)
	}
	cause := errors.New("status degraded")
	if got := (&healthCheckError{Err: cause}).Error(); got != "health check failed: status degraded" {
		t.Fatalf("healthCheckError = %q", got)
	}
	e := &connectBoundError{Attempts: 3, Err: errors.New("deadline"), Last: errors.New("refused")}
	want := "quic transport: no healthy connection after 3 attempt(s): deadline; last attempt: refused"
	if got := e.Error(); got != want {
		t.Fatalf("connectBoundError = %q, want %q", got, want)
	}
}
