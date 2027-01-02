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

package grpc

import (
	"context"
	"crypto/x509"
	"fmt"
	"net"
	"reflect"
	"slices"
	"testing"
	"time"

	googlegrpc "google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/jeremyhahn/go-qrdb/pkg/api/grpc"
	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ===========================================================================
// fakeCeremonyServicer
// ===========================================================================

type fakeCeremonyServicer struct{}

var _ service.CeremonyServicer = (*fakeCeremonyServicer)(nil)

func (f *fakeCeremonyServicer) CeremonyInitialize(_ context.Context, _ ceremony.CeremonyCA, _ *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	return &service.CeremonyInitResult{SPKIPin: "pin", State: "initialized", CACertPEM: []byte("CA")}, nil
}

func (f *fakeCeremonyServicer) CeremonySignCSR(_ context.Context, _, _, _, _ string) (*service.CeremonySignCSRResult, error) {
	return &service.CeremonySignCSRResult{CertPEM: []byte("CERT")}, nil
}

func (f *fakeCeremonyServicer) CeremonyStatus(_ context.Context) (*service.CeremonyStatusInfo, error) {
	return &service.CeremonyStatusInfo{State: "initialized", SPKIPin: "pin"}, nil
}

// ===========================================================================
// fakeCollectionServicer
// ===========================================================================

// callLog holds the calls a fake service received since the last wantCall,
// each written as the method and the arguments that reached it.
type callLog struct{ calls []string }

func (l *callLog) record(format string, args ...any) {
	l.calls = append(l.calls, fmt.Sprintf(format, args...))
}

// wantCall requires that the service received the given calls, and only them.
func (l *callLog) wantCall(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(l.calls, want) {
		t.Errorf("service received %q, want %q", l.calls, want)
	}
	l.calls = nil
}

// fakeCollectionServicer records each call, and keeps the decoded documents it
// received since the last wantDocument apart, with the types of their values.
type fakeCollectionServicer struct {
	callLog
	documents []map[string]interface{}
}

// wantDocument requires that the service received the given document, and only
// it. Numbers of a JSON document arrive as float64.
func (f *fakeCollectionServicer) wantDocument(t *testing.T, want map[string]interface{}) {
	t.Helper()
	if len(f.documents) != 1 || !reflect.DeepEqual(f.documents[0], want) {
		t.Errorf("service received documents %#v, want exactly %#v", f.documents, want)
	}
	f.documents = nil
}

var _ service.CollectionServicer = (*fakeCollectionServicer)(nil)

func (f *fakeCollectionServicer) CreateCollection(_ context.Context, req *service.CreateCollectionRequest) (*service.CollectionInfo, error) {
	f.record("create %s/%s", req.Database, req.Name)
	return &service.CollectionInfo{Name: req.Name, Database: req.Database, CreatedAt: time.Unix(1700000000, 0).UTC()}, nil
}

func (f *fakeCollectionServicer) DropCollection(_ context.Context, req *service.DropCollectionRequest) error {
	f.record("drop %s/%s", req.Database, req.Name)
	return nil
}

func (f *fakeCollectionServicer) ListCollections(_ context.Context, req *service.ListCollectionsRequest) (*service.ListCollectionsResponse, error) {
	f.record("list %s", req.Database)
	return &service.ListCollectionsResponse{
		Collections: []service.CollectionInfo{
			{Name: "users", Database: req.Database, CreatedAt: time.Unix(1700000000, 0).UTC()},
		},
	}, nil
}

func (f *fakeCollectionServicer) GetCollectionInfo(_ context.Context, database, name string) (*service.CollectionInfo, error) {
	f.record("info %s/%s", database, name)
	return &service.CollectionInfo{Name: name, Database: database, CreatedAt: time.Unix(1700000000, 0).UTC()}, nil
}

func (f *fakeCollectionServicer) InsertDocument(_ context.Context, req *service.InsertDocumentRequest) (*service.InsertDocumentResponse, error) {
	f.record("insert %s/%s", req.Database, req.Collection)
	f.documents = append(f.documents, req.Document)
	return &service.InsertDocumentResponse{ID: 42}, nil
}

func (f *fakeCollectionServicer) GetDocument(_ context.Context, req *service.GetDocumentRequest) (*service.GetDocumentResponse, error) {
	f.record("get %s/%s %d", req.Database, req.Collection, req.ID)
	return &service.GetDocumentResponse{ID: req.ID, Document: map[string]interface{}{"k": "v"}}, nil
}

func (f *fakeCollectionServicer) UpdateDocument(_ context.Context, req *service.UpdateDocumentRequest) (*service.UpdateDocumentResponse, error) {
	f.record("update %s/%s %d", req.Database, req.Collection, req.ID)
	f.documents = append(f.documents, req.Document)
	return &service.UpdateDocumentResponse{ID: req.ID}, nil
}

// UpsertDocument reports an insert: no test that uses this double drives
// the guarded upsert, which is exercised against the real service.
func (f *fakeCollectionServicer) UpsertDocument(_ context.Context, req *service.UpsertDocumentRequest) (*service.UpsertDocumentResponse, error) {
	return &service.UpsertDocumentResponse{ID: req.ID}, nil
}

func (f *fakeCollectionServicer) DeleteDocument(_ context.Context, req *service.DeleteDocumentRequest) (*service.DeleteDocumentResponse, error) {
	f.record("delete %s/%s %d", req.Database, req.Collection, req.ID)
	return &service.DeleteDocumentResponse{Deleted: true}, nil
}

func (f *fakeCollectionServicer) ListDocuments(_ context.Context, req *service.ListDocumentsRequest) (*service.ListDocumentsResponse, error) {
	f.record("documents %s/%s %d %s", req.Database, req.Collection, req.PageSize, req.PageToken)
	return &service.ListDocumentsResponse{
		Documents:  []service.GetDocumentResponse{{ID: 1, Document: map[string]interface{}{"k": "v"}}},
		TotalCount: 1,
	}, nil
}

// ===========================================================================
// fakeUserAuthFactorServicer
// ===========================================================================

type fakeUserAuthFactorServicer struct{ callLog }

var _ service.UserAuthFactorServicer = (*fakeUserAuthFactorServicer)(nil)

func (f *fakeUserAuthFactorServicer) Add(_ context.Context, userID uint64, factor *auth.AuthFactor) error {
	f.record("add %d %s %s %s", userID, factor.Type, factor.Label, factor.Credential)
	factor.ID = "f1"
	factor.UserID = userID
	factor.RegisteredAt = time.Unix(1700000000, 0)
	return nil
}

func (f *fakeUserAuthFactorServicer) List(_ context.Context, userID uint64) ([]*auth.AuthFactor, error) {
	f.record("list %d", userID)
	return []*auth.AuthFactor{{ID: "f1", UserID: userID, Type: "mtls", RegisteredAt: time.Unix(1700000000, 0)}}, nil
}

func (f *fakeUserAuthFactorServicer) Get(_ context.Context, factorID string) (*auth.AuthFactor, error) {
	f.record("get %s", factorID)
	return &auth.AuthFactor{ID: factorID, Type: "mtls", RegisteredAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserAuthFactorServicer) LookupByCredentialKey(_ context.Context, t auth.AuthFactorType, key []byte) (*auth.AuthFactor, error) {
	f.record("lookup %s %s", t, key)
	return &auth.AuthFactor{ID: "f1", UserID: 1, Type: t, RegisteredAt: time.Unix(1700000000, 0)}, nil
}

func (f *fakeUserAuthFactorServicer) Remove(_ context.Context, factorID string, force bool) error {
	f.record("remove %s %t", factorID, force)
	return nil
}

func (f *fakeUserAuthFactorServicer) Delete(_ context.Context, factorID string, force bool) error {
	f.record("delete %s %t", factorID, force)
	return nil
}

func (f *fakeUserAuthFactorServicer) Rotate(_ context.Context, oldFactorID string, factor *auth.AuthFactor) error {
	f.record("rotate %s %s %s", oldFactorID, factor.Type, factor.Credential)
	factor.ID = "f2"
	return nil
}

func (f *fakeUserAuthFactorServicer) Relabel(_ context.Context, factorID string, label string) error {
	f.record("relabel %s %s", factorID, label)
	return nil
}

func (f *fakeUserAuthFactorServicer) MarkUsed(_ context.Context, _ string, _ time.Time) error {
	return nil
}

func (f *fakeUserAuthFactorServicer) AddConditional(_ context.Context, _ uint64, _ *auth.AuthFactor, _ auth.FactorAddCondition) (uint64, error) {
	return 0, nil
}

func (f *fakeUserAuthFactorServicer) FactorSetVersion(_ context.Context, _ uint64) (uint64, error) {
	return 0, nil
}

// ===========================================================================
// Server setup
// ===========================================================================

// stubCeremonyCA is a non-nil CeremonyCA placeholder. The ceremony handler
// refuses to run without a configured CA, checked before it
// delegates to the servicer; the fake servicer ignores the CA argument, so
// these stub methods are never actually invoked.
type stubCeremonyCA struct{}

func (stubCeremonyCA) SignCSR(context.Context, []byte, *ceremony.SignCSROptions) (*x509.Certificate, error) {
	return nil, nil
}
func (stubCeremonyCA) CACertificate(context.Context) (*x509.Certificate, error) { return nil, nil }
func (stubCeremonyCA) CABundle() ([]byte, error)                                { return nil, nil }
func (stubCeremonyCA) IssueCertificate(context.Context, *ceremony.IssueCertRequest) (*ceremony.IssuedCert, error) {
	return nil, nil
}

func startMiscServer(t *testing.T) (string, func()) {
	t.Helper()
	return startMiscServerWith(t, &fakeCollectionServicer{}, &fakeUserAuthFactorServicer{})
}

// startMiscServerWith serves the caller's fakes, so a test can check which
// calls reached them.
func startMiscServerWith(t *testing.T, collections *fakeCollectionServicer, factors *fakeUserAuthFactorServicer) (string, func()) {
	t.Helper()
	srv := googlegrpc.NewServer()
	grpc.RegisterService(srv, nil, nil,
		grpc.WithRegisterCeremonyService(&fakeCeremonyServicer{}),
		grpc.WithRegisterCeremonyCA(stubCeremonyCA{}),
		grpc.WithRegisterCollectionService(collections),
	)
	grpc.RegisterUserAuthFactorService(srv, factors, nil)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	return lis.Addr().String(), func() { srv.Stop() }
}

func connectMiscTransport(t *testing.T, addr string) (*Transport, func()) {
	t.Helper()
	conn, err := googlegrpc.NewClient(addr, googlegrpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("grpc.NewClient: %v", err)
	}
	tr := &Transport{
		config: &transport.Config{Address: addr},
		conn:   conn,
		client: pb.NewQRDBServiceClient(conn),
	}
	return tr, func() { _ = conn.Close() }
}

// ===========================================================================
// Ceremony success
// ===========================================================================

// ===========================================================================
// Collection success
// ===========================================================================

func TestGRPCCollection_AllMethods_Success(t *testing.T) {
	svc := &fakeCollectionServicer{}
	addr, stop := startMiscServerWith(t, svc, &fakeUserAuthFactorServicer{})
	defer stop()
	tr, cleanup := connectMiscTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("CreateCollection", func(t *testing.T) {
		resp, err := tr.CreateCollection(ctx, transport.CreateCollectionRequest{Database: "db", Name: "users"})
		if err != nil {
			t.Fatalf("CreateCollection: %v", err)
		}
		if resp.Database != "db" || resp.Name != "users" {
			t.Errorf("CreateCollection = %+v, want db/users", resp)
		}
		svc.wantCall(t, "create db/users")
	})
	t.Run("GetCollectionInfo", func(t *testing.T) {
		resp, err := tr.GetCollectionInfo(ctx, "db", "users")
		if err != nil {
			t.Fatalf("GetCollectionInfo: %v", err)
		}
		if resp.Database != "db" || resp.Name != "users" {
			t.Errorf("GetCollectionInfo = %+v, want db/users", resp)
		}
		svc.wantCall(t, "info db/users")
	})
	t.Run("ListCollections", func(t *testing.T) {
		resp, err := tr.ListCollections(ctx, "db")
		if err != nil {
			t.Fatalf("ListCollections: %v", err)
		}
		if len(resp.Collections) != 1 || resp.Collections[0].Database != "db" || resp.Collections[0].Name != "users" {
			t.Errorf("ListCollections = %+v, want db/users alone", resp)
		}
		svc.wantCall(t, "list db")
	})
	t.Run("DropCollection", func(t *testing.T) {
		if err := tr.DropCollection(ctx, "db", "users"); err != nil {
			t.Fatalf("DropCollection: %v", err)
		}
		svc.wantCall(t, "drop db/users")
	})
	t.Run("InsertDocument", func(t *testing.T) {
		resp, err := tr.InsertDocument(ctx, transport.InsertDocumentRequest{Database: "db", Collection: "users", Document: map[string]interface{}{"x": 1}})
		if err != nil {
			t.Fatalf("InsertDocument: %v", err)
		}
		if resp.ID != 42 {
			t.Errorf("InsertDocument = %+v, want ID 42", resp)
		}
		svc.wantCall(t, "insert db/users")
		svc.wantDocument(t, map[string]interface{}{"x": float64(1)})
	})
	t.Run("GetDocument", func(t *testing.T) {
		resp, err := tr.GetDocument(ctx, "db", "users", 1)
		if err != nil {
			t.Fatalf("GetDocument: %v", err)
		}
		if resp.ID != 1 || resp.Document["k"] != "v" {
			t.Errorf("GetDocument = %+v, want document 1 with k=v", resp)
		}
		svc.wantCall(t, "get db/users 1")
	})
	t.Run("UpdateDocument", func(t *testing.T) {
		if err := tr.UpdateDocument(ctx, transport.UpdateDocumentRequest{Database: "db", Collection: "users", ID: 1, Document: map[string]interface{}{"x": 2}}); err != nil {
			t.Fatalf("UpdateDocument: %v", err)
		}
		svc.wantCall(t, "update db/users 1")
		svc.wantDocument(t, map[string]interface{}{"x": float64(2)})
	})
	t.Run("DeleteDocument", func(t *testing.T) {
		if err := tr.DeleteDocument(ctx, "db", "users", 1); err != nil {
			t.Fatalf("DeleteDocument: %v", err)
		}
		svc.wantCall(t, "delete db/users 1")
	})
	t.Run("ListDocuments", func(t *testing.T) {
		resp, err := tr.ListDocuments(ctx, transport.ListDocumentsRequest{Database: "db", Collection: "users", PageSize: 7, PageToken: "p"})
		if err != nil {
			t.Fatalf("ListDocuments: %v", err)
		}
		if len(resp.Documents) != 1 || resp.Documents[0].ID != 1 || resp.Documents[0].Document["k"] != "v" || resp.TotalCount != 1 {
			t.Errorf("ListDocuments = %+v, want document 1 with k=v alone", resp)
		}
		svc.wantCall(t, "documents db/users 7 p")
	})
}

// ===========================================================================
// UserAuthFactor success
// ===========================================================================

func TestGRPCUserAuthFactor_AllMethods_Success(t *testing.T) {
	svc := &fakeUserAuthFactorServicer{}
	addr, stop := startMiscServerWith(t, &fakeCollectionServicer{}, svc)
	defer stop()
	tr, cleanup := connectMiscTransport(t, addr)
	defer cleanup()
	ctx := context.Background()

	t.Run("AddAuthFactor", func(t *testing.T) {
		resp, err := tr.AddAuthFactor(ctx, &transport.AuthFactorAddRequest{UserID: 1, Type: "mtls", Credential: []byte("c")})
		if err != nil {
			t.Fatalf("AddAuthFactor: %v", err)
		}
		if resp.Factor.ID != "f1" || resp.Factor.UserID != 1 || resp.Factor.Type != "mtls" {
			t.Errorf("AddAuthFactor = %+v, want the mtls factor f1 of user 1", resp.Factor)
		}
		svc.wantCall(t, "add 1 mtls  c")
	})
	t.Run("ListAuthFactors", func(t *testing.T) {
		resp, err := tr.ListAuthFactors(ctx, &transport.AuthFactorListRequest{UserID: 1})
		if err != nil {
			t.Fatalf("ListAuthFactors: %v", err)
		}
		if resp.Total != 1 || len(resp.Factors) != 1 || resp.Factors[0].ID != "f1" || resp.Factors[0].UserID != 1 {
			t.Errorf("ListAuthFactors = %+v, want the factor f1 of user 1 alone", resp)
		}
		svc.wantCall(t, "list 1")
	})
	t.Run("GetAuthFactor", func(t *testing.T) {
		resp, err := tr.GetAuthFactor(ctx, &transport.AuthFactorGetRequest{FactorID: "f1"})
		if err != nil {
			t.Fatalf("GetAuthFactor: %v", err)
		}
		if resp.Factor.ID != "f1" || resp.Factor.Type != "mtls" {
			t.Errorf("GetAuthFactor = %+v, want the mtls factor f1", resp.Factor)
		}
		svc.wantCall(t, "get f1")
	})
	t.Run("RemoveAuthFactor", func(t *testing.T) {
		resp, err := tr.RemoveAuthFactor(ctx, &transport.AuthFactorRemoveRequest{FactorID: "f1"})
		if err != nil {
			t.Fatalf("RemoveAuthFactor: %v", err)
		}
		if resp.Status != "revoked" {
			t.Errorf("RemoveAuthFactor = %+v, want status revoked", resp)
		}
		svc.wantCall(t, "remove f1 false")
	})
	t.Run("DeleteAuthFactor", func(t *testing.T) {
		resp, err := tr.DeleteAuthFactor(ctx, &transport.AuthFactorDeleteRequest{FactorID: "f1", Force: true})
		if err != nil {
			t.Fatalf("DeleteAuthFactor: %v", err)
		}
		if resp.Status != "deleted" {
			t.Fatalf("Status = %q, want deleted", resp.Status)
		}
		svc.wantCall(t, "delete f1 true")
	})
	t.Run("RotateAuthFactor", func(t *testing.T) {
		resp, err := tr.RotateAuthFactor(ctx, &transport.AuthFactorRotateRequest{
			OldFactorID: "f1",
			NewFactor:   transport.AuthFactorAddRequest{UserID: 1, Type: "mtls", Credential: []byte("c2")},
		})
		if err != nil {
			t.Fatalf("RotateAuthFactor: %v", err)
		}
		if resp.NewFactor.ID != "f2" {
			t.Errorf("RotateAuthFactor = %+v, want the new factor f2", resp.NewFactor)
		}
		svc.wantCall(t, "rotate f1 mtls c2")
	})
	t.Run("RelabelAuthFactor", func(t *testing.T) {
		resp, err := tr.RelabelAuthFactor(ctx, &transport.AuthFactorRelabelRequest{FactorID: "f1", Label: "L"})
		if err != nil {
			t.Fatalf("RelabelAuthFactor: %v", err)
		}
		if resp.Factor.ID != "f1" {
			t.Errorf("RelabelAuthFactor = %+v, want the factor f1", resp.Factor)
		}
		svc.wantCall(t, "relabel f1 L", "get f1")
	})
	t.Run("LoginAuthFactor", func(t *testing.T) {
		resp, err := tr.LoginAuthFactor(ctx, &transport.AuthFactorLoginRequest{Type: "mtls", LookupKey: []byte("k")})
		if err != nil {
			t.Fatalf("LoginAuthFactor: %v", err)
		}
		if resp.UserID != 1 || resp.Factor.ID != "f1" {
			t.Errorf("LoginAuthFactor = %+v, want user 1 with factor f1", resp)
		}
		svc.wantCall(t, "lookup mtls k")
	})
}
