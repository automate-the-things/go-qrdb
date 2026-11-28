package grpc

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// emailLookupUserService resolves GetUserByEmail to a fixed user, so the
// success path reaches the response builder.
type emailLookupUserService struct {
	*mockUserService
	gotTenant, gotEmail string
}

func (m *emailLookupUserService) GetUserByEmail(_ context.Context, tenantID, email string) (*user.User, error) {
	m.gotTenant, m.gotEmail = tenantID, email
	return &user.User{ID: 42, Username: "alice", Email: email}, nil
}

func TestGetUserByEmail_ReturnsUser(t *testing.T) {
	svc := &emailLookupUserService{mockUserService: &mockUserService{}}
	s := &qrdbServiceServer{userSvc: svc}

	resp, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{TenantId: "t1", Email: "alice@example.com"})
	if err != nil {
		t.Fatalf("GetUserByEmail: %v", err)
	}
	if svc.gotTenant != "t1" || svc.gotEmail != "alice@example.com" {
		t.Fatalf("store got (%q, %q), want (t1, alice@example.com)", svc.gotTenant, svc.gotEmail)
	}
	if resp.Id != 42 || resp.Username != "alice" {
		t.Fatalf("response = %+v, want id 42 alice", resp)
	}
}

func TestGetUserByEmail_NotFound(t *testing.T) {
	s := &qrdbServiceServer{userSvc: &mockUserService{getByEmailErr: &user.UserNotFoundError{ID: 0}}}

	_, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{TenantId: "t1", Email: "nobody@example.com"})
	if st, _ := status.FromError(err); st.Code() != codes.NotFound {
		t.Fatalf("code = %s (%v), want NotFound", st.Code(), err)
	}
}

func TestGetUserByEmail_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.GetUserByEmail(context.Background(), &pb.GetUserByEmailRequest{Email: "alice@example.com"})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}

func TestGRPC_DatabaseScale_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithDatabaseService(newMockDatabaseService()))
	defer cleanup()

	resp, err := client.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb", TargetReplicas: 3})
	if err != nil {
		t.Fatalf("DatabaseScale: %v", err)
	}
	if resp.GetName() != "testdb" {
		t.Fatalf("name = %q, want testdb", resp.GetName())
	}
}

func TestGRPC_DatabaseScale_Error(t *testing.T) {
	db := newMockDatabaseService()
	db.updateErr = &ServiceNotConfiguredError{Service: "scale"}
	s := &qrdbServiceServer{databaseSvc: db}

	if _, err := s.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb", TargetReplicas: 3}); err == nil {
		t.Fatal("expected the service error")
	}
}

func TestGRPC_DatabaseScale_NilServiceIsUnimplemented(t *testing.T) {
	s := &qrdbServiceServer{}

	_, err := s.DatabaseScale(context.Background(), &pb.DatabaseScaleRequest{Name: "testdb"})
	if st, _ := status.FromError(err); st.Code() != codes.Unimplemented {
		t.Fatalf("code = %s, want Unimplemented", st.Code())
	}
}

func TestGRPC_VectorUpdateNamespace_Success(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithVector(&mockVectorService{}))
	defer cleanup()

	resp, err := client.VectorUpdateNamespace(context.Background(), &pb.VectorUpdateNamespaceRequest{
		Namespace:       "ns",
		Dimension:       8,
		IndexParamsJson: `{"m":16}`,
		MetadataJson:    `{"owner":"alice"}`,
	})
	if err != nil {
		t.Fatalf("VectorUpdateNamespace: %v", err)
	}
	if !resp.GetUpdated() || !resp.GetRequiresRebuild() || resp.GetTimestamp() != 1000 {
		t.Fatalf("response = %+v, want updated, requires rebuild, timestamp 1000", resp)
	}
}

func TestGRPC_VectorUpdateNamespace_InvalidJSONIsRefused(t *testing.T) {
	client, cleanup := startTestServerFull(t, WithVector(&mockVectorService{}))
	defer cleanup()

	for name, req := range map[string]*pb.VectorUpdateNamespaceRequest{
		"index params": {Namespace: "ns", IndexParamsJson: `{not json`},
		"metadata":     {Namespace: "ns", MetadataJson: `{not json`},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := client.VectorUpdateNamespace(context.Background(), req); err == nil {
				t.Fatal("expected invalid JSON to be refused")
			}
		})
	}
}

func TestGRPC_VectorUpdateNamespace_NilServiceIsRefused(t *testing.T) {
	client, cleanup := startTestServerFull(t)
	defer cleanup()

	if _, err := client.VectorUpdateNamespace(context.Background(), &pb.VectorUpdateNamespaceRequest{Namespace: "ns"}); err == nil {
		t.Fatal("expected an error with no vector service")
	}
}
