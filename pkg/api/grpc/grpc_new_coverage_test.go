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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd && !integration

package grpc

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// ---------------------------------------------------------------------------
// Each RegisterService option sets its service on the registered server.
// ---------------------------------------------------------------------------

func TestWithRegisterVector(t *testing.T) {
	svc := &mockVectorService{}
	var got *qrdbServiceServer
	grpcSrv := newGRPCServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterVector(svc),
		func(s *qrdbServiceServer) { got = s },
	)
	if got.vectorSvc != svc {
		t.Fatalf("registered vectorSvc = %v, want the service the option was given", got.vectorSvc)
	}
}

func TestWithRegisterUserService(t *testing.T) {
	svc := &mockUserService{}
	var got *qrdbServiceServer
	grpcSrv := newGRPCServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterUserService(svc),
		func(s *qrdbServiceServer) { got = s },
	)
	if got.userSvc != svc {
		t.Fatalf("registered userSvc = %v, want the service the option was given", got.userSvc)
	}
}

func TestWithRegisterRoleService(t *testing.T) {
	svc := &mockRoleService{}
	var got *qrdbServiceServer
	grpcSrv := newGRPCServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterRoleService(svc),
		func(s *qrdbServiceServer) { got = s },
	)
	if got.roleSvc != svc {
		t.Fatalf("registered roleSvc = %v, want the service the option was given", got.roleSvc)
	}
}

func TestWithRegisterEmbedding(t *testing.T) {
	svc := &mockEmbeddingService{}
	var got *qrdbServiceServer
	grpcSrv := newGRPCServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterEmbedding(svc),
		func(s *qrdbServiceServer) { got = s },
	)
	if got.embeddingSvc != svc {
		t.Fatalf("registered embeddingSvc = %v, want the service the option was given", got.embeddingSvc)
	}
}

func TestWithRegisterCredentialService(t *testing.T) {
	svc := &coverageGRPCCredentialService{}
	var got *qrdbServiceServer
	grpcSrv := newGRPCServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterCredentialService(svc),
		func(s *qrdbServiceServer) { got = s },
	)
	if got.credentialSvc != svc {
		t.Fatalf("registered credentialSvc = %v, want the service the option was given", got.credentialSvc)
	}
}

// ---------------------------------------------------------------------------
// WithEmbedding sets the embedding service on the server.
// ---------------------------------------------------------------------------

func TestWithEmbedding_ServerOption(t *testing.T) {
	embSvc := &mockEmbeddingService{}
	srv := NewServer(newMockKVService(), newMockAdminService(), "127.0.0.1:0",
		WithEmbedding(embSvc))
	if srv.embeddingSvc != embSvc {
		t.Error("embeddingSvc is not the service the option was given")
	}
}

// ---------------------------------------------------------------------------
// Credential service mock for RegisterService option test
// ---------------------------------------------------------------------------

type coverageGRPCCredentialService struct{}

func (c *coverageGRPCCredentialService) CredentialSubmit(_ context.Context, _ string, _ []byte) error {
	return nil
}
func (c *coverageGRPCCredentialService) CredentialStrategy(context.Context) (string, error) {
	return c.credentialStrategy(), nil
}

func (c *coverageGRPCCredentialService) credentialStrategy() string { return "manual" }
func (c *coverageGRPCCredentialService) CredentialDelete(_ context.Context, _ string) error {
	return nil
}
func (c *coverageGRPCCredentialService) CredentialStore(_ context.Context, _ string, _ []byte) error {
	return nil
}
func (c *coverageGRPCCredentialService) CredentialRetrieveBuffer(_ context.Context, _ string) (*secure.Buffer, error) {
	return secure.NewBufferFromBytes([]byte("coverage-value"))
}

func (c *coverageGRPCCredentialService) CredentialRetrieveVersionBuffer(_ context.Context, _ string, _ uint64) (*secure.Buffer, error) {
	return secure.NewBufferFromBytes([]byte("coverage-value"))
}

func (c *coverageGRPCCredentialService) CredentialList(_ context.Context) ([]string, error) {
	return nil, nil
}
func (c *coverageGRPCCredentialService) CredentialRotate(_ context.Context, _ string, _ credentials.RotateOptions) (*credentials.RotateResult, error) {
	return &credentials.RotateResult{}, nil
}
func (c *coverageGRPCCredentialService) CredentialListVersions(_ context.Context, _ string) ([]credentials.CredentialVersion, error) {
	return nil, nil
}
func (c *coverageGRPCCredentialService) CredentialGCExpired(_ context.Context, _ string) (int, error) {
	return 0, nil
}

func (c *coverageGRPCCredentialService) CredentialSetRotationPolicy(_ context.Context, name string, _ credentials.RotationPolicy) error {
	if name == "missing" {
		return credentials.ErrCredentialNotFound
	}
	return nil
}

func (c *coverageGRPCCredentialService) CredentialRotationPolicy(_ context.Context, name string) (*service.CredentialRotationPolicyStatus, error) {
	if name == "missing" {
		return nil, credentials.ErrCredentialNotFound
	}
	return &service.CredentialRotationPolicyStatus{Policy: credentials.RotationPolicy{Enabled: true, Interval: time.Hour, RetainVersions: 2}}, nil
}

func (c *coverageGRPCCredentialService) CredentialMigrationConflicts(_ context.Context) ([]credentials.CredentialMigrationConflictError, error) {
	return []credentials.CredentialMigrationConflictError{{Name: "db", Value: true, Policy: true}}, nil
}

func (c *coverageGRPCCredentialService) CredentialResolveMigrationConflict(_ context.Context, name string, _ credentials.MigrationResolution) error {
	if name == "missing" {
		return credentials.ErrMigrationConflictNotFound
	}
	return nil
}

// ---------------------------------------------------------------------------
// Embedding service mock (implements service.EmbeddingServicer)
// ---------------------------------------------------------------------------

type mockEmbeddingService struct{}

func (m *mockEmbeddingService) Embed(_ context.Context, _ *service.EmbedRequest) (*service.EmbedResponse, error) {
	return &service.EmbedResponse{}, nil
}
func (m *mockEmbeddingService) BatchEmbed(_ context.Context, _ *service.BatchEmbedRequest) (*service.BatchEmbedResponse, error) {
	return &service.BatchEmbedResponse{}, nil
}
func (m *mockEmbeddingService) ListModels(_ context.Context, _ *service.ListEmbeddingModelsRequest) (*service.ListEmbeddingModelsResponse, error) {
	return &service.ListEmbeddingModelsResponse{}, nil
}
func (m *mockEmbeddingService) RegisterProvider(_ string, _ service.EmbeddingProvider) error {
	return nil
}
func (m *mockEmbeddingService) DeregisterProvider(_ string) error { return nil }
func (m *mockEmbeddingService) Close() error                      { return nil }

// ---------------------------------------------------------------------------
// Barrier error-path tests
// ---------------------------------------------------------------------------

func TestGRPC_BarrierUnseal_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.unsealErr = &service.KeyNotFoundError{Key: "barrier"}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc))
	defer cleanup()

	_, err := client.BarrierUnseal(context.Background(), &pb.BarrierUnsealRequest{Secret: []byte("bad")})
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.NotFound {
		t.Fatalf("expected NotFound, got %s", st.Code())
	}
}

func TestGRPC_BarrierSeal_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.sealErr = &service.KeyNotFoundError{Key: "barrier"}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc), WithPINBackend(newStubPINBackend()))
	defer cleanup()

	_, err := client.BarrierSeal(context.Background(), &pb.BarrierSealRequest{})
	requireCode(t, err, codes.NotFound)
}

func TestGRPC_BarrierStatus_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.statusErr = errors.New("status error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc))
	defer cleanup()

	_, err := client.BarrierStatus(context.Background(), &emptypb.Empty{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_BarrierShamirInitialize_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.shamirInitErr = errors.New("shamir init error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc))
	defer cleanup()

	_, err := client.BarrierShamirInitialize(context.Background(), &pb.BarrierShamirInitializeRequest{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_BarrierRecoveryGenerate_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.recoveryGenErr = errors.New("recovery gen error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc), WithPINBackend(newStubPINBackend()))
	defer cleanup()

	_, err := client.BarrierRecoveryGenerate(context.Background(), &pb.BarrierRecoveryGenerateRequest{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_BarrierRecoveryDelete_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.recoveryDeleteErr = errors.New("recovery delete error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc))
	defer cleanup()

	_, err := client.BarrierRecoveryDelete(context.Background(), &pb.BarrierRecoveryDeleteRequest{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_BarrierRecoveryStatus_Error(t *testing.T) {
	barrierSvc := newMockBarrierService()
	barrierSvc.recoveryHasErr = errors.New("recovery status error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc))
	defer cleanup()

	_, err := client.BarrierRecoveryStatus(context.Background(), &emptypb.Empty{})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// Ceremony error-path tests
// ---------------------------------------------------------------------------

func TestGRPC_CeremonyInitialize_Error(t *testing.T) {
	ceremonySvc := newMockCeremonyService()
	ceremonySvc.initErr = errors.New("ceremony init error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCeremonyService(ceremonySvc), WithCeremonyCA(&stubCeremonyCA{}))
	defer cleanup()

	_, err := client.CeremonyInitialize(context.Background(), &pb.CeremonyInitializeRequest{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_CeremonyStatus_Error(t *testing.T) {
	ceremonySvc := newMockCeremonyService()
	ceremonySvc.statusErr = errors.New("ceremony status error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCeremonyService(ceremonySvc))
	defer cleanup()

	_, err := client.CeremonyStatus(context.Background(), &emptypb.Empty{})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_CeremonySignCSR_Error(t *testing.T) {
	ceremonySvc := newMockCeremonyService()
	ceremonySvc.signCSRErr = errors.New("sign csr error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCeremonyService(ceremonySvc))
	defer cleanup()

	_, err := client.CeremonySignCSR(context.Background(), &pb.CeremonySignCSRRequest{
		Username: "alice", SoPin: "pin", CsrPem: "csr", Role: "officer",
	})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// mapServiceError keeps nil and gives each service error its own code.
// ---------------------------------------------------------------------------

func TestMapServiceError_NilReturnsNil(t *testing.T) {
	if mapServiceError(nil) != nil {
		t.Error("expected nil for nil input")
	}
}

func TestMapServiceError_LeaseErrors(t *testing.T) {
	tests := []struct {
		err  error
		want codes.Code
	}{
		{&service.LeaseNotFoundError{LeaseID: 1}, codes.NotFound},
		{&service.LeaseExpiredError{LeaseID: 1}, codes.NotFound},
		{&service.LeaseExistsError{LeaseID: 1}, codes.AlreadyExists},
		{&service.BatchError{Err: errors.New("err")}, codes.Internal},
		{&service.IndexNotFoundError{Name: "idx"}, codes.NotFound},
		{&service.IndexExistsError{Name: "idx"}, codes.AlreadyExists},
		{&service.IndexLimitError{Max: 2}, codes.ResourceExhausted},
		{&service.MetricLimitError{Max: 2}, codes.ResourceExhausted},
		{&service.TimeSeriesError{Op: "ts", Err: errors.New("err")}, codes.Internal},
		{&service.ConsistencyError{}, codes.FailedPrecondition},
		{&service.VectorNotFoundError{}, codes.NotFound},
		{&service.NamespaceNotFoundError{Namespace: "ns"}, codes.NotFound},
		{&service.NamespaceExistsError{Namespace: "ns"}, codes.AlreadyExists},
		{&service.DimensionMismatchError{}, codes.InvalidArgument},
		{&service.InvalidVectorError{}, codes.InvalidArgument},
	}
	for _, tc := range tests {
		got := mapServiceError(tc.err)
		st, ok := status.FromError(got)
		if !ok {
			t.Fatalf("mapServiceError(%T) not a gRPC status: %v", tc.err, got)
		}
		if st.Code() != tc.want {
			t.Errorf("mapServiceError(%T) code = %s, want %s", tc.err, st.Code(), tc.want)
		}
	}
}

// ---------------------------------------------------------------------------
// TimeSeries error-path tests
// ---------------------------------------------------------------------------

func TestGRPC_TSRichQuery_WithGroupedResults(t *testing.T) {
	aggVal := 42.0
	tsSvc := &richQueryTSService{
		result: &timeseries.QueryResult{
			Metric: "cpu",
			Tags:   map[string]string{"host": "a"},
			Points: []*timeseries.DataPoint{
				{Timestamp: time.Now(), Value: 1.0},
			},
			AggregatedValue: &aggVal,
			GroupedResults: []*timeseries.GroupedResult{
				{
					Tags:   map[string]string{"host": "b"},
					Points: []*timeseries.DataPoint{{Timestamp: time.Now(), Value: 2.0}},
				},
			},
		},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	resp, err := client.TSRichQuery(context.Background(), &pb.TSRichQueryRequest{
		Metric:  "cpu",
		StartNs: time.Now().Add(-time.Hour).UnixNano(),
		EndNs:   time.Now().UnixNano(),
		GroupBy: []string{"host"},
	})
	if err != nil {
		t.Fatalf("TSRichQuery failed: %v", err)
	}
	if resp.GetMetric() != "cpu" {
		t.Errorf("metric = %q, want 'cpu'", resp.GetMetric())
	}
	if !resp.GetHasAggregatedValue() {
		t.Error("expected has_aggregated_value=true")
	}
	if len(resp.GetGroupedResults()) != 1 {
		t.Errorf("expected 1 grouped result, got %d", len(resp.GetGroupedResults()))
	}
}

func TestGRPC_TSRichQuery_Error(t *testing.T) {
	tsSvc := &errorTSService{
		inner:        &mockTimeSeriesService{},
		richQueryErr: &service.TimeSeriesError{Op: "query", Err: errors.New("failed")},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	_, err := client.TSRichQuery(context.Background(), &pb.TSRichQueryRequest{
		Metric:  "cpu",
		StartNs: time.Now().Add(-time.Hour).UnixNano(),
		EndNs:   time.Now().UnixNano(),
	})
	if err == nil {
		t.Fatal("expected error from TSRichQuery")
	}
	st, _ := status.FromError(err)
	if st.Code() != codes.Internal {
		t.Fatalf("expected Internal, got %s", st.Code())
	}
}

func TestGRPC_TSWritePoint_Error(t *testing.T) {
	tsSvc := &errorTSService{
		inner:         &mockTimeSeriesService{},
		writePointErr: &service.TimeSeriesError{Op: "write", Err: errors.New("failed")},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	_, err := client.TSWritePoint(context.Background(), &pb.TSWriteRequest{
		Point: &pb.TSDataPoint{
			Metric:      "cpu",
			Value:       1.5,
			TimestampNs: time.Now().UnixNano(),
		},
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_TSDeleteSeries_WithTimestamps_Error(t *testing.T) {
	tsSvc := &errorTSService{
		inner:        &mockTimeSeriesService{},
		deleteSerErr: &service.TimeSeriesError{Op: "delete", Err: errors.New("failed")},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	now := time.Now()
	_, err := client.TSDeleteSeries(context.Background(), &pb.TSDeleteSeriesRequest{
		Metric:  "cpu",
		StartNs: new(now.Add(-time.Hour).UnixNano()),
		EndNs:   new(now.UnixNano()),
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_TSSetRetention_Error(t *testing.T) {
	tsSvc := &errorTSService{
		inner:     &mockTimeSeriesService{},
		setRetErr: &service.TimeSeriesError{Op: "set_retention", Err: errors.New("failed")},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	_, err := client.TSSetRetention(context.Background(), &pb.TSSetRetentionRequest{
		Metric:     "cpu",
		DurationNs: int64(24 * time.Hour),
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_TSListMetrics_Error(t *testing.T) {
	tsSvc := &errorTSService{
		inner:      &mockTimeSeriesService{},
		listMetErr: &service.TimeSeriesError{Op: "list", Err: errors.New("failed")},
	}
	client, cleanup := startTestServerFull(t, WithTimeSeries(tsSvc))
	defer cleanup()

	_, err := client.TSListMetrics(context.Background(), &pb.TSListMetricsRequest{
		Prefix: "cpu",
	})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// UpdateRole passes the permissions of the request to the role service.
// ---------------------------------------------------------------------------

func TestGRPC_UpdateRole_WithPermissions(t *testing.T) {
	roleSvc := newMockRoleServiceForGRPC()
	userSvc := newMockUserServiceForGRPC()
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithRoleService(roleSvc),
		WithUserService(userSvc))
	defer cleanup()

	_, err := client.UpdateRole(context.Background(), &pb.UpdateRoleProtoRequest{
		Id:          "role-1",
		Name:        "updated",
		Permissions: []string{"kv.read", "kv.write"},
	})
	if err != nil {
		t.Fatalf("UpdateRole failed: %v", err)
	}
	want := []permission.Permission{"kv.read", "kv.write"}
	if got := roleSvc.updateReq; got == nil || got.ID != "role-1" || got.Name != "updated" || !slices.Equal(got.Permissions, want) {
		t.Fatalf("update request = %+v, want role-1 renamed with permissions %v", got, want)
	}
}

func TestGRPC_UpdateRole_Error(t *testing.T) {
	roleSvc := newMockRoleServiceForGRPC()
	roleSvc.updateErr = errors.New("update role error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithRoleService(roleSvc),
		WithUserService(newMockUserServiceForGRPC()))
	defer cleanup()

	_, err := client.UpdateRole(context.Background(), &pb.UpdateRoleProtoRequest{Id: "r1"})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// UnassignRole reports a failed user update.
// ---------------------------------------------------------------------------

func TestGRPC_UnassignRole_Error(t *testing.T) {
	roleSvc := newMockRoleServiceForGRPC()
	userSvc := newMockUserServiceForGRPC()
	userSvc.updateErr = errors.New("update error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithRoleService(roleSvc),
		WithUserService(userSvc))
	defer cleanup()

	// GetUser returns a user with role r1 so UpdateUser is called.
	_, err := client.UnassignRole(context.Background(), &pb.UnassignRoleRequest{
		RoleId: "r1", UserId: 1,
	})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// Mock role/user services for gRPC auth coverage
// ---------------------------------------------------------------------------

type mockRoleServiceForGRPC struct {
	updateReq   *role.UpdateRoleRequest
	updateErr   error
	unassignErr error
}

func newMockRoleServiceForGRPC() *mockRoleServiceForGRPC {
	return &mockRoleServiceForGRPC{}
}

func (m *mockRoleServiceForGRPC) CreateRole(_ context.Context, _ *role.CreateRoleRequest) (*role.Role, error) {
	return &role.Role{ID: "r1", Name: "test"}, nil
}
func (m *mockRoleServiceForGRPC) GetRole(_ context.Context, _ string) (*role.Role, error) {
	return &role.Role{ID: "r1", Name: "test"}, nil
}
func (m *mockRoleServiceForGRPC) GetRoleByName(_ context.Context, _, _ string) (*role.Role, error) {
	return &role.Role{ID: "r1", Name: "test"}, nil
}
func (m *mockRoleServiceForGRPC) UpdateRole(_ context.Context, req *role.UpdateRoleRequest) (*role.Role, error) {
	m.updateReq = req
	if m.updateErr != nil {
		return nil, m.updateErr
	}
	return &role.Role{ID: "r1", Name: "updated"}, nil
}
func (m *mockRoleServiceForGRPC) DeleteRole(_ context.Context, _ string) error { return nil }
func (m *mockRoleServiceForGRPC) ListRoles(_ context.Context, _ *role.ListRolesRequest) (*role.ListRolesResponse, error) {
	return &role.ListRolesResponse{Roles: []*role.Role{{ID: "r1", Name: "test"}}}, nil
}
func (m *mockRoleServiceForGRPC) ResolvePermissions(_ context.Context, _ []string) ([]permission.Permission, error) {
	return nil, nil
}

type mockUserServiceForGRPC struct {
	updateErr error
}

func newMockUserServiceForGRPC() *mockUserServiceForGRPC {
	return &mockUserServiceForGRPC{}
}

func (m *mockUserServiceForGRPC) CreateUser(_ context.Context, _ *user.CreateUserRequest) (*user.User, error) {
	return &user.User{ID: 1, Username: "alice"}, nil
}
func (m *mockUserServiceForGRPC) GetUser(_ context.Context, _ uint64) (*user.User, error) {
	return &user.User{ID: 1, Username: "alice", RoleIDs: []string{"r1"}}, nil
}
func (m *mockUserServiceForGRPC) GetUserByUsername(_ context.Context, _, _ string) (*user.User, error) {
	return &user.User{ID: 1, Username: "alice"}, nil
}
func (m *mockUserServiceForGRPC) GetUserByEmail(_ context.Context, _, email string) (*user.User, error) {
	return &user.User{ID: 1, Username: "alice", Email: user.NormalizeEmail(email)}, nil
}
func (m *mockUserServiceForGRPC) UpdateUser(_ context.Context, _ *user.UpdateUserRequest) (*user.User, error) {
	if m.updateErr != nil {
		return nil, m.updateErr
	}
	return &user.User{ID: 1, Username: "alice"}, nil
}
func (m *mockUserServiceForGRPC) DeleteUser(_ context.Context, _ uint64) error { return nil }
func (m *mockUserServiceForGRPC) ListUsers(_ context.Context, _ *user.ListUsersRequest) (*user.ListUsersResponse, error) {
	return &user.ListUsersResponse{}, nil
}
func (m *mockUserServiceForGRPC) EnableUser(_ context.Context, _ uint64) error  { return nil }
func (m *mockUserServiceForGRPC) DisableUser(_ context.Context, _ uint64) error { return nil }
func (m *mockUserServiceForGRPC) SuspendUser(_ context.Context, _ uint64) error { return nil }
func (m *mockUserServiceForGRPC) UnsuspendUser(_ context.Context, _ uint64) error {
	return nil
}
func (m *mockUserServiceForGRPC) UserByCertThumbprint(_ context.Context, _ string) (*user.User, error) {
	return nil, nil
}

func (m *mockUserServiceForGRPC) AddCertBinding(_ context.Context, _ uint64, _ string, _ int64) (*user.User, error) {
	return nil, nil
}

func (m *mockUserServiceForGRPC) RemoveCertBinding(_ context.Context, _ uint64, _ string) (*user.User, error) {
	return nil, nil
}

// ---------------------------------------------------------------------------
// Collection error-path tests
// ---------------------------------------------------------------------------

func TestGRPC_CreateCollection_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.createErr = errors.New("create collection error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.CreateCollection(context.Background(), &pb.CreateCollectionRequest{
		Database: "db", Name: "col",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_GetCollectionInfo_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.getInfoErr = errors.New("get collection info error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.GetCollectionInfo(context.Background(), &pb.GetCollectionInfoRequest{
		Database: "db", Name: "col",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DropCollection_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.dropErr = errors.New("drop collection error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.DropCollection(context.Background(), &pb.DropCollectionRequest{
		Database: "db", Name: "col",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_GetDocument_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.getDocErr = errors.New("get document error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.GetDocument(context.Background(), &pb.GetDocumentRequest{
		Database: "db", Collection: "col", Id: 1,
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DeleteDocument_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.deleteDocErr = errors.New("delete document error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.DeleteDocument(context.Background(), &pb.DeleteDocumentRequest{
		Database: "db", Collection: "col", Id: 1,
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_ListDocuments_Error(t *testing.T) {
	collSvc := newMockCollectionService()
	collSvc.listDocErr = errors.New("list documents error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithCollectionService(collSvc))
	defer cleanup()

	_, err := client.ListDocuments(context.Background(), &pb.ListDocumentsRequest{
		Database: "db", Collection: "col",
	})
	requireCode(t, err, codes.Internal)
}

// ---------------------------------------------------------------------------
// Database error-path tests
// ---------------------------------------------------------------------------

func TestGRPC_DatabaseCreate_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.createErr = errors.New("db create error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseCreate(context.Background(), &pb.DatabaseCreateRequest{
		Name: "mydb", Backend: "pebble",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseGet_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.getErr = errors.New("db get error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseGet(context.Background(), &pb.DatabaseGetRequest{Name: "mydb"})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseDrop_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.dropErr = errors.New("db drop error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseDrop(context.Background(), &pb.DatabaseDropRequest{Name: "mydb"})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseUpdateEtcd_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.updateErr = errors.New("update etcd error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseUpdateEtcd(context.Background(), &pb.DatabaseUpdateEtcdRequest{
		Name: "mydb",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseUpdateRaft_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.updateErr = errors.New("update raft error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseUpdateRaft(context.Background(), &pb.DatabaseUpdateRaftRequest{
		Name: "mydb",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseUpdateBarrier_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.updateErr = errors.New("update barrier error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseUpdateBarrier(context.Background(), &pb.DatabaseUpdateBarrierRequest{
		Name: "mydb",
	})
	requireCode(t, err, codes.Internal)
}

func TestGRPC_DatabaseUpdateConnection_Error(t *testing.T) {
	dbSvc := newMockDatabaseService()
	dbSvc.updateErr = errors.New("update connection error")
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithDatabaseService(dbSvc))
	defer cleanup()

	_, err := client.DatabaseUpdateConnection(context.Background(), &pb.DatabaseUpdateConnectionRequest{
		Name: "mydb",
	})
	requireCode(t, err, codes.Internal)
}

// ReconcileBuiltInRoles satisfies role.RoleServicer; this double never drifts.
func (m *mockRoleServiceForGRPC) ReconcileBuiltInRoles(_ context.Context, tenantID string) (*role.ReconcileReport, error) {
	return &role.ReconcileReport{TenantID: tenantID}, nil
}
