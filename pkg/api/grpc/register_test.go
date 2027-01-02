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
	"testing"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// Non-nil dependencies whose identity the option tests compare; none of
// their methods is called.
type (
	stubBarrierService     struct{ service.BarrierServicer }
	stubCeremonyService    struct{ service.CeremonyServicer }
	stubDatabaseService    struct{ service.DatabaseServicer }
	stubCollectionService  struct{ service.CollectionServicer }
	stubCredentialService  struct{ service.CredentialServicer }
	stubEncryptionMigrator struct{ service.EncryptionMigrator }
	stubDEKService         struct{ service.DEKServicer }
	stubCertEnrollment     struct{ service.CertEnrollmentServicer }
	stubInvitationService  struct{ service.InvitationServicer }
	stubTenantOnboarding   struct {
		service.TenantOnboardingServicer
	}
	stubSQLService      struct{ service.SQLServicer }
	stubServiceRegistry struct{ service.Registry }
	stubUserAuthFactor  struct{ service.UserAuthFactorServicer }
	stubCertProvider    struct{ cert.CertProvider }
)

// TestWithRegisterPINBackend_StoresLockoutWrapper asserts the option stores
// a backend, wrapped for lockout rather than the bare one it was given.
func TestWithRegisterPINBackend_StoresLockoutWrapper(t *testing.T) {
	backend := &struct{ pin.PINBackend }{}
	s := &qrdbServiceServer{}
	WithRegisterPINBackend(backend)(s)
	if s.pinBackend == nil {
		t.Fatal("pinBackend not set")
	}
	if s.pinBackend == pin.PINBackend(backend) {
		t.Fatal("pinBackend stored unwrapped; want the lockout wrapper")
	}
}

// TestRegisterOptions_AttachServices asserts each WithRegister* option
// stores exactly the dependency it was given on the server.
func TestRegisterOptions_AttachServices(t *testing.T) {
	kv := newMockKVService()
	admin := newMockAdminService()
	mvcc := &mockMVCCService{}
	tx := &mockTransactionService{}
	batch := &mockBatchService{}
	watch := &mockWatchServiceImpl{}
	lse := &mockLeaseService{}
	idx := &mockIndexService{}
	ts := &mockTimeSeriesService{}
	barrier := &stubBarrierService{}
	cer := &stubCeremonyService{}
	db := &stubDatabaseService{}
	certProv := &stubCertProvider{}
	coll := &stubCollectionService{}
	cred := &stubCredentialService{}
	encMigrator := &stubEncryptionMigrator{}
	dekSvc := &stubDEKService{}
	certEnroll := &stubCertEnrollment{}
	invitationSvc := &stubInvitationService{}
	onboarding := &stubTenantOnboarding{}
	mw := &authmw.AuthMiddleware{}
	sqlSvc := &stubSQLService{}
	registry := &stubServiceRegistry{}

	tests := []struct {
		name string
		opt  RegisterOption
		got  func(*qrdbServiceServer) any
		want any
	}{
		{"KV", WithRegisterKVService(kv), func(s *qrdbServiceServer) any { return s.kvSvc }, kv},
		{"Admin", WithRegisterAdminService(admin), func(s *qrdbServiceServer) any { return s.adminSvc }, admin},
		{"MVCC", WithRegisterMVCC(mvcc), func(s *qrdbServiceServer) any { return s.mvccSvc }, mvcc},
		{"Transaction", WithRegisterTransaction(tx), func(s *qrdbServiceServer) any { return s.txSvc }, tx},
		{"Batch", WithRegisterBatch(batch), func(s *qrdbServiceServer) any { return s.batchSvc }, batch},
		{"Watch", WithRegisterWatch(watch), func(s *qrdbServiceServer) any { return s.watchSvc }, watch},
		{"Lease", WithRegisterLease(lse), func(s *qrdbServiceServer) any { return s.leaseSvc }, lse},
		{"Index", WithRegisterIndex(idx), func(s *qrdbServiceServer) any { return s.indexSvc }, idx},
		{"TimeSeries", WithRegisterTimeSeries(ts), func(s *qrdbServiceServer) any { return s.tsSvc }, ts},
		{"Barrier", WithRegisterBarrierService(barrier), func(s *qrdbServiceServer) any { return s.barrierSvc }, barrier},
		{"Ceremony", WithRegisterCeremonyService(cer), func(s *qrdbServiceServer) any { return s.ceremonySvc }, cer},
		{"Database", WithRegisterDatabaseService(db), func(s *qrdbServiceServer) any { return s.databaseSvc }, db},
		{"CertProvider", WithRegisterCertProvider(certProv), func(s *qrdbServiceServer) any { return s.certProv }, certProv},
		{"Collection", WithRegisterCollectionService(coll), func(s *qrdbServiceServer) any { return s.collectionSvc }, coll},
		{"Credential", WithRegisterCredentialService(cred), func(s *qrdbServiceServer) any { return s.credentialSvc }, cred},
		{"EncryptionMigrator", WithRegisterEncryptionMigrator(encMigrator), func(s *qrdbServiceServer) any { return s.encMigrator }, encMigrator},
		{"DEK", WithRegisterDEKService(dekSvc), func(s *qrdbServiceServer) any { return s.dekSvc }, dekSvc},
		{"CertEnrollment", WithRegisterCertEnrollment(certEnroll), func(s *qrdbServiceServer) any { return s.certEnroll }, certEnroll},
		{"Invitation", WithRegisterInvitationService(invitationSvc), func(s *qrdbServiceServer) any { return s.invitationSvc }, invitationSvc},
		{"TenantOnboarding", WithRegisterTenantOnboarding(onboarding), func(s *qrdbServiceServer) any { return s.onboarding }, onboarding},
		{"AuthMiddleware", WithRegisterAuthMiddleware(mw), func(s *qrdbServiceServer) any { return s.authMW }, mw},
		{"SQL", WithRegisterSQLService(sqlSvc), func(s *qrdbServiceServer) any { return s.sqlSvc }, sqlSvc},
		{"ServiceRegistry", WithRegisterServiceRegistry(registry), func(s *qrdbServiceServer) any { return s.registry }, registry},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &qrdbServiceServer{}
			tt.opt(s)
			if got := tt.got(s); got != tt.want {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
		})
	}
}

// TestRegisterService_RegistersQRDBService asserts RegisterService puts the
// QRDBService on the gRPC server when optional services are attached.
func TestRegisterService_RegistersQRDBService(t *testing.T) {
	grpcSrv := grpc.NewServer()
	defer grpcSrv.Stop()
	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterEncryptionMigrator(&stubEncryptionMigrator{}),
		WithRegisterDEKService(&stubDEKService{}),
		WithRegisterCertEnrollment(&stubCertEnrollment{}),
		WithRegisterInvitationService(&stubInvitationService{}),
		WithRegisterTenantOnboarding(&stubTenantOnboarding{}),
		WithRegisterAuthMiddleware(&authmw.AuthMiddleware{}),
		WithRegisterSQLService(&stubSQLService{}),
		WithRegisterServiceRegistry(&stubServiceRegistry{}),
	)
	if _, ok := grpcSrv.GetServiceInfo()[pb.QRDBService_ServiceDesc.ServiceName]; !ok {
		t.Fatalf("QRDBService not registered: %v", grpcSrv.GetServiceInfo())
	}
}

// TestRegisterService_NoEmbeddedOnlyRPCs: the seal-store verbs are
// embedded-only, because the seal store's data is never reachable over the
// network, so no method or stream of the QRDB service is
// named in transport.EmbeddedOnlyOperations.
func TestRegisterService_NoEmbeddedOnlyRPCs(t *testing.T) {
	for _, m := range pb.QRDBService_ServiceDesc.Methods {
		if transport.IsEmbeddedOnly(m.MethodName) {
			t.Errorf("gRPC method %s serves embedded-only operation %s", m.MethodName, m.MethodName)
		}
	}
	for _, s := range pb.QRDBService_ServiceDesc.Streams {
		if transport.IsEmbeddedOnly(s.StreamName) {
			t.Errorf("gRPC stream %s serves embedded-only operation %s", s.StreamName, s.StreamName)
		}
	}
}
