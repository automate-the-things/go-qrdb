// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package grpc

import (
	"context"
	"testing"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// pinAliasOnboarding keeps an alias of the SO PIN buffer the handler hands
// it, so the test can read that buffer after the handler has returned.
type pinAliasOnboarding struct {
	service.TenantOnboardingServicer
	soPIN []byte
}

func (p *pinAliasOnboarding) OnboardTenant(_ context.Context, req *service.OnboardTenantRequest) (*service.OnboardTenantResult, error) {
	p.soPIN = req.SOPIN
	return nil, tenant.ErrTenantAlreadyExists
}

// TestGRPC_TenantCreate_WipesSOPIN drives TenantCreate through the real gRPC
// server (the Unix listener serves the same service) and checks the []byte
// copy of so_pin the handler handed onboarding is zero once the call returns.
func TestGRPC_TenantCreate_WipesSOPIN(t *testing.T) {
	onboarding := &pinAliasOnboarding{}
	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithTenantOnboarding(onboarding))
	defer cleanup()

	if _, err := client.TenantCreate(context.Background(), &pb.TenantCreateRequest{
		Id: "acme", Name: "Acme", AdminUsername: "admin", AdminCsrPem: "csr-pem",
		SoUsername: "so", SoCsrPem: "so-csr", SoPin: "1234",
	}); err == nil {
		t.Fatal("expected the onboarding refusal")
	}
	if len(onboarding.soPIN) != len("1234") {
		t.Fatalf("onboarding saw SO PIN of %d bytes, want %d", len(onboarding.soPIN), len("1234"))
	}
	for i, b := range onboarding.soPIN {
		if b != 0 {
			t.Fatalf("SO PIN byte %d = %#x after the call, want 0", i, b)
		}
	}
}
