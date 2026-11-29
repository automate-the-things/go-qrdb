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

package quic

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/internal/pinwipe"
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

// TestHandleTenantCreate_WipesSOPIN drives the real QUIC tenant-create
// handler and checks the []byte copy of so_pin it handed onboarding is zero
// once the call returns, and that it went through pinwipe.Wipe.
func TestHandleTenantCreate_WipesSOPIN(t *testing.T) {
	onboarding := &pinAliasOnboarding{}
	srv := newTestServer(&mockKVService{}, &mockAdminService{}, WithTenantOnboarding(onboarding))
	payload, err := proto.Marshal(&pb.TenantCreateRequest{
		Id: "acme", Name: "Acme", AdminUsername: "admin", AdminCsrPem: "csr-pem",
		SoUsername: "so", SoCsrPem: "so-csr", SoPin: "1234",
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := &pinwipe.Recorder{}
	if _, err := srv.handleTenantCreate(pinwipe.With(context.Background(), rec), payload); err == nil {
		t.Fatal("expected the onboarding refusal")
	}
	if n, zero := rec.AllZero(); n != 1 || !zero {
		t.Fatalf("pinwipe recorded %d buffers (zero=%v), want 1 zeroed", n, zero)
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
