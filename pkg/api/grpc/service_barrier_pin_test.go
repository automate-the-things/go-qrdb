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
	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
)

// stubPINBackend is a minimal pin.PINBackend used by the gRPC barrier
// PIN tests. It records every Set/Verify call and lets each test drive
// the desired path with canned errors.
type stubPINBackend struct {
	strategy        pin.StrategyID
	soPINSet        bool
	userPINSet      bool
	storedSOPIN     string
	storedUserPIN   string
	verifyErr       error
	setSOPINErr     error
	setSOPINCalls   int
	setUserPINCalls int
	verifyCalls     int
}

func newStubPINBackend() *stubPINBackend {
	return &stubPINBackend{strategy: pin.StrategySoftware}
}

func (b *stubPINBackend) Strategy() pin.StrategyID { return b.strategy }

func (b *stubPINBackend) SetSOPIN(ctx context.Context, _, newSOPIN *secure.Secret) error {
	b.setSOPINCalls++
	if b.setSOPINErr != nil {
		return b.setSOPINErr
	}
	b.storedSOPIN = pintest.String(ctx, newSOPIN)
	b.soPINSet = true
	return nil
}

func (b *stubPINBackend) SetUserPIN(ctx context.Context, _, newUserPIN *secure.Secret) error {
	b.setUserPINCalls++
	b.storedUserPIN = pintest.String(ctx, newUserPIN)
	b.userPINSet = true
	return nil
}

func (b *stubPINBackend) ChangeSOPIN(_ context.Context, _, _ *secure.Secret) error   { return nil }
func (b *stubPINBackend) ChangeUserPIN(_ context.Context, _, _ *secure.Secret) error { return nil }

func (b *stubPINBackend) VerifySOPIN(ctx context.Context, sealed *secure.Secret) error {
	p := pintest.String(ctx, sealed)
	b.verifyCalls++
	if b.verifyErr != nil {
		return b.verifyErr
	}
	if p != b.storedSOPIN {
		return pin.ErrPINInvalid
	}
	return nil
}

func (b *stubPINBackend) VerifyUserPIN(_ context.Context, _ *secure.Secret) error { return nil }
func (b *stubPINBackend) IsInitialized() bool                                     { return b.soPINSet }
func (b *stubPINBackend) SOPINSet() bool                                          { return b.soPINSet }
func (b *stubPINBackend) UserPINSet() bool                                        { return b.userPINSet }
func (b *stubPINBackend) GetLockoutStatus() *pin.LockoutStatus                    { return nil }
func (b *stubPINBackend) ResetLockout(_ context.Context, _ *secure.Secret) error  { return nil }

var _ pin.PINBackend = (*stubPINBackend)(nil)

// TestGRPC_BarrierInitialize_PersistsPINs verifies that the BarrierInitialize
// gRPC handler forwards SoPin and UserPin to the configured pin.PINBackend
// before invoking the barrier service.
func TestGRPC_BarrierInitialize_PersistsPINs(t *testing.T) {
	barrierSvc := newMockBarrierService()
	backend := newStubPINBackend()

	client, cleanup := startTestServerWithAll(t, newMockKVService(), newMockAdminService(),
		WithBarrierService(barrierSvc),
		WithPINBackend(backend))
	defer cleanup()

	_, err := client.BarrierInitialize(context.Background(), &pb.BarrierInitializeRequest{
		Secret:  []byte("s"),
		SoPin:   "so-1234",
		UserPin: "u-5678",
	})
	if err != nil {
		t.Fatalf("BarrierInitialize: %v", err)
	}
	if !backend.SOPINSet() || backend.storedSOPIN != "so-1234" {
		t.Fatalf("SO PIN not persisted: set=%v stored=%q", backend.SOPINSet(), backend.storedSOPIN)
	}
	if !backend.UserPINSet() || backend.storedUserPIN != "u-5678" {
		t.Fatalf("User PIN not persisted: set=%v stored=%q", backend.UserPINSet(), backend.storedUserPIN)
	}
}
