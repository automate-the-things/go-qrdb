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

// module_derived_gate_test.go covers the authorization of methods derived
// from ServiceModule.RegisterGRPC onto QUIC (row module-single-descriptor,
// review findings #2496): the exact descriptor permission is enforced, an SO
// permission keeps its dual-factor gate and its PIN carrier, and a method the
// QUIC wire cannot carry fails construction.

package quic

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// derivedRekeyMethod reuses the identity of the real
// qrdb.v1.QRDBService/BarrierRekeyStart RPC so its (qrdb.v1.permission)
// option, seal:rekey, resolves through the global proto registry.
const derivedRekeyMethod = "/qrdb.v1.QRDBService/BarrierRekeyStart"

// rekeyProjectionDesc is a hand-built handler under derivedRekeyMethod: it
// records the so_pin it decoded and flips called, so a test can tell the
// module handler (not the built-in barrier.RekeyStart) was reached.
func rekeyProjectionDesc(called *atomic.Bool) *grpc.ServiceDesc {
	return &grpc.ServiceDesc{
		ServiceName: "qrdb.v1.QRDBService",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "BarrierRekeyStart",
			Handler: func(_ any, _ context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				var req pb.BarrierRekeyStartRequest
				if err := dec(&req); err != nil {
					return nil, err
				}
				called.Store(true)
				return &pb.BarrierQuorumRound{}, nil
			},
		}},
	}
}

// requireSOGated fails the test unless method's descriptor permission is one
// the SO gate covers, so the tests below cannot pass vacuously.
func requireSOGated(t *testing.T, method string) permission.Permission {
	t.Helper()
	perm, ok := authmw.LookupGRPCFromDescriptor(method)
	if !ok {
		t.Fatalf("%s has no (qrdb.v1.permission) option", method)
	}
	if _, gated := authmw.SOPermissions[perm]; !gated {
		t.Fatalf("%s permission %s is not SO-gated", method, perm)
	}
	return perm
}

// newServerPanic returns what NewServer panicked with, or nil.
func newServerPanic(t *testing.T, modules ...apimodule.ServiceModule) (r any) {
	t.Helper()
	bundle := generateIntegrationTLS(t)
	defer func() { r = recover() }()
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0",
		WithTLS(bundle.serverCfg),
		WithServiceModules(modules),
	)
	srv.Stop()
	return nil
}

// TestDerivedQUICPublicSOMethodPanics: a public declaration on a method whose
// descriptor permission needs the Security Officer would skip the SO gate on
// QUIC while gRPC still enforces it; construction refuses the conflict
// (#2496 finding 1).
func TestDerivedQUICPublicSOMethodPanics(t *testing.T) {
	perm := requireSOGated(t, derivedRekeyMethod)
	var called atomic.Bool
	module := &grpcOnlyModule{
		descs:         []*grpc.ServiceDesc{rekeyProjectionDesc(&called)},
		publicMethods: []string{derivedRekeyMethod},
	}
	r := newServerPanic(t, module)
	if r == nil {
		t.Fatal("NewServer must panic when a module declares an SO-gated method public")
	}
	msg := fmt.Sprint(r)
	for _, want := range []string{derivedRekeyMethod, string(perm), "Security Officer"} {
		if !strings.Contains(msg, want) {
			t.Errorf("panic %q does not name %q", msg, want)
		}
	}
}

// TestDerivedQUICSOMethodCarriesThePIN: a derived SO-gated method reads the
// SO PIN from its request's so_pin field, so an officer with a valid PIN is
// served with the gate on, and the gate still refuses a missing PIN and a
// caller without the SO role (#2496 finding 2).
func TestDerivedQUICSOMethodCarriesThePIN(t *testing.T) {
	requireSOGated(t, derivedRekeyMethod)
	officer := authtest.SOIdentity(soTestTenant, "officer")
	token := authtest.GrantedNonSOIdentity(soTestTenant, "token", permission.SealRekey)
	cases := []struct {
		name   string
		pin    string
		status uint16
		served bool
	}{
		{"officer with PIN is served", soTestPIN, wire.StatusOK, true},
		{"officer without PIN is refused", "", wire.StatusUnauthenticated, false},
		{"officer with wrong PIN is refused", "wrong", wire.StatusUnauthenticated, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Bool
			module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{rekeyProjectionDesc(&called)}}
			f := newSOFixture(t, true, WithServiceModules([]apimodule.ServiceModule{module}))
			f.caller.Set(officer)
			payload := mustMarshal(t, &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, SoPin: tc.pin})
			status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, derivedRekeyMethod, payload)
			if status != tc.status {
				t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(tc.status))
			}
			if called.Load() != tc.served {
				t.Fatalf("handler reached = %v, want %v", called.Load(), tc.served)
			}
		})
	}
	t.Run("authorized non-SO caller is refused", func(t *testing.T) {
		var called atomic.Bool
		module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{rekeyProjectionDesc(&called)}}
		f := newSOFixture(t, true, WithServiceModules([]apimodule.ServiceModule{module}))
		f.caller.Set(token)
		payload := mustMarshal(t, &pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, SoPin: soTestPIN})
		if status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, derivedRekeyMethod, payload); status != wire.StatusPermissionDenied {
			t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(wire.StatusPermissionDenied))
		}
		if called.Load() {
			t.Fatal("a non-SO caller reached the derived SO-gated handler")
		}
	})
}

// TestDerivedQUICMethodOverFrameLimitPanics: a derived method whose full
// name exceeds wire.MaxMethodLen could never be sent or decoded on QUIC;
// construction names the method and the limit (#2496 finding 3).
func TestDerivedQUICMethodOverFrameLimitPanics(t *testing.T) {
	var called atomic.Bool
	desc := noPermissionDesc(&called)
	desc.ServiceName = "testmodule.v1." + strings.Repeat("W", wire.MaxMethodLen)
	module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{desc}}
	r := newServerPanic(t, module)
	if r == nil {
		t.Fatal("NewServer must panic when a derived method name exceeds the QUIC frame limit")
	}
	msg := fmt.Sprint(r)
	fullMethod := "/" + desc.ServiceName + "/Version"
	for _, want := range []string{fullMethod, fmt.Sprintf("limit of %d bytes", wire.MaxMethodLen)} {
		if !strings.Contains(msg, want) {
			t.Errorf("panic %q does not contain %q", msg, want)
		}
	}
}


// TestDerivedQUICStreamOverFrameLimitPanics: a server-streaming method is
// projected onto the same frame key, so the same limit fails construction.
func TestDerivedQUICStreamOverFrameLimitPanics(t *testing.T) {
	var called atomic.Bool
	desc := streamingDesc(1, nil, &called)
	desc.ServiceName = "testmodule.v1." + strings.Repeat("W", wire.MaxMethodLen)
	module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{desc}}
	r := newServerPanic(t, module)
	if r == nil {
		t.Fatal("NewServer must panic when a derived stream method name exceeds the QUIC frame limit")
	}
	msg := fmt.Sprint(r)
	fullMethod := "/" + desc.ServiceName + "/Watch"
	for _, want := range []string{fullMethod, fmt.Sprintf("limit of %d bytes", wire.MaxMethodLen)} {
		if !strings.Contains(msg, want) {
			t.Errorf("panic %q does not contain %q", msg, want)
		}
	}
}

// TestDerivedQUICMethodAtFrameLimitRegisters: a name of exactly
// wire.MaxMethodLen bytes is within the limit and registers.
func TestDerivedQUICMethodAtFrameLimitRegisters(t *testing.T) {
	var called atomic.Bool
	desc := noPermissionDesc(&called)
	prefix := "testmodule.v1."
	desc.ServiceName = prefix + strings.Repeat("W", wire.MaxMethodLen-len("/"+prefix+"/Version"))
	fullMethod := "/" + desc.ServiceName + "/Version"
	if len(fullMethod) != wire.MaxMethodLen {
		t.Fatalf("test method is %d bytes, want %d", len(fullMethod), wire.MaxMethodLen)
	}
	module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{desc}, publicMethods: []string{fullMethod}}
	if r := newServerPanic(t, module); r != nil {
		t.Fatalf("NewServer panicked on a method at the frame limit: %v", r)
	}
}

// TestDerivedQUICPutRequiresExactlyKVPut: the derived Put carries the
// descriptor's kv:put, and an authenticated caller holding only kv:get is
// refused before the handler runs, while a kv:put holder is served (#2496
// finding 4).
func TestDerivedQUICPutRequiresExactlyKVPut(t *testing.T) {
	const method = "/qrdb.v1.QRDBService/Put"
	cases := []struct {
		name   string
		grant  permission.Permission
		status uint16
		served bool
	}{
		{"read grant only is refused", permission.KVGet, wire.StatusPermissionDenied, false},
		{"write grant is served", permission.KVPut, wire.StatusOK, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var called atomic.Bool
			module := &grpcOnlyModule{descs: []*grpc.ServiceDesc{putProjectionDesc(&called)}}
			f := newSOFixture(t, false, WithServiceModules([]apimodule.ServiceModule{module}))
			f.caller.Set(authtest.GrantedNonSOIdentity(soTestTenant, "client", tc.grant))
			payload := mustMarshal(t, &pb.PutRequest{Key: "k", Value: []byte("v")})
			status, _ := credentialE2ERoundTrip(t, f.addr, f.clientCfg, method, payload)
			if status != tc.status {
				t.Fatalf("status = %s, want %s", wire.StatusName(status), wire.StatusName(tc.status))
			}
			if called.Load() != tc.served {
				t.Fatalf("handler reached = %v, want %v", called.Load(), tc.served)
			}
		})
	}
}
