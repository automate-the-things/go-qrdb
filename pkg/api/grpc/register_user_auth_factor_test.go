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
)

// TestWithRegisterUserAuthFactorService_RegistersSeparateService proves the
// option causes RegisterService to additionally register the standalone
// qrdb.v1.UserAuthFactorService alongside qrdb.v1.QRDBService — the wiring
// path composers (go-quicbaas) use to expose the user-login factor surface
// with a single RegisterService call.
func TestWithRegisterUserAuthFactorService_RegistersSeparateService(t *testing.T) {
	grpcSrv := grpc.NewServer()
	defer grpcSrv.Stop()

	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterUserAuthFactorService(newMockUserAuthFactorSvc()),
	)

	info := grpcSrv.GetServiceInfo()
	if _, ok := info["qrdb.v1.UserAuthFactorService"]; !ok {
		t.Fatalf("qrdb.v1.UserAuthFactorService must be registered; got services: %v", serviceNames(info))
	}
	if _, ok := info["qrdb.v1.QRDBService"]; !ok {
		t.Fatalf("qrdb.v1.QRDBService must still be registered; got services: %v", serviceNames(info))
	}
}

// TestWithRegisterUserAuthFactorService_NilServiceSkipsRegistration proves a
// nil servicer (or an omitted option) leaves the separate service
// unregistered so callers receive the transport's Unimplemented handling
// instead of a nil-receiver panic.
func TestWithRegisterUserAuthFactorService_NilServiceSkipsRegistration(t *testing.T) {
	grpcSrv := grpc.NewServer()
	defer grpcSrv.Stop()

	RegisterService(grpcSrv, newMockKVService(), newMockAdminService(),
		WithRegisterUserAuthFactorService(nil),
	)

	if _, ok := grpcSrv.GetServiceInfo()["qrdb.v1.UserAuthFactorService"]; ok {
		t.Fatal("nil servicer must not register qrdb.v1.UserAuthFactorService")
	}
}

// serviceNames flattens the registered gRPC service map keys for failure
// messages.
func serviceNames(info map[string]grpc.ServiceInfo) []string {
	names := make([]string, 0, len(info))
	for name := range info {
		names = append(names, name)
	}
	return names
}
