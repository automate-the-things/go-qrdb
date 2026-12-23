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

package unix

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// The registration doubles below satisfy their interfaces by embedding them:
// Start only hands each to the gRPC registration, and no RPC is made, so a
// method reached by mistake panics on the nil embedded interface rather than
// answering with an invented result.
type (
	registerDEKSvc            struct{ service.DEKServicer }
	registerPolicySvc         struct{ service.PolicyServicer }
	registerUserAuthFactorSvc struct {
		service.UserAuthFactorServicer
	}
	registerAuthFactorSvc struct{ service.AuthFactorServicer }
	registerLockSvc       struct{ service.LockServicer }
	registerRegistry      struct{ service.Registry }
	registerCeremonyCA    struct{ ceremony.CeremonyCA }
)

// TestStart_RegistersEveryOptionalService: a server given the DEK, user
// auth-factor, auth-factor and lock services, a service registry and a
// ceremony CA stores each option and starts with every one registered.
func TestStart_RegistersEveryOptionalService(t *testing.T) {
	dek, uaf, af := &registerDEKSvc{}, &registerUserAuthFactorSvc{}, &registerAuthFactorSvc{}
	lock, reg, ca := &registerLockSvc{}, &registerRegistry{}, &registerCeremonyCA{}
	policy := &registerPolicySvc{}
	srv := NewServer(newMockKVService(), &mockAdminService{}, tempSocketPath(t),
		WithDEKService(dek),
		WithPolicyService(policy),
		WithUserAuthFactorService(uaf),
		WithAuthFactorService(af),
		WithLock(lock),
		WithServiceRegistry(reg),
		WithCeremonyCA(ca),
		WithTLS(selfSignedTLSConfig(t)))
	if srv.dekSvc != dek || srv.policySvc != policy || srv.userAuthFactorSvc != uaf || srv.authFactorSvc != af ||
		srv.lockSvc != lock || srv.registry != reg || srv.ceremonyCA != ca {
		t.Fatal("an option did not set its field")
	}
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	srv.Stop()
}

// TestStart_RefusesAnUnusableSocketPath: a socket path that names a
// non-empty directory cannot be cleared, and one longer than a Unix socket
// address holds cannot be bound; both fail Start with *StartError and leave no listener.
func TestStart_RefusesAnUnusableSocketPath(t *testing.T) {
	dir := t.TempDir()
	occupied := filepath.Join(dir, "occupied")
	if err := os.MkdirAll(filepath.Join(occupied, "child"), 0o700); err != nil {
		t.Fatal(err)
	}
	long := filepath.Join(dir, strings.Repeat("x", 200))
	for name, path := range map[string]string{
		"a non-empty directory":   occupied,
		"a path too long to bind": long,
	} {
		srv := NewServer(newMockKVService(), &mockAdminService{}, path, WithTLS(selfSignedTLSConfig(t)))
		err := srv.Start()
		var start *StartError
		if !errors.As(err, &start) || start.SocketPath != path {
			t.Fatalf("%s: Start = %v, want *StartError", name, err)
		}
		if srv.listener != nil {
			t.Fatalf("%s: a listener was left after a failed Start", name)
		}
	}
}
