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

package lifecycle_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

func TestNilHostError_Error(t *testing.T) {
	err := &lifecycle.NilHostError{}
	if !strings.Contains(err.Error(), "Host") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

func TestNilWatchHubError_Error(t *testing.T) {
	err := &lifecycle.NilWatchHubError{}
	if !strings.Contains(err.Error(), "WatchHub") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

func TestLockServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("lock init failed")
	err := &lifecycle.LockServiceError{Err: inner}
	if !strings.Contains(err.Error(), "lock service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestVectorStorageError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("pebble open")
	err := &lifecycle.VectorStorageError{Err: inner}
	if !strings.Contains(err.Error(), "vector storage") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestVectorServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("vector svc")
	err := &lifecycle.VectorServiceError{Err: inner}
	if !strings.Contains(err.Error(), "vector service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestCeremonyServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("ceremony failed")
	err := &lifecycle.CeremonyServiceError{Err: inner}
	if !strings.Contains(err.Error(), "ceremony service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestTenantServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("tenant failed")
	err := &lifecycle.TenantServiceError{Err: inner}
	if !strings.Contains(err.Error(), "tenant service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestUserServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("user store failed")
	err := &lifecycle.UserServiceError{Err: inner}
	if !strings.Contains(err.Error(), "user service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestRoleServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("role store failed")
	err := &lifecycle.RoleServiceError{Err: inner}
	if !strings.Contains(err.Error(), "role service") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestDatabaseBarrierManagerError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("no system barrier")
	err := &lifecycle.DatabaseBarrierManagerError{Err: inner}
	if !strings.Contains(err.Error(), "database barrier manager") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

// NilSealBarrierError and NilCredentialCoreError carry their message in Error().

func TestNilSealBarrierError_Error(t *testing.T) {
	err := &lifecycle.NilSealBarrierError{}
	if !strings.Contains(err.Error(), "SealBarrier") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

func TestNilCredentialCoreError_Error(t *testing.T) {
	err := &lifecycle.NilCredentialCoreError{}
	if !strings.Contains(err.Error(), "CredentialCoreSvc") {
		t.Errorf("unexpected message: %q", err.Error())
	}
}

// EmbeddingCacheError and EmbeddingProviderError are used by the qrdb_vector
// build of buildEmbeddingAndRAG and must satisfy the error interface.

func TestEmbeddingCacheError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("lru init")
	err := &lifecycle.EmbeddingCacheError{Err: inner}
	if !strings.Contains(err.Error(), "embedding cache") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestEmbeddingProviderError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("provider dial")
	err := &lifecycle.EmbeddingProviderError{Name: "ollama", Err: inner}
	if !strings.Contains(err.Error(), "ollama") {
		t.Errorf("expected provider name in message: %q", err.Error())
	}
	if !strings.Contains(err.Error(), "embedding provider") {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

// The four typed errors below had no test at all. They assert the WHOLE
// message rather than a substring: these carry an interpolated field (a
// backend name, a wrapped cause), and a substring check on the static prefix
// keeps passing when the interpolation is dropped, which is the regression
// worth catching.

func TestUserAuthFactorServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("factor store unavailable")
	err := &lifecycle.UserAuthFactorServiceError{Err: inner}
	want := "lifecycle: user auth-factor service initialization failed: factor store unavailable"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, inner) {
		t.Error("errors.Is must reach the cause through Unwrap")
	}
}

// TestLocalStorageError_ErrorAndUnwrap covers each backend the message can
// name. The backend is interpolated, so a single case would not notice the
// field being dropped from the format.
func TestLocalStorageError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("permission denied")
	for _, backend := range []database.BackendType{
		database.BackendMemory, database.BackendFile, database.BackendPebble,
	} {
		t.Run(string(backend), func(t *testing.T) {
			err := &lifecycle.LocalStorageError{Backend: backend, Err: inner}
			want := "lifecycle: local " + string(backend) + " storage: permission denied"
			if got := err.Error(); got != want {
				t.Errorf("Error() = %q, want %q", got, want)
			}
			if !errors.Is(err, inner) {
				t.Error("errors.Is must reach the cause through Unwrap")
			}
		})
	}
}

// TestUnsupportedLocalBackendError_Error: the backend name is QUOTED, which is
// what makes an empty or whitespace value legible in an operator's log instead
// of vanishing into the sentence.
func TestUnsupportedLocalBackendError_Error(t *testing.T) {
	for _, tc := range []struct {
		backend database.BackendType
		want    string
	}{
		{database.BackendRaft, `lifecycle: unsupported local storage backend "raft"`},
		{"", `lifecycle: unsupported local storage backend ""`},
		{"not a backend", `lifecycle: unsupported local storage backend "not a backend"`},
	} {
		t.Run(string(tc.backend), func(t *testing.T) {
			err := &lifecycle.UnsupportedLocalBackendError{Backend: tc.backend}
			if got := err.Error(); got != tc.want {
				t.Errorf("Error() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestLocalEngineError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("engine refused to open")
	err := &lifecycle.LocalEngineError{Err: inner}
	want := "lifecycle: local engine: engine refused to open"
	if got := err.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
	if !errors.Is(err, inner) {
		t.Error("errors.Is must reach the cause through Unwrap")
	}
}

func TestNilSealStoreError_Error(t *testing.T) {
	if msg := (&lifecycle.NilSealStoreError{}).Error(); !strings.Contains(msg, "seal store") {
		t.Errorf("unexpected message: %q", msg)
	}
}

func TestDEKServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("keyring unavailable")
	err := &lifecycle.DEKServiceError{Err: inner}
	if !strings.Contains(err.Error(), "tenant DEK service") || !strings.Contains(err.Error(), inner.Error()) {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestPolicyServiceError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("resolver unavailable")
	err := &lifecycle.PolicyServiceError{Err: inner}
	if !strings.Contains(err.Error(), "abac policy service") || !strings.Contains(err.Error(), inner.Error()) {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestEmptyVectorDataDirError_Error(t *testing.T) {
	err := &lifecycle.EmptyVectorDataDirError{Backend: database.BackendPebble}
	msg := err.Error()
	if !strings.Contains(msg, "vector storage requires a non-empty data directory") {
		t.Errorf("unexpected message: %q", msg)
	}
	if !strings.Contains(msg, string(database.BackendPebble)) {
		t.Errorf("message does not name the backend: %q", msg)
	}
}

func TestCertStoreError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("transaction service missing")
	err := &lifecycle.CertStoreError{Err: inner}
	if !strings.Contains(err.Error(), "guarded cert store") || !strings.Contains(err.Error(), inner.Error()) {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestClusterMigStoreError_ErrorAndUnwrap(t *testing.T) {
	inner := errors.New("no atomic verbs")
	err := &lifecycle.ClusterMigStoreError{Err: inner}
	if !strings.Contains(err.Error(), "build cluster migration store") || !strings.Contains(err.Error(), inner.Error()) {
		t.Errorf("unexpected message: %q", err.Error())
	}
	if !errors.Is(err, inner) {
		t.Error("Unwrap did not return inner error")
	}
}

func TestClusterMigStoreError_ErrorsAs(t *testing.T) {
	err := errors.Join(errors.New("build services"), &lifecycle.ClusterMigStoreError{Err: errors.New("x")})
	var target *lifecycle.ClusterMigStoreError
	if !errors.As(err, &target) || target.Err.Error() != "x" {
		t.Errorf("errors.As through a wrap = %v, %+v", errors.As(err, &target), target)
	}
}
