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

package database

// The tests of the connection symbols unit 2b of #923 keeps for their
// callers in pkg/service and pkg/api/dbwire, as they are on main. Unit 2c/7
// removes this file together with the symbols and their callers
// (docs/plans/923.md "### Sub-units").

import (
	"context"
	"errors"
	"testing"
)

func TestDatabaseConnectionConfig_Validate(t *testing.T) {
	tests := []struct {
		name    string
		cfg     DatabaseConnectionConfig
		wantErr bool
	}{
		{"grpc", DatabaseConnectionConfig{Transport: "grpc", Address: "localhost:9090"}, false},
		{"unix", DatabaseConnectionConfig{Transport: "unix", Address: "/var/run/qrdb.sock"}, false},
		{"missing transport", DatabaseConnectionConfig{Transport: " ", Address: "localhost:9090"}, true},
		{"missing address", DatabaseConnectionConfig{Transport: "grpc", Address: ""}, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if !tt.wantErr {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			var connErr *ConnectionRequiredError
			if !errors.As(err, &connErr) {
				t.Fatalf("Validate() = %T %v, want *ConnectionRequiredError", err, err)
			}
			if connErr.Error() == "" {
				t.Fatal("ConnectionRequiredError.Error() is empty")
			}
		})
	}
}

func TestManager_UpdateConnection_NotFound(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	err := mgr.UpdateConnection("nonexistent", conn)
	var notFoundErr *NotFoundError
	if !errors.As(err, &notFoundErr) {
		t.Fatalf("UpdateConnection() error = %T %v, want *NotFoundError", err, err)
	}
}

func TestManager_UpdateConnection_InvalidConfig(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.Create(validMemoryConfig("conn-invalid-db")); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	err := mgr.UpdateConnection("conn-invalid-db", &DatabaseConnectionConfig{Transport: "grpc", Address: ""})
	var connErr *ConnectionRequiredError
	if !errors.As(err, &connErr) {
		t.Fatalf("UpdateConnection() error = %T %v, want *ConnectionRequiredError", err, err)
	}
}

func TestManager_UpdateConnection_Success(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	if _, err := mgr.Create(validMemoryConfig("conn-update-db")); err != nil {
		t.Fatalf("Create() returned unexpected error: %v", err)
	}

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	if err := mgr.UpdateConnection("conn-update-db", conn); err != nil {
		t.Fatalf("UpdateConnection() returned unexpected error: %v", err)
	}

	db, err := mgr.Get("conn-update-db")
	if err != nil {
		t.Fatalf("Get() returned unexpected error: %v", err)
	}
	info := db.Info()
	if info.Connection == nil || info.Connection.Transport != "grpc" {
		t.Fatalf("Info().Connection = %+v, want transport grpc", info.Connection)
	}

	// nil clears the connection and is accepted.
	if err := mgr.UpdateConnection("conn-update-db", nil); err != nil {
		t.Fatalf("UpdateConnection(nil) returned unexpected error: %v", err)
	}
	if got := db.Info().Connection; got != nil {
		t.Fatalf("Info().Connection = %+v after UpdateConnection(nil), want nil", got)
	}
}

func TestManager_UpdateConnectionForTenant(t *testing.T) {
	mgr := newTestManager(t)
	defer func() { _ = mgr.Close() }()

	ctxA := tenantContext("tenant-a")
	if _, err := mgr.CreateForTenant(ctxA, validMemoryConfig("conn-tenant-db")); err != nil {
		t.Fatalf("CreateForTenant() error = %v", err)
	}

	conn := &DatabaseConnectionConfig{Transport: "grpc", Address: "127.0.0.1:9090"}
	if err := mgr.UpdateConnectionForTenant(ctxA, "conn-tenant-db", conn); err != nil {
		t.Fatalf("UpdateConnectionForTenant() error = %v", err)
	}

	// Another tenant's database, a missing one and a context with no
	// tenant are each answered as missing.
	for _, tc := range []struct {
		name string
		ctx  context.Context
		db   string
	}{
		{"cross tenant", tenantContext("tenant-b"), "conn-tenant-db"},
		{"not found", ctxA, "nonexistent-db"},
		{"no tenant", context.Background(), "conn-tenant-db"},
	} {
		err := mgr.UpdateConnectionForTenant(tc.ctx, tc.db, conn)
		var notFound *NotFoundError
		if !errors.As(err, &notFound) {
			t.Fatalf("%s: UpdateConnectionForTenant() = %T %v, want *NotFoundError", tc.name, err, err)
		}
	}
}
