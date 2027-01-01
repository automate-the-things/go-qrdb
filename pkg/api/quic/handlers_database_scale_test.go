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

// Guard and validation tests for the database-scale handler. Scaling changes a
// database's replication factor, so every rejection here happens BEFORE the
// service is reached -- a malformed request must not become a partial
// membership change.

package quic

import (
	"context"
	"errors"
	"testing"
)

// TestHandleDatabaseScaleRefusesWithoutAService covers the nil-service guard.
func TestHandleDatabaseScaleRefusesWithoutAService(t *testing.T) {
	s := &Server{}

	raw, err := s.handleDatabaseScale(context.Background(), []byte(`{"name":"db1","target_replicas":3}`))
	if err == nil {
		t.Fatal("handleDatabaseScale must fail with no database service")
	}
	var want *ServiceNotConfiguredError
	if !errors.As(err, &want) {
		t.Fatalf("error = %v (%T), want *ServiceNotConfiguredError", err, err)
	}
	if want.Service != "database" {
		t.Errorf("Service = %q, want %q", want.Service, "database")
	}
	if raw != nil {
		t.Error("a refused scale must return no payload")
	}
}

// TestHandleDatabaseUpdateBarrierRefusesWithoutAService is the same guard on
// the sibling handler, which shares the service and the failure mode.
func TestHandleDatabaseUpdateBarrierRefusesWithoutAService(t *testing.T) {
	s := &Server{}

	raw, err := s.handleDatabaseUpdateBarrier(context.Background(), []byte(`{"name":"db1"}`))
	if err == nil {
		t.Fatal("handleDatabaseUpdateBarrier must fail with no database service")
	}
	var want *ServiceNotConfiguredError
	if !errors.As(err, &want) {
		t.Fatalf("error = %v (%T), want *ServiceNotConfiguredError", err, err)
	}
	if raw != nil {
		t.Error("a refused update must return no payload")
	}
}
