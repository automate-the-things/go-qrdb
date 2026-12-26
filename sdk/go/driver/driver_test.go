//go:build qrdb_sql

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

package driver

import (
	"errors"
	"testing"
)

// TestDriver_OpenConnector_Network_REST verifies OpenConnector returns NetworkConnector for REST.
func TestDriver_OpenConnector_Network_REST(t *testing.T) {
	d := &Driver{}
	connector, err := d.OpenConnector("rest://localhost:63001/mydb")
	if err != nil {
		t.Fatalf("OpenConnector() unexpected error: %v", err)
	}

	nc, ok := connector.(*NetworkConnector)
	if !ok {
		t.Fatalf("expected *NetworkConnector, got %T", connector)
	}
	_ = nc
}

// TestDriver_OpenConnector_Network_GRPC verifies OpenConnector returns NetworkConnector for gRPC.
func TestDriver_OpenConnector_Network_GRPC(t *testing.T) {
	d := &Driver{}
	connector, err := d.OpenConnector("grpc://localhost:50051/mydb")
	if err != nil {
		t.Fatalf("OpenConnector() unexpected error: %v", err)
	}

	nc, ok := connector.(*NetworkConnector)
	if !ok {
		t.Fatalf("expected *NetworkConnector, got %T", connector)
	}
	_ = nc
}

// TestDriver_OpenConnector_InvalidDSN verifies OpenConnector returns error for bad DSN.
func TestDriver_OpenConnector_InvalidDSN(t *testing.T) {
	d := &Driver{}
	_, err := d.OpenConnector("")
	if err == nil {
		t.Fatal("expected error for empty DSN")
	}
	var parseErr *DSNParseError
	if !errors.As(err, &parseErr) {
		t.Errorf("expected *DSNParseError, got %T: %v", err, err)
	}
}

// TestDriver_OpenConnector_UnsupportedScheme verifies OpenConnector returns error for bad scheme.
func TestDriver_OpenConnector_UnsupportedScheme(t *testing.T) {
	d := &Driver{}
	_, err := d.OpenConnector("mysql://localhost/db")
	if err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
	var schemeErr *UnsupportedSchemeError
	if !errors.As(err, &schemeErr) {
		t.Errorf("expected *UnsupportedSchemeError, got %T: %v", err, err)
	}
}

// TestDriver_Open_Embedded verifies Open returns a valid embedded connection.
func TestDriver_Open_Embedded(t *testing.T) {
	d := &Driver{}
	conn, err := d.Open("embedded://memory?database=opentest")
	if err != nil {
		t.Fatalf("Open() unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("expected non-nil connection")
	}
	_ = conn.Close()
}

// TestDriver_Open_InvalidDSN verifies Open returns error for invalid DSN.
func TestDriver_Open_InvalidDSN(t *testing.T) {
	d := &Driver{}
	_, err := d.Open("bad://host/db")
	if err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
}
