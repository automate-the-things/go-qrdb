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
	"context"
	"errors"
	"testing"
)

// TestEmbeddedConnector_ConnectOnClosed verifies Connect on closed connector returns error.
func TestEmbeddedConnector_ConnectOnClosed(t *testing.T) {
	cfg := &DSNConfig{
		Scheme:   SchemeEmbedded,
		Backend:  "memory",
		Database: "closedtest",
	}
	c := NewEmbeddedConnector(cfg)

	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	_, err := c.Connect(context.Background())
	if err == nil {
		t.Fatal("expected error for closed connector")
	}
	var cce *ConnectorClosedError
	if !errors.As(err, &cce) {
		t.Errorf("expected *ConnectorClosedError, got %T: %v", err, err)
	}
}

// TestEmbeddedConnector_CloseIsIdempotent verifies double Close does not error.
func TestEmbeddedConnector_CloseIsIdempotent(t *testing.T) {
	cfg := &DSNConfig{
		Scheme:   SchemeEmbedded,
		Backend:  "memory",
		Database: "idempotenttest",
	}
	c := NewEmbeddedConnector(cfg)

	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close (should be idempotent): %v", err)
	}
}

// TestEmbeddedConnector_MultipleConnectsShareEngine verifies same engine is reused.
func TestEmbeddedConnector_MultipleConnectsShareEngine(t *testing.T) {
	cfg := &DSNConfig{
		Scheme:   SchemeEmbedded,
		Backend:  "memory",
		Database: "sharedtest",
	}
	c := NewEmbeddedConnector(cfg)
	defer func() { _ = c.Close() }()

	conn1, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("first Connect: %v", err)
	}
	defer func() { _ = conn1.Close() }()

	conn2, err := c.Connect(context.Background())
	if err != nil {
		t.Fatalf("second Connect: %v", err)
	}
	defer func() { _ = conn2.Close() }()

	// Both connections should use the same engine.
	ec1, ok1 := conn1.(*embeddedConn)
	ec2, ok2 := conn2.(*embeddedConn)
	if !ok1 || !ok2 {
		t.Fatal("expected *embeddedConn")
	}
	if ec1.engine != ec2.engine {
		t.Error("expected both connections to share the same GMS engine")
	}
}

// TestEmbeddedConnector_Driver verifies Driver() returns a Driver instance.
func TestEmbeddedConnector_Driver(t *testing.T) {
	cfg := &DSNConfig{
		Scheme:   SchemeEmbedded,
		Backend:  "memory",
		Database: "drivertest",
	}
	c := NewEmbeddedConnector(cfg)
	d := c.Driver()
	if d == nil {
		t.Fatal("expected non-nil driver")
	}
	if _, ok := d.(*Driver); !ok {
		t.Errorf("expected *Driver, got %T", d)
	}
}
