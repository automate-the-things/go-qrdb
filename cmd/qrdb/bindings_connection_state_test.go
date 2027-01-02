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

//go:build !integration

// Tests of the connection state the ConnectionBinding, the connection manager and
// the ConfigBinding report.
package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

// ===========================================================================
// bindings.go — IsConnected and Disconnect through the connection manager
// ===========================================================================

func TestConnectionBinding_IsConnected_WithManager_NoActiveConn(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	m := newTestConnectionManager(t)
	conn.SetManager(m)

	// No active connection in manager → IsConnected returns false.
	if conn.IsConnected() {
		t.Fatal("expected IsConnected()=false when manager has no active connection")
	}
	// ... and loadClient reports NotConnectedError.
	_, err := conn.loadClient()
	var nce *NotConnectedError
	if !errors.As(err, &nce) {
		t.Fatalf("expected *NotConnectedError from loadClient, got %T: %v", err, err)
	}
}

func TestConnectionBinding_IsConnected_WithManager_HasActiveConn(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	m := newTestConnectionManager(t)
	conn.SetManager(m)

	mockCl, err := newTestConnectionBinding(t, newMockKVService(), newMockAdminService()).loadClient()
	if err != nil {
		t.Fatalf("loadClient: %v", err)
	}
	m.connections.Store("active-1", &managedConnection{
		profile: ConnectionProfile{ID: "active-1", Type: connectionTypeExternal},
		client:  mockCl,
	})
	m.activeID.Store("active-1")

	if !conn.IsConnected() {
		t.Fatal("expected IsConnected()=true when manager has active connection")
	}
	cl, err := conn.loadClient()
	if err != nil {
		t.Fatalf("loadClient via manager: %v", err)
	}
	if cl != mockCl {
		t.Fatal("expected loadClient to return the manager's active client")
	}
}

func TestConnectionManager_Disconnect_WithEmbeddedServer(t *testing.T) {
	m := newTestConnectionManager(t)

	log := testLogger(t)
	conn := NewConnectionBinding(log)
	mc := &managedConnection{
		profile: ConnectionProfile{ID: "emb-disc", Type: connectionTypeEmbedded},
		server:  NewEmbeddedServerBinding(log, conn, nil),
	}
	mc.storeState(ConnectionState{ProfileID: "emb-disc", Status: connectionStatusError})
	m.connections.Store("emb-disc", mc)

	if err := m.Disconnect("emb-disc"); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if _, ok := m.connections.Load("emb-disc"); ok {
		t.Fatal("expected Disconnect to remove the embedded connection")
	}
}

// ---------------------------------------------------------------------------
// bindings.go - Disconnect with connected client
// ---------------------------------------------------------------------------

func TestConnectionBinding_Disconnect_ClearsClient(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), newMockAdminService())
	if !conn.IsConnected() {
		t.Fatal("expected IsConnected() == true before Disconnect")
	}
	if err := conn.Disconnect(); err != nil {
		t.Fatalf("Disconnect: %v", err)
	}
	if conn.IsConnected() {
		t.Fatal("expected IsConnected() == false after Disconnect")
	}
}

// ---------------------------------------------------------------------------
// ConnectionBinding.shutdown with client
// ---------------------------------------------------------------------------

func TestConnectionBinding_Shutdown_ClosesConnectedClient(t *testing.T) {
	conn := newTestConnectionBinding(t, newMockKVService(), newMockAdminService())
	// Calling shutdown should close the client without panicking.
	conn.shutdown(context.Background())
}

// ---------------------------------------------------------------------------
// ConnectionBinding.GetVersion
// ---------------------------------------------------------------------------

func TestConnectionBinding_GetVersion_ContainsExpectedKeys(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	v := conn.GetVersion()
	if _, ok := v["version"]; !ok {
		t.Error("expected 'version' key in GetVersion result")
	}
	if _, ok := v["gitCommit"]; !ok {
		t.Error("expected 'gitCommit' key in GetVersion result")
	}
	if _, ok := v["buildDate"]; !ok {
		t.Error("expected 'buildDate' key in GetVersion result")
	}
}

func TestConnectionBinding_GetVersion_HasThreeKeys(t *testing.T) {
	conn := NewConnectionBinding(testLogger(t))
	v := conn.GetVersion()
	if len(v) != 3 {
		t.Fatalf("expected 3 keys in GetVersion result, got %d: %v", len(v), v)
	}
}

// ===========================================================================
// bindings_connection_manager.go — resolveDataDir, connectExternal
// ===========================================================================

func TestResolveDataDir_Empty(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	result := resolveDataDir("")
	if !strings.Contains(result, "qrdb") {
		t.Fatalf("expected 'qrdb' in default data dir path: %q", result)
	}
}

func TestResolveDataDir_AbsolutePath(t *testing.T) {
	dir := t.TempDir()
	if got := resolveDataDir(dir + "/./sub/.."); got != dir {
		t.Fatalf("resolveDataDir = %q, want %q", got, dir)
	}
}

func TestResolveDataDir_TildeExpansion(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if got, want := resolveDataDir("~/qrdb-data"), filepath.Join(home, "qrdb-data"); got != want {
		t.Fatalf("resolveDataDir = %q, want %q", got, want)
	}
}

func TestResolveDataDir_WithSubPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if got, want := resolveDataDir("~/a/b/../c"), filepath.Join(home, "a", "c"); got != want {
		t.Fatalf("resolveDataDir = %q, want %q", got, want)
	}
}

// TestConnectionManager_ConnectEmbedded_FeatureDisabled is in
// embedded_disabled_test.go.

func TestConnectionManager_Connect_ExternalNilConfig(t *testing.T) {
	// SaveProfile validates External != nil, so we inject the profile
	// directly into the manager's in-memory slice to reach the
	// connectExternal path with a nil External config.
	m := newTestConnectionManager(t)
	m.mu.Lock()
	m.profiles = append(m.profiles, ConnectionProfile{
		ID:       "ext-nil",
		Name:     "ExtNil",
		Type:     "external",
		External: nil, // deliberately nil to trigger connectExternal error path
	})
	m.mu.Unlock()

	state, err := m.Connect("ext-nil")
	if err != nil {
		t.Fatalf("Connect should not return direct error: %v", err)
	}
	if state == nil {
		t.Fatal("expected non-nil state")
	}
	if state.Status != connectionStatusError {
		t.Fatalf("expected error state, got %q", state.Status)
	}
}

// ===========================================================================
// bindings_config.go — Initialized when connected via client
// TestConfigBinding_Initialized_WhenNoConfig is in embedded_disabled_test.go.
// ===========================================================================

func TestConfigBinding_Initialized_WithConnectedBinding(t *testing.T) {
	log := testLogger(t)
	// Create a ConnectionBinding with an actual connected client.
	conn := newTestConnectionBinding(t, newMockKVService(), newMockAdminService())
	esb := NewEmbeddedServerBinding(log, conn, nil)
	cb := NewConfigBinding(log, esb, conn)

	// With a connected client, Initialized should return true.
	resp := cb.Initialized()
	if resp == nil {
		t.Fatal("expected non-nil ConfigInitializedResponse")
	}
	if !resp.Initialized {
		t.Fatal("expected Initialized=true when client is connected")
	}
}
