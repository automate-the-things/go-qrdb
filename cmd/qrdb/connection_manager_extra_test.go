//go:build !integration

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

package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// Connect — embedded type → FeatureDisabledError stored as error state
// ---------------------------------------------------------------------------

// TestConnectionManager_Connect_Embedded_FeatureDisabled verifies that
// connecting an embedded profile without embedded support returns an error
// state naming the disabled feature, not a Go error. A binary built with
// embedded support connects the same profile.
func TestConnectionManager_Connect_Embedded_FeatureDisabled(t *testing.T) {
	m := newTestConnectionManager(t)
	m.ctx = context.Background()

	p := ConnectionProfile{
		ID:   "emb-test",
		Name: "Embedded Test",
		Type: connectionTypeEmbedded,
		Embedded: &EmbeddedConfig{
			StorageBackend: "memory",
		},
	}
	if err := m.SaveProfile(p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}

	t.Cleanup(func() { m.shutdown(context.Background()) })
	want := ConnectionState{ProfileID: "emb-test", Status: connectionStatusConnected, IsEmbedded: true}
	if !IsEmbeddedAvailable() {
		want.Status, want.Error = connectionStatusError, "qrdb: feature disabled: embedded"
	}

	state, err := m.Connect("emb-test")
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	if state == nil || *state != want {
		t.Fatalf("Connect state = %+v, want %+v", state, want)
	}
}

// missingCAConfig returns an external connection whose CA file does not exist.
// Connecting it fails while the TLS configuration is built, before any dial, so
// the outcome does not depend on what listens at the address.
func missingCAConfig(t *testing.T) *ConnectionConfig {
	t.Helper()
	return &ConnectionConfig{
		Transport: "grpc",
		Address:   "localhost:1",
		CAFile:    filepath.Join(t.TempDir(), "missing-ca.pem"),
	}
}

// requireMissingCAState fails the test unless s is the error state of a
// connect refused because the CA file of p cannot be read.
func requireMissingCAState(t *testing.T, s *ConnectionState, p ConnectionProfile) {
	t.Helper()
	want := "failed to read CA file " + p.External.CAFile
	if s == nil || s.Status != connectionStatusError || !strings.Contains(s.Error, want) {
		t.Fatalf("state = %+v, want status %q with a cause containing %q", s, connectionStatusError, want)
	}
}

// ---------------------------------------------------------------------------
// GetState — after Connect stores a connection
// ---------------------------------------------------------------------------

// TestConnectionManager_GetState_AfterConnect verifies GetState returns the
// stored state for a known connection.
func TestConnectionManager_GetState_AfterConnect(t *testing.T) {
	m := newTestConnectionManager(t)
	m.ctx = context.Background()

	p := ConnectionProfile{
		ID:       "ext-getstate",
		Name:     "External GetState",
		Type:     connectionTypeExternal,
		External: missingCAConfig(t),
	}
	if err := m.SaveProfile(p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}
	// A saved profile that was never connected has no state.
	if s := m.GetState("ext-getstate"); s != nil {
		t.Fatalf("GetState before Connect = %+v, want nil", s)
	}

	// A failed connect is reported in the state, which GetState then returns.
	state, err := m.Connect("ext-getstate")
	if err != nil || state == nil {
		t.Fatalf("Connect = %+v, %v, want an error state", state, err)
	}
	s := m.GetState("ext-getstate")
	if s == nil || *s != *state {
		t.Fatalf("GetState = %+v, want the state Connect returned: %+v", s, state)
	}
	requireMissingCAState(t, s, p)
}

// ---------------------------------------------------------------------------
// Disconnect — with an active client
// ---------------------------------------------------------------------------

// TestConnectionManager_Disconnect_WithClient verifies Disconnect closes a
// non-nil SDK client.
func TestConnectionManager_Disconnect_WithClient(t *testing.T) {
	m := newTestConnectionManager(t)

	tr, err := embedded.New(&noopKVService{}, newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}

	conn := &managedConnection{
		profile: ConnectionProfile{ID: "with-client-conn", Type: connectionTypeExternal},
		client:  cl,
	}
	conn.storeState(ConnectionState{ProfileID: "with-client-conn", Status: connectionStatusConnected})
	m.connections.Store("with-client-conn", conn)

	if err := m.Disconnect("with-client-conn"); err != nil {
		t.Fatalf("Disconnect with client: %v", err)
	}
	if _, ok := m.connections.Load("with-client-conn"); ok {
		t.Fatal("expected Disconnect to remove the managed connection")
	}
}

// TestConnectionManager_Disconnect_WithNilClient verifies Disconnect works
// when the managed connection exists but has a nil client.
func TestConnectionManager_Disconnect_WithNilClient(t *testing.T) {
	m := newTestConnectionManager(t)

	// Manually store a managed connection with nil client.
	conn := &managedConnection{
		profile: ConnectionProfile{ID: "nil-client-conn", Type: connectionTypeExternal},
	}
	conn.storeState(ConnectionState{ProfileID: "nil-client-conn", Status: connectionStatusConnecting})
	m.connections.Store("nil-client-conn", conn)

	// Disconnect should succeed without panicking.
	if err := m.Disconnect("nil-client-conn"); err != nil {
		t.Fatalf("Disconnect with nil client: %v", err)
	}
	if _, ok := m.connections.Load("nil-client-conn"); ok {
		t.Fatal("expected Disconnect to remove the managed connection")
	}
}

// ---------------------------------------------------------------------------
// startup — loads the profiles and connects those marked auto-connect
// ---------------------------------------------------------------------------

// TestConnectionManager_Startup_EmptyProfiles verifies startup runs without
// panicking when no profiles are saved.
func TestConnectionManager_Startup_EmptyProfiles(t *testing.T) {
	m := newTestConnectionManager(t)
	// startup tries to load profiles and auto-connect — empty dir is fine.
	ctx := context.Background()
	m.startup(ctx)
	if m.ctx != ctx {
		t.Error("expected startup to keep the application context")
	}
	if got := m.ListProfiles(); len(got) != 0 {
		t.Errorf("ListProfiles after startup = %+v, want none", got)
	}
}

// TestConnectionManager_Startup_WithProfile verifies startup auto-connects
// saved profiles. A profile that fails to connect is skipped gracefully.
func TestConnectionManager_Startup_WithProfile(t *testing.T) {
	m := newTestConnectionManager(t)

	p := ConnectionProfile{
		ID:       "auto-connect-profile",
		Name:     "AutoConnect",
		Type:     connectionTypeExternal,
		External: missingCAConfig(t),
	}
	if err := m.SaveProfile(p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}

	// A fresh manager's startup loads the saved profile from disk, then
	// attempts auto-connect and logs a warning for the failure.
	m2 := NewConnectionManagerBinding(testLogger(t))
	m2.startup(context.Background())
	profiles := m2.ListProfiles()
	if len(profiles) != 1 || profiles[0].ID != p.ID {
		t.Fatalf("expected startup to load profile %q, got %+v", p.ID, profiles)
	}
	requireMissingCAState(t, m2.GetState(p.ID), p)
}

// ---------------------------------------------------------------------------
// shutdown — disconnects every connection
// ---------------------------------------------------------------------------

// TestConnectionManager_Shutdown_NoConnections verifies shutdown completes
// when no connections are active, and keeps the saved profiles.
func TestConnectionManager_Shutdown_NoConnections(t *testing.T) {
	m := newTestConnectionManager(t)
	p := ConnectionProfile{
		ID:       "never-connected",
		Name:     "Never Connected",
		Type:     connectionTypeExternal,
		External: &ConnectionConfig{Transport: "grpc", Address: "localhost:1"},
	}
	if err := m.SaveProfile(p); err != nil {
		t.Fatalf("SaveProfile: %v", err)
	}
	m.shutdown(context.Background())
	if got := m.ListProfiles(); len(got) != 1 || got[0].ID != p.ID {
		t.Errorf("ListProfiles after shutdown = %+v, want the saved profile", got)
	}
	if s := m.GetState(p.ID); s != nil {
		t.Errorf("GetState after shutdown = %+v, want nil", s)
	}
}

// TestConnectionManager_Shutdown_WithConnection verifies shutdown disconnects
// stored connections.
func TestConnectionManager_Shutdown_WithConnection(t *testing.T) {
	m := newTestConnectionManager(t)

	conn := &managedConnection{
		profile: ConnectionProfile{ID: "shutdown-conn", Type: connectionTypeExternal},
	}
	conn.storeState(ConnectionState{ProfileID: "shutdown-conn", Status: connectionStatusConnected})
	m.connections.Store("shutdown-conn", conn)

	m.shutdown(context.Background())
	if _, ok := m.connections.Load("shutdown-conn"); ok {
		t.Fatal("expected shutdown to disconnect and remove the connection")
	}
}

// ---------------------------------------------------------------------------
// Connect unsupported type → ProfileValidationError
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// probeBarrierStatus — maps the barrier state to a connection status
// ---------------------------------------------------------------------------

// TestConnectionManager_ProbeBarrierStatus_Error verifies that a failed
// barrier probe returns connectionStatusConnected (optimistic fallback).
func TestConnectionManager_ProbeBarrierStatus_Error(t *testing.T) {
	m := newTestConnectionManager(t)
	m.ctx = context.Background()

	tr, err := embedded.New(&noopKVService{}, newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}

	p := ConnectionProfile{ID: "probe-test", Name: "Probe Test", Type: connectionTypeExternal}
	status := m.probeBarrierStatus(cl, p)
	// The transport has no barrier service, so the probe itself fails.
	if status != connectionStatusConnected {
		t.Errorf("status = %q, want %q", status, connectionStatusConnected)
	}
}

// TestConnectionManager_ProbeBarrierStatus_ServiceErrorAssumesConnected
// requires a barrier probe that fails for any reason but a sealed barrier
// to report the profile as connected.
func TestConnectionManager_ProbeBarrierStatus_ServiceErrorAssumesConnected(t *testing.T) {
	m := newTestConnectionManager(t)
	m.ctx = context.Background()

	tr, err := embedded.New(&noopKVService{}, newMockAdminService(),
		embedded.WithBarrierService(&mockBarrierService{
			statusFn: func(context.Context) (*service.BarrierStatusInfo, error) { return nil, errBarrierTest },
		}))
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}

	p := ConnectionProfile{ID: "probe-test", Name: "Probe Test", Type: connectionTypeExternal}
	if status := m.probeBarrierStatus(cl, p); status != connectionStatusConnected {
		t.Errorf("status = %q, want %q", status, connectionStatusConnected)
	}
}

// ---------------------------------------------------------------------------
// ActiveClient — conn.client non-nil path
// ---------------------------------------------------------------------------

// TestConnectionManager_ActiveClient_WithClient verifies ActiveClient returns
// the SDK client when active ID is set and a conn with non-nil client exists.
func TestConnectionManager_ActiveClient_WithClient(t *testing.T) {
	m := newTestConnectionManager(t)

	tr, err := embedded.New(&noopKVService{}, newMockAdminService())
	if err != nil {
		t.Fatalf("embedded.New: %v", err)
	}
	cl, err := sdk.NewClient(tr)
	if err != nil {
		t.Fatalf("sdk.NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })

	conn := &managedConnection{
		profile: ConnectionProfile{ID: "active-client-id", Type: connectionTypeExternal},
		client:  cl,
	}
	conn.storeState(ConnectionState{ProfileID: "active-client-id", Status: connectionStatusConnected})
	m.connections.Store("active-client-id", conn)
	m.activeID.Store("active-client-id")

	got, err := m.ActiveClient()
	if err != nil {
		t.Fatalf("ActiveClient: %v", err)
	}
	if got != cl {
		t.Error("expected the stored SDK client")
	}
}

// TestConnectionManager_ActiveClient_NilClient verifies ActiveClient returns
// NotConnectedError when the stored connection has a nil client.
func TestConnectionManager_ActiveClient_NilClient(t *testing.T) {
	m := newTestConnectionManager(t)

	conn := &managedConnection{
		profile: ConnectionProfile{ID: "nil-cl-id", Type: connectionTypeExternal},
	}
	conn.storeState(ConnectionState{ProfileID: "nil-cl-id", Status: connectionStatusConnecting})
	m.connections.Store("nil-cl-id", conn)
	m.activeID.Store("nil-cl-id")

	_, err := m.ActiveClient()
	if err == nil {
		t.Fatal("expected NotConnectedError for nil client")
	}
	var nce *NotConnectedError
	if !errors.As(err, &nce) {
		t.Fatalf("expected NotConnectedError, got %T: %v", err, err)
	}
}

// TestConnectionManager_Connect_UnsupportedType verifies Connect returns
// ProfileValidationError for an unknown connection type.
func TestConnectionManager_Connect_UnsupportedType(t *testing.T) {
	m := newTestConnectionManager(t)
	m.ctx = context.Background()

	// Bypass validation by directly inserting the profile.
	m.mu.Lock()
	m.profiles = append(m.profiles, ConnectionProfile{
		ID:   "bad-type",
		Name: "BadType",
		Type: "quic", // unsupported in bindings_connection_manager.go
	})
	m.mu.Unlock()

	_, err := m.Connect("bad-type")
	if err == nil {
		t.Fatal("expected error for unsupported connection type")
	}
	var pve *ProfileValidationError
	if !errors.As(err, &pve) {
		t.Errorf("expected ProfileValidationError, got %T: %v", err, err)
	}
}
