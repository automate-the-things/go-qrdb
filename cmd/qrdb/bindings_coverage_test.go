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
	"testing"
)

// ---------------------------------------------------------------------------
// SMOpenError — Error() message (Unwrap is in bindings_server_test.go)
// ---------------------------------------------------------------------------

func TestSMOpenError_Error(t *testing.T) {
	inner := errors.New("pebble open failed")
	e := &SMOpenError{Backend: "pebble", Err: inner}
	want := "qrdb: open state machine (pebble): pebble open failed"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

// ---------------------------------------------------------------------------
// CollectionBinding constructor (NotConnected tests are in bindings_collection_test.go)
// ---------------------------------------------------------------------------

func TestCollectionBinding_Constructor(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	b := NewCollectionBinding(log, conn)
	if b.conn != conn || b.logger != log {
		t.Fatal("expected the binding to hold the given connection and logger")
	}
}

// ---------------------------------------------------------------------------
// EmbeddedServerBinding stub — startup/shutdown (no-ops in stub build)
// ---------------------------------------------------------------------------

func TestEmbeddedServerBinding_Startup_Noop(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	b := NewEmbeddedServerBinding(log, conn, nil)
	// startup and shutdown are no-ops on the stub; must not panic.
	b.startup(context.Background())
	if b.IsEmbedded() {
		t.Fatal("expected IsEmbedded=false after startup without StartEmbedded")
	}
	b.shutdown(context.Background())
	if b.IsEmbedded() {
		t.Fatal("expected IsEmbedded=false after an idle shutdown")
	}
}

// ---------------------------------------------------------------------------
// SealBinding stub — SetConfigBinding is a no-op
// ---------------------------------------------------------------------------

func TestSealBinding_SetConfigBinding_Noop(t *testing.T) {
	b := NewSealBinding(testLogger(t), nil, nil)
	before := *b
	b.SetConfigBinding(nil)
	if *b != before {
		t.Fatal("expected SetConfigBinding(nil) to leave the binding unchanged")
	}
}

// ---------------------------------------------------------------------------
// managedConnection.loadState — both branches (nil and stored)
// ---------------------------------------------------------------------------

func TestManagedConnection_LoadState_Nil(t *testing.T) {
	mc := &managedConnection{
		profile: ConnectionProfile{ID: "p1"},
	}
	// state is not set → returns default disconnected state.
	s := mc.loadState()
	if s.ProfileID != "p1" {
		t.Errorf("ProfileID = %q, want p1", s.ProfileID)
	}
	if s.Status != connectionStatusDisconnected {
		t.Errorf("Status = %q, want %q", s.Status, connectionStatusDisconnected)
	}
}

func TestManagedConnection_LoadState_Stored(t *testing.T) {
	mc := &managedConnection{
		profile: ConnectionProfile{ID: "p2"},
	}
	stored := ConnectionState{ProfileID: "p2", Status: connectionStatusConnected}
	mc.storeState(stored)

	s := mc.loadState()
	if s.Status != connectionStatusConnected {
		t.Errorf("Status = %q, want %q", s.Status, connectionStatusConnected)
	}
}

// ---------------------------------------------------------------------------
// Messages of the connection profile errors
// ---------------------------------------------------------------------------

func TestProfileNotFoundError_Error(t *testing.T) {
	e := &ProfileNotFoundError{ID: "profile-1"}
	want := "qrdb: connection profile not found: profile-1"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}

func TestProfileValidationError_Error(t *testing.T) {
	e := &ProfileValidationError{Field: "address", Reason: "must not be empty"}
	want := "qrdb: invalid profile address: must not be empty"
	if got := e.Error(); got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}
