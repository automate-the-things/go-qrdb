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

package main

import "testing"

// ---------------------------------------------------------------------------
// ConfigBinding.Initialized
// ---------------------------------------------------------------------------

func TestConfigBinding_Initialized_NotInitialized(t *testing.T) {
	// Use a temp config dir so no saved embedded.json is found.
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	server := NewEmbeddedServerBinding(log, conn, nil)
	cb := NewConfigBinding(log, server, conn)

	resp := cb.Initialized()
	if resp.Initialized {
		t.Error("expected Initialized=false on fresh ConfigBinding")
	}
}

func TestConfigBinding_Initialized_AfterMarkInitialized(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	server := NewEmbeddedServerBinding(log, conn, nil)
	cb := NewConfigBinding(log, server, conn)

	cb.MarkInitialized()
	resp := cb.Initialized()
	if !resp.Initialized {
		t.Error("expected Initialized=true after MarkInitialized")
	}
}

func TestConfigBinding_Initialized_WhenConnected(t *testing.T) {
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	server := NewEmbeddedServerBinding(log, conn, nil)
	cb := NewConfigBinding(log, server, conn)

	resp := cb.Initialized()
	if resp.Initialized {
		t.Error("expected Initialized=false when not connected")
	}
}

// ---------------------------------------------------------------------------
// ConfigBinding.IsEmbeddedAvailable
// ---------------------------------------------------------------------------

func TestConfigBinding_IsEmbeddedAvailable(t *testing.T) {
	log := testLogger(t)
	cb := NewConfigBinding(log, nil, nil)

	// The result depends on the build tag, but it should match
	// the package-level function.
	if cb.IsEmbeddedAvailable() != IsEmbeddedAvailable() {
		t.Error("expected IsEmbeddedAvailable to match package-level function")
	}
}

func TestConfigBinding_IsEmbeddedAvailable_Consistent(t *testing.T) {
	log := testLogger(t)
	cb := NewConfigBinding(log, nil, nil)

	first := cb.IsEmbeddedAvailable()
	second := cb.IsEmbeddedAvailable()
	if first != second {
		t.Errorf("expected consistent IsEmbeddedAvailable results: first=%v second=%v", first, second)
	}
}

// ---------------------------------------------------------------------------
// ConfigBinding nil safety
// ---------------------------------------------------------------------------

func TestConfigBinding_Initialized_NilServer(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	cb := NewConfigBinding(log, nil, conn)

	// Should not panic with nil server.
	resp := cb.Initialized()
	if resp.Initialized {
		t.Error("expected Initialized=false with nil server and no connection")
	}
}

func TestConfigBinding_Initialized_NilConn(t *testing.T) {
	log := testLogger(t)
	cb := NewConfigBinding(log, nil, nil)

	// Should not panic with nil conn and nil server.
	resp := cb.Initialized()
	if resp.Initialized {
		t.Error("expected Initialized=false with nil conn and nil server")
	}
}
