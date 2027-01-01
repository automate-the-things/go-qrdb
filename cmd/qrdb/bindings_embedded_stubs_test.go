//go:build !qrdb_embedded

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
	"errors"
	"testing"
)

// ---------------------------------------------------------------------------
// IsEmbeddedAvailable
// ---------------------------------------------------------------------------

func TestIsEmbeddedAvailable_ReturnsFalse(t *testing.T) {
	if IsEmbeddedAvailable() {
		t.Error("expected IsEmbeddedAvailable()=false without qrdb_embedded tag")
	}
}

func TestIsEmbeddedAvailable_ReturnsFalse_Consistent(t *testing.T) {
	first := IsEmbeddedAvailable()
	second := IsEmbeddedAvailable()
	if first != second {
		t.Errorf("expected IsEmbeddedAvailable() to return consistent results: first=%v second=%v", first, second)
	}
}

// ---------------------------------------------------------------------------
// EmbeddedServerBinding stubs
// ---------------------------------------------------------------------------

func TestEmbeddedServerBinding_Stub_IsEmbedded(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	if esb.IsEmbedded() {
		t.Error("expected IsEmbedded()=false for stub")
	}
}

func TestEmbeddedServerBinding_Stub_HasSavedConfig(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	if esb.HasSavedConfig() {
		t.Error("expected HasSavedConfig()=false for stub")
	}
}

func TestEmbeddedServerBinding_Stub_MetricsText(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	text, err := esb.metricsText()
	if text != "" {
		t.Fatalf("metricsText stub text = %q; want empty", text)
	}
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) || fde.Feature != "embedded" {
		t.Fatalf("metricsText stub error = %T: %v; want *FeatureDisabledError{Feature: embedded}", err, err)
	}
}

func TestEmbeddedServerBinding_Stub_StartEmbedded(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	err := esb.StartEmbedded(&EmbeddedConfig{})
	if err == nil {
		t.Fatal("expected error from StartEmbedded stub")
	}
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
	if fde.Feature != "embedded" {
		t.Fatalf("expected Feature %q, got %q", "embedded", fde.Feature)
	}
}

func TestEmbeddedServerBinding_Stub_StopEmbedded(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	err := esb.StopEmbedded()
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestEmbeddedServerBinding_Stub_RestoreEmbedded(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	err := esb.RestoreEmbedded()
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestEmbeddedServerBinding_Stub_ClearSavedConfig(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	err := esb.ClearSavedConfig()
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestEmbeddedServerBinding_Stub_Registry(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	if esb.Registry() != nil {
		t.Error("expected nil Registry from stub")
	}
}

// ---------------------------------------------------------------------------
// SealBinding stubs
// ---------------------------------------------------------------------------

// TestSealBinding_Stub_SetConfigBinding verifies that the stub does not touch
// the config binding it is given, neither when it is set nor by the refused
// Initialize, which marks the config binding in an embedded build.
func TestSealBinding_Stub_SetConfigBinding(t *testing.T) {
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	esb := NewEmbeddedServerBinding(log, conn, nil)
	cb := NewConfigBinding(log, esb, conn)
	b := NewSealBinding(log, esb, conn)

	b.SetConfigBinding(cb)
	var fde *FeatureDisabledError
	if err := b.Initialize("secret"); !errors.As(err, &fde) {
		t.Fatalf("Initialize on the stub: err = %v, want FeatureDisabledError", err)
	}
	if cb.logger != log || cb.server != esb || cb.conn != conn || cb.sessionInitialized.Load() {
		t.Fatal("expected the stub to leave the config binding unchanged")
	}
}

func TestSealBinding_Stub_Initialize(t *testing.T) {
	log := testLogger(t)
	b := NewSealBinding(log, nil, nil)
	err := b.Initialize("secret")
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_InitializeShamir(t *testing.T) {
	log := testLogger(t)
	b := NewSealBinding(log, nil, nil)
	_, err := b.InitializeShamir(3, 5, "any-enrolled")
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_Unseal(t *testing.T) {
	log := testLogger(t)
	b := NewSealBinding(log, nil, nil)
	_, err := b.Unseal("share-abc")
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_ChangePassphrase(t *testing.T) {
	b := NewSealBinding(testLogger(t), nil, nil)
	err := b.ChangePassphrase("old", "new", "")
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_Seal(t *testing.T) {
	log := testLogger(t)
	b := NewSealBinding(log, nil, nil)
	err := b.Seal("SO123")
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_ClusterUnseal(t *testing.T) {
	b := NewSealBinding(testLogger(t), nil, nil)
	_, err := b.ClusterUnseal()
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

func TestSealBinding_Stub_Status(t *testing.T) {
	log := testLogger(t)
	b := NewSealBinding(log, nil, nil)
	_, err := b.Status()
	var fde *FeatureDisabledError
	if !errors.As(err, &fde) {
		t.Fatalf("expected FeatureDisabledError, got %T: %v", err, err)
	}
}

// ---------------------------------------------------------------------------
// DatabaseInstanceRegistry stubs
// ---------------------------------------------------------------------------

func TestDatabaseInstanceRegistry_Stub_Count(t *testing.T) {
	r := NewDatabaseInstanceRegistry(testLogger(t))
	if r.Count() != 0 {
		t.Error("expected Count()=0 from stub")
	}
}

func TestDatabaseInstanceRegistry_Stub_Names(t *testing.T) {
	r := NewDatabaseInstanceRegistry(testLogger(t))
	if r.Names() != nil {
		t.Error("expected nil Names from stub")
	}
}
