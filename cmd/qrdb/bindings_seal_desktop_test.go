//go:build qrdb_embedded && !integration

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

package main

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/pin"
	"github.com/jeremyhahn/go-qrdb/pkg/pin/pintest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
)

// provisionDesktopSOPIN sets the SO PIN in the desktop node's seal store at
// dataDir, as the node's own PIN backend reads it, while no node holds it.
func provisionDesktopSOPIN(t *testing.T, dataDir, soPIN string) {
	t.Helper()
	cfg := pebbleStorage.DefaultConfig(filepath.Join(dataDir, "seal"))
	cfg.SyncWrites = true
	store, err := pebbleStorage.New(cfg)
	if err != nil {
		t.Fatalf("open seal store: %v", err)
	}
	defer func() { _ = store.Close() }()
	backend, err := lifecycle.NewSealStorePINBackend(seal.NewStorageAdapter(store))
	if err != nil {
		t.Fatalf("NewSealStorePINBackend: %v", err)
	}
	if err := backend.SetSOPIN(context.Background(), nil, pintest.Seal(t, soPIN)); err != nil {
		t.Fatalf("SetSOPIN: %v", err)
	}
}

// startDesktopNode starts the desktop's embedded node through the production
// composition (EmbeddedServerBinding.StartEmbedded) on dataDir.
func startDesktopNode(t *testing.T, dataDir string) *EmbeddedServerBinding {
	t.Helper()
	esb := newTestEmbeddedServerBinding(t)
	cfg := &EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir}
	if err := esb.StartEmbedded(cfg); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	return esb
}

// TestSealBinding_DesktopRecoveryKeys_UsesTheNodePINBackend proves the
// desktop's embedded transport, as EmbeddedServerBinding.StartEmbedded
// composes it, checks recovery-key generation against the node's own PIN
// backend: a wrong SO PIN is refused as invalid, and the provisioned one
// passes the gate to the barrier service. Without the backend wired, every
// call answered pin.ErrBackendNotConfigured whatever PIN the operator
// entered.
//
// The node runs the default (none) seal, so the service's answer past the
// gate is the none strategy's refusal, which is not a PIN error.
func TestSealBinding_DesktopRecoveryKeys_UsesTheNodePINBackend(t *testing.T) {
	dataDir := t.TempDir()

	// The SO PIN is provisioned into the node's seal store before it
	// starts; the node's PIN backend reads it from there.
	provisionDesktopSOPIN(t, dataDir, pintest.ThrottledSOPIN)

	esb := startDesktopNode(t, dataDir)
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	b := NewSealBinding(testLogger(t), esb, esb.conn)

	if _, err := b.GenerateRecoveryKeys(2, "", "wrong-pin-0000"); !errors.Is(err, pin.ErrPINInvalid) {
		t.Fatalf("GenerateRecoveryKeys with a wrong SO PIN: err = %v, want pin.ErrPINInvalid", err)
	}
	_, err := b.GenerateRecoveryKeys(2, "", pintest.ThrottledSOPIN)
	if errors.Is(err, pin.ErrBackendNotConfigured) || errors.Is(err, pin.ErrPINInvalid) {
		t.Fatalf("GenerateRecoveryKeys with the SO PIN: err = %v, want the PIN accepted", err)
	}
}
