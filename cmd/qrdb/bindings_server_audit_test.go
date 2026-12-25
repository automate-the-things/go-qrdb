//go:build qrdb_embedded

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
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// readEmbeddedTrail returns the events in the trail file at path.
func readEmbeddedTrail(t *testing.T, path string) []audit.AuditEvent {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("the trail exists: %v", err)
	}
	defer func() { _ = f.Close() }()
	var out []audit.AuditEvent
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		var ev audit.AuditEvent
		if err := json.Unmarshal(sc.Bytes(), &ev); err != nil {
			t.Fatal(err)
		}
		out = append(out, ev)
	}
	return out
}

// newAuditEmbedded returns an embedded server binding over a fresh config dir.
func newAuditEmbedded(t *testing.T) *EmbeddedServerBinding {
	t.Helper()
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	log := testLogger(t)
	conn := NewConnectionBinding(log)
	return NewEmbeddedServerBinding(log, conn, NewSQLBinding(log, conn))
}

// With the trail enabled, the embedded server opens it under the data
// directory, at qrdbd's default name, before the seal barrier: the system
// barrier's initialization is on it, keyed by the system tenant. Stopping
// closes it.
func TestEmbeddedServerBinding_AuditTrailRecordsTheBarrier(t *testing.T) {
	esb := newAuditEmbedded(t)
	dataDir := t.TempDir()
	if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true}}); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	if esb.auditTrail == nil {
		t.Fatal("the enabled trail is not held")
	}
	if err := esb.StopEmbedded(); err != nil {
		t.Fatal(err)
	}
	if esb.auditTrail != nil {
		t.Fatal("stop left the trail open")
	}
	var initialize *audit.AuditEvent
	for _, ev := range readEmbeddedTrail(t, filepath.Join(dataDir, audit.DefaultTrailFile)) {
		if ev.Action == "initialize" && ev.Resource == seal.BarrierAuditResource {
			initialize = &ev
		}
	}
	if initialize == nil || initialize.TenantID != tenantid.System || initialize.Attributes["barrier"] != seal.SystemBarrierAuditName {
		t.Fatalf("system barrier initialize record = %+v", initialize)
	}
}

// TestEmbeddedServerBinding_ReplicatedAuditWired drives the desktop's
// AuditBinding.VerifyReplicatedChain through a real StartEmbedded
// composition, standalone and raft: the node's replicated audit logger must
// reach the embedded transport, so the call reaches the entitlement check
// (the embedded system tenant is not entitled) instead of failing with
// *embedded.MissingAuditLoggerError before it.
func TestEmbeddedServerBinding_ReplicatedAuditWired(t *testing.T) {
	for _, raft := range []bool{false, true} {
		name := "standalone"
		if raft {
			name = "raft"
		}
		t.Run(name, func(t *testing.T) {
			esb := newAuditEmbedded(t)
			if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: raft, DataDir: t.TempDir(), Audit: &EmbeddedAuditConfig{Enabled: true}}); err != nil {
				t.Fatalf("StartEmbedded: %v", err)
			}
			t.Cleanup(func() { _ = esb.StopEmbedded() })

			ab := NewAuditBinding(esb.logger, esb.conn)
			_, err := ab.VerifyReplicatedChain("")
			var missing *embedded.MissingAuditLoggerError
			if errors.As(err, &missing) {
				t.Fatalf("VerifyReplicatedChain: replicated audit logger not wired: %v", err)
			}
			var notEntitled *service.ReplicatedAuditNotEntitledError
			if !errors.As(err, &notEntitled) {
				t.Fatalf("VerifyReplicatedChain error = %v (%T), want *service.ReplicatedAuditNotEntitledError", err, err)
			}
		})
	}
}

// Off by default: no trail file is created.
func TestEmbeddedServerBinding_AuditTrailOffByDefault(t *testing.T) {
	esb := newAuditEmbedded(t)
	dataDir := t.TempDir()
	if err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir}); err != nil {
		t.Fatalf("StartEmbedded: %v", err)
	}
	t.Cleanup(func() { _ = esb.StopEmbedded() })
	if esb.auditTrail != nil {
		t.Fatal("a trail was opened while off")
	}
	if _, err := os.Stat(filepath.Join(dataDir, audit.DefaultTrailFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a trail file exists while off: %v", err)
	}
}

// A configured trail that cannot be opened -- or a path outside the data
// directory -- stops the start with nothing running and nothing left open.
func TestEmbeddedServerBinding_AuditTrailFailsClosed(t *testing.T) {
	esb := newAuditEmbedded(t)
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "trail"), 0o700); err != nil {
		t.Fatal(err)
	}
	var auditErr *EmbeddedAuditError
	err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true, Path: "trail"}})
	if !errors.As(err, &auditErr) {
		t.Fatalf("StartEmbedded with an unopenable trail = %v (%T), want EmbeddedAuditError", err, err)
	}
	if esb.IsEmbedded() || esb.sealBarrier != nil || esb.auditTrail != nil {
		t.Fatal("a refused start left the server, its barrier or its trail behind")
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "seal")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("a refused start opened a seal store: %v", statErr)
	}

	for _, path := range []string{"../escape.ndjson", "/var/log/qrdb.ndjson"} {
		var outside *AuditPathOutsideDataDirError
		err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true, Path: path}})
		if !errors.As(err, &outside) {
			t.Fatalf("trail path %q = %v (%T), want AuditPathOutsideDataDirError", path, err, err)
		}
	}
	if (&EmbeddedAuditError{Path: "p", Err: errors.New("x")}).Error() == "" || (&AuditPathOutsideDataDirError{Path: "p"}).Error() == "" {
		t.Fatal("empty error text")
	}
}

// A symbolic link inside the data directory does not carry the trail out of
// it: the trail is opened inside the data directory as an os.Root, so a link
// at the trail's name, or at a directory on its path, that resolves outside
// refuses the start, and nothing is written where it points.
func TestEmbeddedServerBinding_AuditTrailStaysInTheDataDir(t *testing.T) {
	outside := t.TempDir()
	victim := filepath.Join(outside, "victim.ndjson")
	if err := os.WriteFile(victim, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, setup := range map[string]func(dataDir string) string{
		"the trail's name": func(dataDir string) string {
			if err := os.Symlink(victim, filepath.Join(dataDir, audit.DefaultTrailFile)); err != nil {
				t.Fatal(err)
			}
			return ""
		},
		"a directory on its path": func(dataDir string) string {
			if err := os.Symlink(outside, filepath.Join(dataDir, "audit")); err != nil {
				t.Fatal(err)
			}
			return filepath.Join("audit", "trail.ndjson")
		},
	} {
		t.Run(name, func(t *testing.T) {
			esb := newAuditEmbedded(t)
			dataDir := t.TempDir()
			path := setup(dataDir)
			var auditErr *EmbeddedAuditError
			err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true, Path: path}})
			if !errors.As(err, &auditErr) {
				_ = esb.StopEmbedded()
				t.Fatalf("a trail linked out of the data directory = %v (%T), want EmbeddedAuditError", err, err)
			}
			if esb.IsEmbedded() || esb.auditTrail != nil {
				t.Fatal("a refused start left the server or its trail behind")
			}
			entries, err := os.ReadDir(outside)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 {
				t.Fatalf("files outside the data directory = %v, want only the untouched victim", entries)
			}
			if info, err := os.Stat(victim); err != nil || info.Size() != 0 {
				t.Fatalf("the file the link points at was written: %v, %v", info, err)
			}
		})
	}
}

// TestEmbeddedServerBinding_RunModeRefusedBeforeAudit pins the claim order: a
// raft start on a standalone-marked data directory is refused before the
// audit trail is opened, so the refusal neither prunes a rotated trail file
// nor creates the active one (#658).
func TestEmbeddedServerBinding_RunModeRefusedBeforeAudit(t *testing.T) {
	esb := newAuditEmbedded(t)
	dataDir := t.TempDir()
	if err := lifecycle.ClaimRunMode(dataDir, capabilities.ModeStandalone); err != nil {
		t.Fatal(err)
	}
	rotated := filepath.Join(dataDir, "audit-events-2000-01-01-001.ndjson")
	if err := os.WriteFile(rotated, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := esb.StartEmbedded(&EmbeddedConfig{StorageBackend: "memory", RaftEnabled: true, DataDir: dataDir, Audit: &EmbeddedAuditConfig{Enabled: true}})
	var mm *lifecycle.RunModeMismatchError
	if !errors.As(err, &mm) {
		_ = esb.StopEmbedded()
		t.Fatalf("raft start on a standalone directory = %v (%T), want *lifecycle.RunModeMismatchError", err, err)
	}
	if esb.IsEmbedded() || esb.auditTrail != nil {
		t.Fatal("a refused start left the server or its trail behind")
	}
	if _, err := os.Stat(rotated); err != nil {
		t.Fatalf("the rotated trail file is gone after the refusal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, audit.DefaultTrailFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the refusal created the active trail file: %v", err)
	}
}
