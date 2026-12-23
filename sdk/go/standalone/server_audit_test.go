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

package standalone

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
)

// readServerTrail returns the events of the trail file at path.
func readServerTrail(t *testing.T, path string) []audit.AuditEvent {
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

// An embedded server with a trail records its barrier's events on it, keyed
// by the system tenant: the first boot's initialize, the second boot's
// unseal. The passphrase never reaches the trail.
func TestNewServer_AuditTrailRecordsTheUnseal(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	const secret = "embedded-audit-trail-passphrase"
	cfg := func() *ServerConfig {
		return &ServerConfig{
			Backend:    database.BackendPebble,
			DataDir:    dataDir,
			Barrier:    &BarrierConfig{Strategy: seal.StrategyPassphrase, AutoUnseal: true, Passphrase: barrierPassphrase(t, secret)},
			AuditTrail: audit.DefaultTrailFile,
		}
	}
	for boot := 0; boot < 2; boot++ {
		srv, err := NewServer(ctx, cfg())
		if err != nil {
			t.Fatalf("NewServer (boot %d): %v", boot, err)
		}
		if srv.trail == nil {
			t.Fatal("the configured trail is not held")
		}
		if err := srv.Shutdown(ctx); err != nil {
			t.Fatal(err)
		}
		if srv.trail != nil {
			t.Fatal("Shutdown left the trail open")
		}
	}
	path := filepath.Join(dataDir, audit.DefaultTrailFile)
	seen := map[string]bool{}
	for _, ev := range readServerTrail(t, path) {
		if ev.Resource != seal.BarrierAuditResource {
			continue
		}
		if ev.TenantID != tenantid.System || ev.Attributes["barrier"] != seal.SystemBarrierAuditName {
			t.Fatalf("barrier record = %+v", ev)
		}
		if ev.Outcome == audit.OutcomeSuccess {
			seen[ev.Action] = true
		}
	}
	if !seen["initialize"] || !seen["unseal"] {
		t.Fatalf("barrier records = %v, want the first boot's initialize and the second boot's unseal", seen)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), secret) {
		t.Fatal("the passphrase reached the trail")
	}
}

// Without a trail configured -- the default -- no trail file exists.
func TestNewServer_NoAuditTrailByDefault(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendPebble, DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(ctx) })
	if srv.trail != nil {
		t.Fatal("a trail was opened while off")
	}
	if _, err := os.Stat(filepath.Join(dataDir, audit.DefaultTrailFile)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a trail file exists while off: %v", err)
	}
}

// A configured trail that cannot be opened fails NewServer with nothing
// started; a relative path needs a data directory.
func TestNewServer_AuditTrailFailsClosed(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "trail"), 0o700); err != nil {
		t.Fatal(err)
	}
	_, err := NewServer(ctx, &ServerConfig{
		Backend:    database.BackendPebble,
		DataDir:    dataDir,
		Barrier:    &BarrierConfig{Strategy: seal.StrategyPassphrase, AutoUnseal: true, Passphrase: barrierPassphrase(t, "fail-closed-passphrase")},
		AuditTrail: "trail",
	})
	var trailErr *AuditTrailError
	if !errors.As(err, &trailErr) || trailErr.Error() == "" || trailErr.Unwrap() == nil {
		t.Fatalf("NewServer with an unopenable trail = %v (%T), want AuditTrailError", err, err)
	}
	if _, statErr := os.Stat(filepath.Join(dataDir, "seal")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("a refused start opened the seal store: %v", statErr)
	}

	_, err = NewServer(ctx, &ServerConfig{Backend: database.BackendMemory, AuditTrail: "relative.ndjson"})
	var cfgErr *ServerConfigError
	if !errors.As(err, &cfgErr) || cfgErr.Field != "AuditTrail" {
		t.Fatalf("a relative trail with no data directory = %v (%T)", err, err)
	}

	abs := filepath.Join(t.TempDir(), "abs.ndjson")
	srv, err := NewServer(ctx, &ServerConfig{Backend: database.BackendMemory, AuditTrail: abs})
	if err != nil {
		t.Fatalf("an absolute trail path = %v", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("the absolute trail was not opened: %v", err)
	}
}

// A start refused for a wrong passphrase leaves the refused unseal on the
// trail, so a guess at the passphrase is on the record, and it releases the
// trail and the seal store: the right passphrase then starts the server.
func TestNewServer_AuditTrailRecordsARefusedUnseal(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := func(passphrase string) *ServerConfig {
		return &ServerConfig{
			Backend:    database.BackendPebble,
			DataDir:    dataDir,
			Barrier:    &BarrierConfig{Strategy: seal.StrategyPassphrase, AutoUnseal: true, Passphrase: barrierPassphrase(t, passphrase)},
			AuditTrail: audit.DefaultTrailFile,
		}
	}
	srv, err := NewServer(ctx, cfg("the-right-passphrase"))
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	const guess = "a-wrong-passphrase-guess"
	_, err = NewServer(ctx, cfg(guess))
	var unsealErr *BarrierUnsealError
	if !errors.As(err, &unsealErr) {
		t.Fatalf("a start with the wrong passphrase = %v (%T), want BarrierUnsealError", err, err)
	}
	path := filepath.Join(dataDir, audit.DefaultTrailFile)
	refused := false
	for _, ev := range readServerTrail(t, path) {
		if ev.Resource == seal.BarrierAuditResource && ev.Action == "unseal" && ev.Outcome != audit.OutcomeSuccess {
			refused = true
		}
	}
	if !refused {
		t.Fatal("the refused unseal is not on the trail")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), guess) {
		t.Fatal("the guessed passphrase reached the trail")
	}

	srv, err = NewServer(ctx, cfg("the-right-passphrase"))
	if err != nil {
		t.Fatalf("the right passphrase after a refused start = %v", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

// A start that fails once the barrier is up -- here the data plane cannot
// be opened -- closes the seal store and the trail it opened before failing,
// so the next start on the same data directory opens both again.
func TestNewServer_StorageFailureReleasesTheSealStore(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := &ServerConfig{
		Backend:    database.BackendPebble,
		DataDir:    dataDir,
		Barrier:    &BarrierConfig{Strategy: seal.StrategyPassphrase, AutoUnseal: true, Passphrase: barrierPassphrase(t, "storage-failure-passphrase")},
		AuditTrail: audit.DefaultTrailFile,
	}
	// The data plane's directory is a regular file: Pebble cannot open it.
	blocker := filepath.Join(dataDir, "pebble")
	if err := os.WriteFile(blocker, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := NewServer(ctx, cfg)
	var storageErr *StorageCreateError
	if !errors.As(err, &storageErr) || storageErr.Backend != database.BackendPebble {
		t.Fatalf("a start whose data plane cannot open = %v (%T), want StorageCreateError", err, err)
	}
	seen := false
	for _, ev := range readServerTrail(t, filepath.Join(dataDir, audit.DefaultTrailFile)) {
		if ev.Resource == seal.BarrierAuditResource && ev.Action == "initialize" && ev.Outcome == audit.OutcomeSuccess {
			seen = true
		}
	}
	if !seen {
		t.Fatal("the barrier's initialize before the failure is not on the trail")
	}

	if err := os.Remove(blocker); err != nil {
		t.Fatal(err)
	}
	srv, err := NewServer(ctx, cfg)
	if err != nil {
		t.Fatalf("a start after the failed one = %v: the seal store was not released", err)
	}
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}
