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
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// standaloneStartFlags is fullStartFlags in standalone mode: the raft-free
// data plane over the local engine storage.backend names; a non-empty
// backend is set as storage.backend and as the one database's backend.
func standaloneStartFlags(dir string, p daemonPorts, backend string) *startFlags {
	f := fullStartFlags(dir, p)
	f.mode = capabilities.ModeStandalone
	if backend != "" {
		f.storageConfig.Backend = backend
		f.databases = []qrdbconfig.DatabaseConfig{{Name: "app", Backend: backend}}
	}
	return f
}

// TestRunStart_Standalone_RefusesAMalformedPeer: a standalone start that
// supplies a static peer list is validated before anything is written, so a
// malformed peer is a *cluster.PeerParseError on a fresh data directory, and
// the enrollment resolver never persists a role or starts an advertiser.
func TestRunStart_Standalone_RefusesAMalformedPeer(t *testing.T) {
	dir := t.TempDir()
	f := standaloneStartFlags(dir, daemonPorts{}, "")
	f.peers = []string{"not-a-peer"}
	var pe *cluster.PeerParseError
	if err := runStart(f); !errors.As(err, &pe) {
		t.Fatalf("runStart = %v; want a *cluster.PeerParseError", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("a refused start wrote %d entries into the data directory (first %q)", len(entries), entries[0].Name())
	}
}

// TestRunStart_Standalone_RefusesABootRestore: a standalone start that names
// a backup to restore is refused, and the data directory is not created. The
// certificate does not exist, so a start that goes on ends with its error.
func TestRunStart_Standalone_RefusesABootRestore(t *testing.T) {
	dir := t.TempDir()
	f := standaloneStartFlags(filepath.Join(dir, "node"), daemonPorts{}, "")
	f.restoreBackupID = "bkp-1"
	f.backupDir = filepath.Join(dir, "backups")
	f.tlsCertFile, f.tlsKeyFile = filepath.Join(dir, "none.pem"), filepath.Join(dir, "none.key")
	var ve *qrdbconfig.ValidationError
	if err := runStart(f); !errors.As(err, &ve) || ve.Field != "restore-backup-id" {
		t.Errorf("runStart = %v; want a *config.ValidationError for restore-backup-id", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("a refused start created %d entries (first %q)", len(entries), entries[0].Name())
	}
}

// TestRunStart_Standalone_ServesThenShutsDown boots the standalone data
// plane on each local backend to serving, then signals it down cleanly.
func TestRunStart_Standalone_ServesThenShutsDown(t *testing.T) {
	for _, backend := range []string{"", "memory"} {
		t.Run("backend="+backend, func(t *testing.T) {
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				return runStartLaunch(t, standaloneStartFlags(t.TempDir(), p, backend), hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
		})
	}
}

// TestRunStart_ServesWithOptionalWiring boots a raft node to serving with
// each optional piece of wiring an operator can turn on from a flag, then
// signals it down cleanly.
func TestRunStart_ServesWithOptionalWiring(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, f *startFlags)
	}{
		{
			name: "explicit tls client auth",
			setup: func(t *testing.T, f *startFlags) {
				f.tlsClientAuthSet = true
				f.tlsClientAuth = "request"
			},
		},
		{
			name: "backup directory",
			setup: func(t *testing.T, f *startFlags) {
				f.backupDir = t.TempDir()
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := fullStartFlags(t.TempDir(), p)
				tt.setup(t, f)
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
		})
	}
}

// TestRunStart_Standalone_RefusedBackends proves a standalone node refuses a
// raft backend and an unknown backend name, before it serves anything.
func TestRunStart_Standalone_RefusedBackends(t *testing.T) {
	tests := []struct {
		name    string
		backend string
		check   func(t *testing.T, err error)
	}{
		{
			name:    "raft backend",
			backend: "raft",
			check: func(t *testing.T, err error) {
				var target *StandaloneRaftBackendError
				if !errors.As(err, &target) {
					t.Fatalf("runStart = %v (%T), want *StandaloneRaftBackendError", err, err)
				}
			},
		},
		{
			name:    "unsupported backend",
			backend: "tape",
			check: func(t *testing.T, err error) {
				var target *database.InvalidBackendError
				if !errors.As(err, &target) {
					t.Fatalf("runStart = %v (%T), want *database.InvalidBackendError", err, err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := drawDaemonPorts()
			if err != nil {
				t.Fatalf("draw ports: %v", err)
			}
			tt.check(t, runStartUntilExit(t, standaloneStartFlags(t.TempDir(), p, tt.backend)))
		})
	}

	// A databases[] entry naming raft is refused in standalone whatever
	// storage.backend says and wherever the entry sits, before the node
	// store opens.
	t.Run("raft database entry", func(t *testing.T) {
		p, err := drawDaemonPorts()
		if err != nil {
			t.Fatalf("draw ports: %v", err)
		}
		f := standaloneStartFlags(t.TempDir(), p, "pebble")
		f.databases = append(f.databases, qrdbconfig.DatabaseConfig{Name: "ledger", Backend: "raft"})
		err = runStartUntilExit(t, f)
		var target *StandaloneRaftBackendError
		if !errors.As(err, &target) || target.Database != "ledger" {
			t.Fatalf("runStart = %v (%T), want *StandaloneRaftBackendError naming %q", err, err, "ledger")
		}
		if _, statErr := os.Stat(filepath.Join(f.dataDir, "pebble")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("pebble root after the refusal: stat err = %v, want not exist", statErr)
		}
	})
}

// nodeStoreRootsHeld reports which node store roots under dataDir exist
// and are non-empty.
func nodeStoreRootsHeld(t *testing.T, dataDir string) map[string]bool {
	t.Helper()
	held := map[string]bool{}
	for _, root := range []string{"pebble", "file", "objstore-lsm", "objstore"} {
		entries, err := os.ReadDir(filepath.Join(dataDir, root))
		if err == nil && len(entries) > 0 {
			held[root] = true
		} else if err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("ReadDir %s: %v", root, err)
		}
	}
	return held
}

// TestRunStart_Standalone_StoreFollowsStorageBackend proves the standalone
// node store is the backend storage.backend names, not the first database
// entry's: each case sets the entry to a different backend and asserts the
// only store root on disk after a clean serve and shutdown.
func TestRunStart_Standalone_StoreFollowsStorageBackend(t *testing.T) {
	tests := []struct {
		storage, entry0 string
		wantRoot        string // "" = no persistent store
	}{
		{storage: "", entry0: "file", wantRoot: "pebble"},
		{storage: "pebble", entry0: "memory", wantRoot: "pebble"},
		{storage: "file", entry0: "pebble", wantRoot: "file"},
		{storage: "memory", entry0: "file", wantRoot: ""},
	}
	for _, tt := range tests {
		t.Run("storage="+tt.storage+"/entry0="+tt.entry0, func(t *testing.T) {
			var dataDir string
			serving := servingHook(t)
			done := startDaemon(t, func(p daemonPorts) daemonLaunch {
				f := standaloneStartFlags(t.TempDir(), p, "")
				f.storageConfig.Backend = tt.storage
				f.databases = []qrdbconfig.DatabaseConfig{{Name: "app", Backend: tt.entry0}}
				dataDir = f.dataDir
				return runStartLaunch(t, f, hookFired(serving))
			})
			if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
				t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
			}
			resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
			held := nodeStoreRootsHeld(t, dataDir)
			want := map[string]bool{}
			if tt.wantRoot != "" {
				want[tt.wantRoot] = true
			}
			if len(held) != len(want) || (tt.wantRoot != "" && !held[tt.wantRoot]) {
				t.Fatalf("node store roots held = %v, want %v", held, want)
			}
		})
	}
}

// TestRunStart_Standalone_WriteSurvivesRestart: a value written through the
// daemon's REST API is read back after a restart on the same data
// directory, with storage.backend "file" and a memory databases[] entry:
// the node store follows storage.backend, so the write lands in the durable
// file store, not in memory.
// daemonCAClient is an HTTPS client that trusts only the CA a daemon booted on
// dataDir wrote there (ca.pem), so the test verifies the daemon's certificate
// rather than skipping verification.
func daemonCAClient(dataDir string) (*http.Client, error) {
	pool, err := loadCACertPool(filepath.Join(dataDir, "ca.pem"))
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		},
	}, nil
}

func TestRunStart_Standalone_WriteSurvivesRestart(t *testing.T) {
	dataDir := t.TempDir()
	var client *http.Client
	boot := func() (string, <-chan error) {
		var base string
		client = nil
		done := startDaemon(t, func(p daemonPorts) daemonLaunch {
			f := &startFlags{
				mode:          "standalone",
				dataDir:       dataDir,
				adminPort:     p.admin,
				authEnabled:   false,
				enableREST:    true,
				storageConfig: qrdbconfig.StorageConfig{Backend: string(database.BackendFile)},
				databases:     []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}},
				host:          testBindHost,
			}
			base = fmt.Sprintf("https://%s", net.JoinHostPort(testBindHost, strconv.Itoa(p.admin)))
			return runStartLaunch(t, f, func() bool {
				if client == nil {
					c, err := daemonCAClient(dataDir)
					if err != nil {
						return false // the daemon has not written its CA yet
					}
					client = c
				}
				resp, err := client.Get(base + "/health")
				if err != nil {
					return false
				}
				defer func() { _ = resp.Body.Close() }()
				return resp.StatusCode == http.StatusOK
			})
		})
		return base, done
	}
	stop := func(done <-chan error) {
		t.Helper()
		if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
			t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
		}
		resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	}

	base, done := boot()
	req, err := http.NewRequest(http.MethodPut, base+"/kv/restart-key", strings.NewReader("restart-value"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		t.Fatalf("PUT /kv/restart-key = %d, want 2xx", resp.StatusCode)
	}
	stop(done)
	if held := nodeStoreRootsHeld(t, dataDir); len(held) != 1 || !held["file"] {
		t.Fatalf("node store roots held = %v, want only file", held)
	}

	base, done = boot()
	defer stop(done)
	resp, err = client.Get(base + "/kv/restart-key")
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "restart-value") {
		t.Fatalf("GET /kv/restart-key after restart = %d %q, want 200 with restart-value", resp.StatusCode, body)
	}
}

// TestRunStart_Standalone_RefusesOtherBackendStore proves S1 on the
// daemon: a data directory holding one backend's node store is refused
// for every other storage.backend with *StoreBackendMismatchError before
// the other backend's root is created.
func TestRunStart_Standalone_RefusesOtherBackendStore(t *testing.T) {
	persistent := []database.BackendType{database.BackendPebble, database.BackendFile, database.BackendObjstore}
	roots := map[database.BackendType]string{
		database.BackendPebble: "pebble", database.BackendFile: "file", database.BackendObjstore: "objstore-lsm",
	}
	for _, held := range persistent {
		for _, configured := range append([]database.BackendType{database.BackendMemory}, persistent...) {
			if configured == held {
				continue
			}
			t.Run(string(held)+"_then_"+string(configured), func(t *testing.T) {
				p, err := drawDaemonPorts()
				if err != nil {
					t.Fatalf("draw ports: %v", err)
				}
				f := standaloneStartFlags(t.TempDir(), p, string(configured))
				stg, err := lifecycle.NewLocalStorage(held, f.dataDir, nil, qrdbconfig.StorageConfig{})
				if err != nil {
					t.Fatalf("NewLocalStorage(%s): %v", held, err)
				}
				if err := stg.Set([]byte("s1-key"), []byte("s1-value")); err != nil {
					t.Fatalf("Set: %v", err)
				}
				if err := stg.Close(); err != nil {
					t.Fatalf("Close: %v", err)
				}

				err = runStartUntilExit(t, f)
				var mm *StoreBackendMismatchError
				if !errors.As(err, &mm) {
					t.Fatalf("runStart = %v (%T), want *StoreBackendMismatchError", err, err)
				}
				if mm.DataDir != f.dataDir || mm.Found != held || mm.Configured != configured {
					t.Fatalf("mismatch = %+v, want {DataDir:%s Found:%s Configured:%s}", mm, f.dataDir, held, configured)
				}
				if root, ok := roots[configured]; ok {
					if _, statErr := os.Stat(filepath.Join(f.dataDir, root)); !errors.Is(statErr, os.ErrNotExist) {
						t.Fatalf("%s root after the refusal: stat err = %v, want not exist", root, statErr)
					}
				}
			})
		}
	}
}

// TestRunStart_Standalone_SealedRefusesOtherBackendStoreBeforeBootState: a
// sealed (operator-unseal) standalone daemon on a data directory that holds
// another backend's node store and no run-mode marker refuses at once, before
// it claims the run mode, resolves TLS, opens the audit trail or serves the
// sealed window, so it neither waits for an operator nor leaves files behind.
func TestRunStart_Standalone_SealedRefusesOtherBackendStoreBeforeBootState(t *testing.T) {
	p, err := drawDaemonPorts()
	if err != nil {
		t.Fatalf("draw ports: %v", err)
	}
	f := standaloneStartFlags(t.TempDir(), p, string(database.BackendFile))
	f.sealConfig = qrdbconfig.SealConfig{Enabled: true, RootKeyPath: "__sys:seal/root_key"}
	stg, err := lifecycle.NewLocalStorage(database.BackendPebble, f.dataDir, nil, qrdbconfig.StorageConfig{})
	if err != nil {
		t.Fatalf("NewLocalStorage(pebble): %v", err)
	}
	if err := stg.Set([]byte("s1-key"), []byte("s1-value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := stg.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	before, err := os.ReadDir(f.dataDir)
	if err != nil {
		t.Fatal(err)
	}

	err = runStartUntilExit(t, f)
	var mm *StoreBackendMismatchError
	if !errors.As(err, &mm) {
		t.Fatalf("runStart = %v (%T), want *StoreBackendMismatchError", err, err)
	}
	if mm.Found != database.BackendPebble || mm.Configured != database.BackendFile {
		t.Fatalf("mismatch = %+v, want {Found:pebble Configured:file}", mm)
	}
	after, err := os.ReadDir(f.dataDir)
	if err != nil {
		t.Fatal(err)
	}
	names := func(es []os.DirEntry) []string {
		out := make([]string, 0, len(es))
		for _, e := range es {
			out = append(out, e.Name())
		}
		return out
	}
	if got, want := names(after), names(before); !slices.Equal(got, want) {
		t.Fatalf("data directory after the refusal = %v, want it unchanged %v", got, want)
	}
}

// runStartUntilExit reserves f's Noise port, runs runStart on f and returns
// what it returns, for a start that must fail before it serves. A daemon
// that serves instead is stopped and fails the test.
func runStartUntilExit(t *testing.T, f *startFlags) error {
	t.Helper()
	serving := servingHook(t)
	reserveNoisePort(t, f)
	done := make(chan error, 1)
	go func() { done <- runStart(f) }()
	guardDaemonShutdown(t, done)
	exited := waitReady(t, done, hookFired(serving), readyDeadline(t))
	if exited == nil {
		t.Fatal("runStart served, want a start that fails before serving")
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	return exited.Err
}

// TestRunStart_FailsBeforeServing covers boot steps that end the start: an
// audit failure policy this build does not know, a backup directory that is
// a regular file, and an mTLS binding policy the user service cannot parse.
func TestRunStart_FailsBeforeServing(t *testing.T) {
	tests := []struct {
		name  string
		setup func(t *testing.T, f *startFlags)
		check func(t *testing.T, err error)
	}{
		{
			name: "unknown audit failure policy",
			setup: func(t *testing.T, f *startFlags) {
				f.auditFailurePolicy = "shrug"
			},
			check: func(t *testing.T, err error) {
				var target *audit.InvalidFailurePolicyError
				if !errors.As(err, &target) || target.Value != "shrug" {
					t.Fatalf("runStart = %v (%T), want *audit.InvalidFailurePolicyError for %q", err, err, "shrug")
				}
			},
		},
		{
			name: "backup directory is a file",
			setup: func(t *testing.T, f *startFlags) {
				f.backupDir = filepath.Join(t.TempDir(), "backups")
				if err := os.WriteFile(f.backupDir, []byte("not a directory"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			},
			check: func(t *testing.T, err error) {
				var target *RestoreBackupError
				if !errors.As(err, &target) || target.Phase != "open-backup-store" {
					t.Fatalf("runStart = %v (%T), want *RestoreBackupError at open-backup-store", err, err)
				}
			},
		},
		{
			name: "invalid mtls binding policy",
			setup: func(t *testing.T, f *startFlags) {
				f.authEnabled = true
				f.mtlsBindingPolicy = "sometimes"
			},
			check: func(t *testing.T, err error) {
				var target *lifecycle.UserServiceError
				if !errors.As(err, &target) {
					t.Fatalf("runStart = %v (%T), want *lifecycle.UserServiceError", err, err)
				}
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := drawDaemonPorts()
			if err != nil {
				t.Fatalf("draw ports: %v", err)
			}
			f := fullStartFlags(t.TempDir(), p)
			tt.setup(t, f)
			tt.check(t, runStartUntilExit(t, f))
		})
	}
}

// fipsStart runs the start as a FIPS 140-3 node, with the floor wait
// shortened to wait.
func fipsStart(t *testing.T, wait time.Duration) {
	t.Helper()
	oldFIPS, oldWait := fipsEnabled, preBootWait
	fipsEnabled = func() bool { return true }
	preBootWait = wait
	t.Cleanup(func() { fipsEnabled, preBootWait = oldFIPS, oldWait })
}

// preBootNode captures the node's services when the start order passes,
// with the cluster floor read at that moment.
type preBootNode struct {
	node  atomic.Pointer[lifecycle.Node]
	floor atomic.Value // tenant.ClusterIsolationPolicy, or error
}

func capturePreBootNode(t *testing.T) *preBootNode {
	t.Helper()
	captured := &preBootNode{}
	old := preBootOrderDone
	preBootOrderDone = func(n *lifecycle.Node) {
		captured.node.Store(n)
		reader, ok := n.Tenant.(tenant.ClusterIsolationPolicyReader)
		if !ok {
			captured.floor.Store(fmt.Errorf("tenant service %T reads no floor", n.Tenant))
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		floor, err := reader.ClusterIsolationPolicy(ctx)
		if err != nil {
			captured.floor.Store(err)
			return
		}
		captured.floor.Store(floor)
	}
	t.Cleanup(func() { preBootOrderDone = old })
	return captured
}

func TestRunStart_Standalone_FIPSFloorStrictBeforeServing(t *testing.T) {
	fipsStart(t, 10*time.Second)
	captured := capturePreBootNode(t)
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		return runStartLaunch(t, standaloneStartFlags(t.TempDir(), p, string(database.BackendFile)), hookFired(serving))
	})
	defer func() {
		if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
			t.Errorf("runStart returned an error after a clean shutdown: %v", err)
		}
		resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
	}()

	// The floor read when the start order passed -- before any listener
	// was bound -- is strict.
	if got := captured.floor.Load(); got != tenant.ClusterIsolationPolicyStrict {
		t.Fatalf("cluster floor before serving = %v, want strict", got)
	}
}

func TestRunStart_Standalone_FIPSFloorUnconfirmedRefusesToStart(t *testing.T) {
	dataDir := t.TempDir()

	// A first, non-FIPS start leaves a stored floor no transition leads
	// away from, as a damaged or foreign store would: every write of the
	// floor is then refused, below BuildServices, in the real store.
	captured := capturePreBootNode(t)
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		return runStartLaunch(t, standaloneStartFlags(dataDir, p, string(database.BackendFile)), hookFired(serving))
	})
	node := captured.node.Load()
	if node == nil {
		t.Fatal("the start order did not pass on the first start")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := node.KV.Put(ctx, "__sys:cluster/isolation_policy", []byte("bogus")); err != nil {
		t.Fatalf("plant the stored floor: %v", err)
	}
	if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
		t.Fatalf("runStart returned an error after a clean shutdown: %v", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)

	// The FIPS start cannot confirm the strict floor and refuses to serve.
	fipsStart(t, time.Second)
	p, err := drawDaemonPorts()
	if err != nil {
		t.Fatalf("draw ports: %v", err)
	}
	start := time.Now()
	err = runStartUntilExit(t, standaloneStartFlags(dataDir, p, string(database.BackendFile)))
	var unconfirmed *lifecycle.IsolationFloorUnconfirmedError
	if !errors.As(err, &unconfirmed) {
		t.Fatalf("runStart = %v (%T), want *lifecycle.IsolationFloorUnconfirmedError", err, err)
	}
	if unconfirmed.Want != "strict" || unconfirmed.Current != "bogus" {
		t.Fatalf("unconfirmed floor = want %q stored %q, want strict over bogus", unconfirmed.Want, unconfirmed.Current)
	}
	if took := time.Since(start); took > 2*time.Minute {
		t.Fatalf("the refused start took %v; the floor wait was not bounded", took)
	}
}
