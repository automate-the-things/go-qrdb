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

//go:build !integration

package node

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// nodeSigkillHelperEnvVar gates TestHelperProcess_StandaloneNodeBoot1Kill so
// a normal `go test` run skips it; it only runs the crash scenario when
// re-exec'd by TestNewStandaloneNode_SurvivesSIGKILLRestart.
const nodeSigkillHelperEnvVar = "QRDB_NODE_SIGKILL_HELPER"

// nodeSigkillRootEnvVar carries the shared data directory between the
// parent test and the re-exec'd helper process.
const nodeSigkillRootEnvVar = "QRDB_NODE_SIGKILL_ROOT"

// nodeSigkillBackendEnvVar carries the storage.backend the helper boots on;
// unset means the config's default (pebble).
const nodeSigkillBackendEnvVar = "QRDB_NODE_SIGKILL_BACKEND"

// TestHelperProcess_StandaloneNodeBoot1Kill is re-exec'd as a subprocess by
// TestNewStandaloneNode_SurvivesSIGKILLRestart. It boots a fully sealed
// standalone node (passphrase strategy, auto-unseal via WithSealPassphrase),
// writes one key through the real KV service, and then self-delivers
// SIGKILL with zero cleanup — no n.Close(), no graceful barrier.Seal() — to
// reproduce a `docker kill` on an embedded qrdb node with process-boundary
// fidelity.
// sigkillAckedKVs are the Puts the helper process sees acknowledged before
// it SIGKILLs itself. The last ones are written immediately before the
// kill, so nothing but an fsync before the acknowledgement keeps them.
var sigkillAckedKVs = []struct{ key, value string }{
	{"alpha", "first boot value"},
	{"bravo", "acked before kill 1"},
	{"charlie", "acked before kill 2"},
	{"delta", "acked before kill 3"},
	{"echo", "acked immediately before kill"},
}

func TestHelperProcess_StandaloneNodeBoot1Kill(t *testing.T) {
	if os.Getenv(nodeSigkillHelperEnvVar) != "1" {
		t.Skip("helper process; only runs when re-exec'd by TestNewStandaloneNode_SurvivesSIGKILLRestart")
	}
	dataDir := os.Getenv(nodeSigkillRootEnvVar)
	if dataDir == "" {
		t.Fatal("helper process: " + nodeSigkillRootEnvVar + " not set")
	}

	cfg := sealedStandaloneConfig(t, dataDir)
	if backend := os.Getenv(nodeSigkillBackendEnvVar); backend != "" {
		cfg.Storage.Backend = backend
	}
	n, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("sigkill-test-passphrase")),
	)
	if err != nil {
		t.Fatalf("helper: NewStandaloneNode: %v", err)
	}
	if n.IsSealed() {
		t.Fatal("helper: node must be unsealed after WithSealPassphrase")
	}

	for _, kv := range sigkillAckedKVs {
		if err := n.KVService().Put(context.Background(), kv.key, []byte(kv.value)); err != nil {
			t.Fatalf("helper: KVService().Put(%s): %v", kv.key, err)
		}
	}

	// Deliberately no n.Close(). SIGKILL cannot be caught or deferred
	// around; this is the closest a unit test can get to `docker kill`
	// without an actual OS-level crash.
	if err := syscall.Kill(os.Getpid(), syscall.SIGKILL); err != nil {
		t.Fatalf("helper: self-SIGKILL failed: %v", err)
	}
}

// TestNewStandaloneNode_SurvivesSIGKILLRestart reproduces the production
// data-loss defect at the full SDK node level: a helper subprocess boots a
// passphrase-sealed standalone node, writes a key through the real KV
// service, and is killed with an uncatchable SIGKILL before any graceful
// shutdown step runs. The parent then reconstructs a node against the same
// data directory and passphrase — exactly what xkmsd does when restarting
// an embedded qrdb node after a crash — and the key must still be there.
//
// Before the fix (SyncWrites forced on for the seal store in
// buildNodeSealSubsystem) this failed with:
//
//	failed to create storage backend pebble: storage open: pebble: could
//	not open manifest file "MANIFEST-000001": quicraft/seal: decryption
//	failed
//
// because the seal store's root-key blob write was never durably
// persisted, so the second boot silently minted a fresh root key instead
// of recovering the one the first boot's data was encrypted under.
func TestNewStandaloneNode_SurvivesSIGKILLRestart(t *testing.T) {
	dataDir := t.TempDir()
	sigkillStandaloneNode(t, dataDir)
	requireSigkillAckedKVs(t, dataDir)
}

// helperProcessCommand re-executes this test binary to run the one test named
// helper, with env added to the environment. helper is a constant of the
// calling test: the name of a TestHelperProcess_* test of this package.
func helperProcessCommand(helper string, env ...string) *exec.Cmd {
	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
	cmd := exec.Command(os.Args[0], "-test.run=^"+helper+"$", "-test.v")
	cmd.Env = append(os.Environ(), env...)
	return cmd
}

// sigkillStandaloneNode runs TestHelperProcess_StandaloneNodeBoot1Kill on
// dataDir and requires that it died by SIGKILL.
func sigkillStandaloneNode(t *testing.T, dataDir string) {
	t.Helper()
	cmd := helperProcessCommand("TestHelperProcess_StandaloneNodeBoot1Kill",
		nodeSigkillHelperEnvVar+"=1",
		nodeSigkillRootEnvVar+"="+dataDir,
	)
	out, runErr := cmd.CombinedOutput()
	t.Logf("helper process output:\n%s", out)

	var exitErr *exec.ExitError
	require.True(t, errors.As(runErr, &exitErr), "helper process did not exit as expected (err=%v)", runErr)
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	require.True(t, ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL,
		"helper process did not die by SIGKILL: err=%v sys=%v", exitErr, exitErr.Sys())
}

// requireSigkillAckedKVs restarts the node on dataDir, the state SIGKILL left
// behind, and requires every key the helper process saw acknowledged.
func requireSigkillAckedKVs(t *testing.T, dataDir string) {
	t.Helper()
	cfg := sealedStandaloneConfig(t, dataDir)
	n2, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("sigkill-test-passphrase")),
	)
	require.NoError(t, err, "restart: NewStandaloneNode")
	require.NotNil(t, n2)
	defer func() { _ = n2.Close() }()

	require.False(t, n2.IsSealed(), "restart: node must unseal with the original passphrase")

	// Every Put the helper saw acknowledged before it SIGKILLed itself must
	// survive: an acknowledged write is durable (#1617). A standalone node
	// has no Raft WAL, so the Pebble store itself must fsync each write
	// before acknowledging it.
	for _, kv := range sigkillAckedKVs {
		got, err := n2.KVService().Get(context.Background(), kv.key)
		require.NoError(t, err, "restart: acknowledged key %q lost across SIGKILL", kv.key)
		require.Equal(t, kv.value, string(got), "restart: acknowledged key %q value", kv.key)
	}
}

// TestNewStandaloneNode_RefusesOtherBackendStoreAfterSIGKILL proves S1 on
// the state a crash leaves: a helper subprocess boots a sealed pebble node,
// acknowledges writes and dies by SIGKILL. A restart whose storage.backend
// names file is refused with *lifecycle.StoreBackendMismatchError before a
// file store is created, and a restart on pebble still reads every
// acknowledged key.
func TestNewStandaloneNode_RefusesOtherBackendStoreAfterSIGKILL(t *testing.T) {
	cases := []struct {
		stored, other database.BackendType
	}{
		{stored: database.BackendPebble, other: database.BackendFile},
		{stored: database.BackendFile, other: database.BackendPebble},
	}
	for _, c := range cases {
		t.Run(string(c.stored), func(t *testing.T) {
			dataDir := t.TempDir()

			// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
			cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess_StandaloneNodeBoot1Kill$", "-test.v")
			cmd.Env = append(os.Environ(),
				nodeSigkillHelperEnvVar+"=1",
				nodeSigkillRootEnvVar+"="+dataDir,
				nodeSigkillBackendEnvVar+"="+string(c.stored),
			)
			out, runErr := cmd.CombinedOutput()
			t.Logf("helper process output:\n%s", out)
			var exitErr *exec.ExitError
			require.True(t, errors.As(runErr, &exitErr), "helper process did not exit as expected (err=%v)", runErr)
			ws, ok := exitErr.Sys().(syscall.WaitStatus)
			require.True(t, ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL,
				"helper process did not die by SIGKILL: err=%v sys=%v", exitErr, exitErr.Sys())

			// --- Restart on another backend: refused ----------------------
			cfg := sealedStandaloneConfig(t, dataDir)
			cfg.Storage.Backend = string(c.other)
			n, err := NewStandaloneNode(
				context.Background(), cfg, nil,
				WithSealPassphrase([]byte("sigkill-test-passphrase")),
			)
			if n != nil {
				_ = n.Close()
			}
			var mm *lifecycle.StoreBackendMismatchError
			require.True(t, errors.As(err, &mm), "restart on %s: err = %v (%T), want *lifecycle.StoreBackendMismatchError", c.other, err, err)
			require.Equal(t, dataDir, mm.DataDir)
			require.Equal(t, c.stored, mm.Found)
			require.Equal(t, c.other, mm.Configured)
			_, statErr := os.Stat(filepath.Join(dataDir, string(c.other)))
			require.True(t, errors.Is(statErr, os.ErrNotExist), "%s root after the refusal: stat err = %v", c.other, statErr)

			// --- Restart on the backend the directory holds: served -------
			cfg = sealedStandaloneConfig(t, dataDir)
			cfg.Storage.Backend = string(c.stored)
			n2, err := NewStandaloneNode(
				context.Background(), cfg, nil,
				WithSealPassphrase([]byte("sigkill-test-passphrase")),
			)
			require.NoError(t, err, "restart on %s", c.stored)
			defer func() { _ = n2.Close() }()
			for _, kv := range sigkillAckedKVs {
				got, err := n2.KVService().Get(context.Background(), kv.key)
				require.NoError(t, err, "restart on %s: acknowledged key %q", c.stored, kv.key)
				require.Equal(t, kv.value, string(got), "restart on %s: acknowledged key %q value", c.stored, kv.key)
			}
		})
	}
}
