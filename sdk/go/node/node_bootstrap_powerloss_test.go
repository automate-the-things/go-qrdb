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

//go:build linux && !integration

package node

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

const (
	bootPowerLossHelperEnvVar = "QRDB_NODE_BOOT_POWERLOSS_HELPER"
	bootPowerLossRootEnvVar   = "QRDB_NODE_BOOT_POWERLOSS_ROOT"
	bootPowerLossModeEnvVar   = "QRDB_NODE_BOOT_POWERLOSS_MODE"
	bootPowerLossAddrEnvVar   = "QRDB_NODE_BOOT_POWERLOSS_ADDR"

	// The reboot helper (TestHelperProcess_NodeBootstrapPowerLossReboot)
	// reads the data directory, the cut, and what the cut run reported.
	bootPowerLossRebootEnvVar = "QRDB_NODE_BOOT_POWERLOSS_REBOOT"
	bootPowerLossDataEnvVar   = "QRDB_NODE_BOOT_POWERLOSS_DATA"
	bootPowerLossCutEnvVar    = "QRDB_NODE_BOOT_POWERLOSS_CUT"
	bootPowerLossBootedEnvVar = "QRDB_NODE_BOOT_POWERLOSS_BOOTED"
	bootPowerLossAckedEnvVar  = "QRDB_NODE_BOOT_POWERLOSS_ACKED"

	// bootPowerLossChildDeadline bounds each helper process: a boot and
	// three Puts, or a reboot and three Gets, take about a second, so a
	// helper still running after it is stuck and fails its cut.
	bootPowerLossChildDeadline = 90 * time.Second

	// bootPowerLossBooted is printed once the node constructor returned,
	// bootPowerLossAcked after each acknowledged Put, and bootPowerLossSyncs
	// with the boundary count at the end of an uncut run.
	bootPowerLossBooted = "BOOT-POWERLOSS-BOOTED"
	bootPowerLossAcked  = "BOOT-POWERLOSS-ACKED "
	bootPowerLossSyncs  = "BOOT-POWERLOSS-SYNCS "

	bootPowerLossKeys = 3
)

func bootPowerLossKV(i int) (string, string) {
	return fmt.Sprintf("boot/%03d", i), fmt.Sprintf("value-%d", i)
}

// bootPowerLossConfig is a node with its data directory at dataDir, which
// does not exist before the first boot, in mode (raft: a single member at
// addr).
func bootPowerLossConfig(dataDir, mode, addr string) *qrdbconfig.Config {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false) // not an authorization test; see testhelpers_test.go
	cfg.Raft.DataDir = dataDir
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendPebble)}}
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "none"
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false
	if mode == capabilities.ModeRaft {
		cfg.Raft.ReplicaID = 1
		cfg.Raft.RaftAddress = addr
		cfg.Raft.ListenAddress = addr
	}
	return cfg
}

// bootPowerLossNode boots the node of bootPowerLossConfig in mode.
func bootPowerLossNode(ctx context.Context, dataDir, mode, addr string) (*Node, error) {
	cfg := bootPowerLossConfig(dataDir, mode, addr)
	if mode == capabilities.ModeRaft {
		return NewClusteredNode(ctx, cfg, map[uint64]string{1: addr}, nil)
	}
	return NewStandaloneNode(ctx, cfg, nil)
}

// TestHelperProcess_NodeBootstrapPowerLoss is re-exec'd by
// TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode. It records every sync
// boundary under root from the first boot of a node on a data directory
// that does not exist yet to the last acknowledged Put; powerloss.FromEnv
// kills it with SIGKILL at the boundary the parent asks for.
func TestHelperProcess_NodeBootstrapPowerLoss(t *testing.T) {
	if os.Getenv(bootPowerLossHelperEnvVar) != "1" {
		t.Skip("helper process; only runs when re-exec'd by TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode")
	}
	ctx := context.Background()
	root := os.Getenv(bootPowerLossRootEnvVar)
	mode := os.Getenv(bootPowerLossModeEnvVar)
	if root == "" || mode == "" {
		t.Fatalf("helper: %s/%s not set", bootPowerLossRootEnvVar, bootPowerLossModeEnvVar)
	}
	r := powerloss.FromEnv(t, root)
	if r == nil {
		t.Fatalf("helper: %s not set", powerloss.EnvImage)
	}
	n, err := bootPowerLossNode(ctx, filepath.Join(root, "data"), mode, os.Getenv(bootPowerLossAddrEnvVar))
	if err != nil {
		t.Fatalf("helper: boot: %v", err)
	}
	fmt.Fprintln(os.Stdout, bootPowerLossBooted)
	for i := 0; i < bootPowerLossKeys; i++ {
		k, v := bootPowerLossKV(i)
		if err := n.KVService().Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("helper: Put(%s): %v", k, err)
		}
		fmt.Fprintf(os.Stdout, "%s%d\n", bootPowerLossAcked, i)
	}
	fmt.Fprintf(os.Stdout, "%s%d\n", bootPowerLossSyncs, r.Syncs())
	// No Close: the state under test is the one the last Put left.
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	select {}
}

// runBootPowerLossChild runs the helper in mode with its image in image and
// the power cut after boundary cut (0: no cut), and returns its output. The
// helper always ends by SIGKILL; any other end fails the test.
func runBootPowerLossChild(t *testing.T, root, image, mode, addr string, cut int) string {
	t.Helper()
	env := []string{
		bootPowerLossHelperEnvVar + "=1",
		bootPowerLossRootEnvVar + "=" + root,
		bootPowerLossModeEnvVar + "=" + mode,
		bootPowerLossAddrEnvVar + "=" + addr,
	}
	env = append(env, powerloss.Env(image, cut)...)
	out, err, timedOut := runBootPowerLossHelper("^TestHelperProcess_NodeBootstrapPowerLoss$", env)
	if timedOut {
		t.Fatalf("cut %d: helper still running after %s:\n%s", cut, bootPowerLossChildDeadline, out)
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
			return out
		}
	}
	t.Fatalf("cut %d: helper did not end by SIGKILL: %v\n%s", cut, err, out)
	return ""
}

// runBootPowerLossHelper re-execs this test binary to run the helper test
// matching run with env added, killing it at bootPowerLossChildDeadline. It
// returns the helper's output, its exit error, and whether the deadline
// killed it.
func runBootPowerLossHelper(run string, env []string) (string, error, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), bootPowerLossChildDeadline)
	defer cancel()
	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run="+run, "-test.v")
	cmd.Env = append(os.Environ(), env...)
	out, err := cmd.CombinedOutput()
	return string(out), err, ctx.Err() != nil
}

// bootPowerLossSyncCount returns the boundaries an uncut helper run crossed.
func bootPowerLossSyncCount(t *testing.T, mode, addr string) int {
	t.Helper()
	out := runBootPowerLossChild(t, t.TempDir(), t.TempDir(), mode, addr, 0)
	for _, line := range strings.Split(out, "\n") {
		if s, ok := strings.CutPrefix(line, bootPowerLossSyncs); ok {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			require.NoError(t, err)
			require.Positive(t, n, "the boot crossed no sync boundary")
			return n
		}
	}
	t.Fatalf("uncut helper printed no %s line:\n%s", bootPowerLossSyncs, out)
	return 0
}

// TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode cuts the power at every
// sync boundary from the first boot of a node on a new data directory to its
// last acknowledged Put, restores the durable image a power loss leaves, and
// reboots. Every Put the helper saw acknowledged must read back, a marker
// that survived must name the mode, a boot that returned must have left the
// marker, and the node must boot again in its mode and refuse the other.
// A node that never synced the parent of a store directory it created
// (pebble/, vector/) or of its data directory loses all of it.
//
// The node seals with strategy "none", so its data stores are opened through
// the at-rest encrypting file system (localPebbleConfig: WrapVFS(nil,
// enc.Wrap)). Their WAL syncs reach the recorder only because a nil base
// resolves the default Pebble file system the recorder installs
// (pebble.the internal pebblevfs slot); a store that bypassed it would cross no
// boundary on a Put, and the cut after the last Put (cut 0) would lose the
// acknowledged keys.
func TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode(t *testing.T) {
	if testing.Short() {
		t.Skip("re-execs one node per boot sync boundary")
	}
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			addr := ""
			if mode == capabilities.ModeRaft {
				ports, err := qrdbdharness.ReserveUDPPorts(1)
				require.NoError(t, err)
				addr = "127.0.0.1:" + strconv.Itoa(ports[0])
			}
			total := bootPowerLossSyncCount(t, mode, addr)
			t.Logf("boot and %d Puts cross %d sync boundaries", bootPowerLossKeys, total)
			// Every cut is its own pair of processes on its own directories
			// (and, in raft mode, its own address), so the cuts run side by
			// side, at most bootPowerLossWorkers at once.
			slots := make(chan struct{}, bootPowerLossWorkers())
			// The last run (cut 0) has no cut: the power is lost right after
			// the last acknowledged Put, past every boundary the run crossed.
			for i := 1; i <= total+1; i++ {
				cut := i % (total + 1)
				t.Run("cut"+strconv.Itoa(cut), func(t *testing.T) {
					t.Parallel()
					slots <- struct{}{}
					defer func() { <-slots }()
					cutAddr := addr
					if mode == capabilities.ModeRaft {
						ports, err := qrdbdharness.ReserveUDPPorts(1)
						require.NoError(t, err)
						cutAddr = "127.0.0.1:" + strconv.Itoa(ports[0])
					}
					root, image := t.TempDir(), t.TempDir()
					out := runBootPowerLossChild(t, root, image, mode, cutAddr, cut)
					powerloss.Restore(t, root, image)
					booted, acked := bootPowerLossOutcome(out)
					runBootPowerLossReboot(t, filepath.Join(root, "data"), mode, cutAddr, cut, booted, acked)
				})
			}
		})
	}
}

// bootPowerLossWorkers is how many cuts run at once: half the processors,
// at least two and at most thirty-two, each cut being two node processes in
// turn.
func bootPowerLossWorkers() int {
	return min(max(runtime.GOMAXPROCS(0)/2, 2), 32)
}

// bootPowerLossOutcome reads a cut run's output: whether its boot returned,
// and how many Puts it saw acknowledged.
func bootPowerLossOutcome(out string) (bool, int) {
	acked := 0
	for _, line := range strings.Split(out, "\n") {
		if strings.HasPrefix(line, bootPowerLossAcked) {
			acked++
		}
	}
	return strings.Contains(out, bootPowerLossBooted), acked
}

// runBootPowerLossReboot runs requireBootPowerLossState in a helper process
// (TestHelperProcess_NodeBootstrapPowerLossReboot) and fails the cut unless
// that helper passed.
func runBootPowerLossReboot(t *testing.T, dataDir, mode, addr string, cut int, booted bool, acked int) {
	t.Helper()
	out, err, timedOut := runBootPowerLossHelper("^TestHelperProcess_NodeBootstrapPowerLossReboot$", []string{
		bootPowerLossRebootEnvVar + "=1",
		bootPowerLossDataEnvVar + "=" + dataDir,
		bootPowerLossModeEnvVar + "=" + mode,
		bootPowerLossAddrEnvVar + "=" + addr,
		bootPowerLossCutEnvVar + "=" + strconv.Itoa(cut),
		bootPowerLossBootedEnvVar + "=" + strconv.FormatBool(booted),
		bootPowerLossAckedEnvVar + "=" + strconv.Itoa(acked),
	})
	if timedOut {
		t.Fatalf("cut %d: reboot still running after %s:\n%s", cut, bootPowerLossChildDeadline, out)
	}
	if err != nil || !strings.Contains(out, "--- PASS: TestHelperProcess_NodeBootstrapPowerLossReboot") {
		t.Fatalf("cut %d: reboot after the power loss: %v\n%s", cut, err, out)
	}
}

// TestHelperProcess_NodeBootstrapPowerLossReboot is re-exec'd by
// TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode once a cut's durable
// image is restored: it reboots the node there and checks what the cut run
// acknowledged (requireBootPowerLossState).
func TestHelperProcess_NodeBootstrapPowerLossReboot(t *testing.T) {
	if os.Getenv(bootPowerLossRebootEnvVar) != "1" {
		t.Skip("helper process; only runs when re-exec'd by TestNodeBootstrap_PowerLoss_KeepsStoresAndRunMode")
	}
	cut, err := strconv.Atoi(os.Getenv(bootPowerLossCutEnvVar))
	require.NoError(t, err)
	booted, err := strconv.ParseBool(os.Getenv(bootPowerLossBootedEnvVar))
	require.NoError(t, err)
	acked, err := strconv.Atoi(os.Getenv(bootPowerLossAckedEnvVar))
	require.NoError(t, err)
	requireBootPowerLossState(t, os.Getenv(bootPowerLossDataEnvVar), os.Getenv(bootPowerLossModeEnvVar),
		os.Getenv(bootPowerLossAddrEnvVar), cut, booted, acked)
}

// requireBootPowerLossState reboots the node on the restored dataDir and
// checks it against the cut run: booted is whether its boot returned, and
// acked how many Puts it saw acknowledged before the cut.
func requireBootPowerLossState(t *testing.T, dataDir, mode, addr string, cut int, booted bool, acked int) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dataDir, ".qrdb-run-mode")) // #nosec G304 -- the test's own directory
	switch {
	case errors.Is(err, os.ErrNotExist):
		require.False(t, booted, "cut %d: the boot returned but its run-mode marker is lost", cut)
	case err != nil:
		t.Fatalf("cut %d: read run-mode marker: %v", cut, err)
	default:
		require.Equal(t, mode, strings.TrimSpace(string(data)), "cut %d: run-mode marker", cut)
	}

	ctx := context.Background()
	n, err := bootPowerLossNode(ctx, dataDir, mode, addr)
	require.NoError(t, err, "cut %d (booted=%v, %d Puts acknowledged): reboot after the power loss", cut, booted, acked)
	defer func() { _ = n.Close() }()
	for i := 0; i < acked; i++ {
		k, v := bootPowerLossKV(i)
		got, err := n.KVService().Get(ctx, k)
		require.NoError(t, err, "cut %d: acknowledged key %q lost across the power loss", cut, k)
		require.Equal(t, v, string(got), "cut %d: acknowledged key %q", cut, k)
	}
	other := capabilities.ModeStandalone
	if mode == capabilities.ModeStandalone {
		other = capabilities.ModeRaft
	}
	var mismatch *lifecycle.RunModeMismatchError
	require.ErrorAs(t, lifecycle.ClaimRunMode(dataDir, other), &mismatch, "cut %d: the rebooted node's data dir must refuse mode %s", cut, other)
}
