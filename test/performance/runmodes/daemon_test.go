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

package runmodes

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
)

// runmodesBuildTags are the tags `make bench-run-modes` builds qrdbd with.
const runmodesBuildTags = "codec_json raft qrdb_sql qrdb_mysql qrdb_vector"

// recoveryTestKeys is how many acknowledged writes the daemon test puts
// before the SIGKILL: enough to prove they all survive, small enough that
// both modes finish well inside the package's time budget.
const recoveryTestKeys = 20

// buildQrdbd builds the daemon the benchmark drives; BuildBinary caches the
// build per process, so both modes share one compile.
func buildQrdbd(t *testing.T) string {
	t.Helper()
	bin, err := qrdbdharness.BuildBinary("./cmd/qrdbd",
		qrdbdharness.WithBuildTags(runmodesBuildTags),
		qrdbdharness.WithBinaryName("qrdbd-runmodes"))
	if err != nil {
		t.Fatalf("build qrdbd: %v", err)
	}
	return bin
}

// buildQrdb builds the CLI the daemon's SQL provisioning drives, with the
// tags `make bench-run-modes` builds it with.
func buildQrdb(t *testing.T) string {
	t.Helper()
	bin, err := qrdbdharness.BuildBinary("./cmd/qrdb",
		qrdbdharness.WithBuildTags(runmodesBuildTags),
		qrdbdharness.WithBinaryName("qrdb-runmodes"))
	if err != nil {
		t.Fatalf("build qrdb: %v", err)
	}
	return bin
}

// killSpy records the Kill MeasureRecovery issues, and the PID it hit, so
// the test proves recovery followed a SIGKILL, not a graceful stop.
type killSpy struct {
	*Daemon
	kills   int
	killPID int
}

func (k *killSpy) Kill() error {
	k.kills++
	k.killPID = k.PID()
	return k.Daemon.Kill()
}

// TestDaemonStartWarmAndRecovery drives a real qrdbd in each run mode
// (ruling 1350: standalone and one-replica raft) through what the
// benchmark measures: the first boot on an empty directory with its
// first-boot ceremony and SQL tenant provisioning, every KV, SQL and
// vector workload at one and two clients, a clean stop and warm restart, and a SIGKILL after
// acknowledged writes followed by recovery that reads them all back.
func TestDaemonStartWarmAndRecovery(t *testing.T) {
	bin := buildQrdbd(t)
	cli := buildQrdb(t)
	for _, mode := range []string{ModeStandalone, ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			dir := t.TempDir()
			logPath := filepath.Join(dir, "qrdbd.log")
			log, err := os.Create(logPath) // #nosec G304 -- the test's own temp dir
			if err != nil {
				t.Fatalf("log: %v", err)
			}
			defer func() { _ = log.Close() }()
			nodeDir := filepath.Join(dir, "node")

			d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Qrdb: cli, Mode: mode, Dir: nodeDir, SQL: true, Log: log})
			if err != nil {
				t.Fatalf("StartDaemon (log %s): %v", logPath, err)
			}
			defer func() { _ = d.Stop() }()
			if d.Startup <= 0 {
				t.Fatalf("first boot duration %v, want > 0", d.Startup)
			}
			if d.Mode() != mode || d.Address() == "" || d.DataDir() != filepath.Join(nodeDir, "data") {
				t.Fatalf("daemon reports mode %q, address %q, data dir %q", d.Mode(), d.Address(), d.DataDir())
			}
			if rss, err := PeakRSS(d.PID()); err != nil || rss <= 0 {
				t.Fatalf("PeakRSS(%d) = %d, %v; want > 0", d.PID(), rss, err)
			}
			if du, err := DiskBytes(d.DataDir()); err != nil || du <= 0 {
				t.Fatalf("DiskBytes(%s) = %d, %v; want > 0", d.DataDir(), du, err)
			}

			// Every workload family runs against the real daemon: RunWorkloads
			// skips a workload whose Needs fails, so all seven must show up.
			ws, err := Workloads([]string{"kv", "sql", "vector"})
			if err != nil {
				t.Fatalf("Workloads: %v", err)
			}
			const ops = 4
			clients := []int{1, 2}
			cells, err := RunWorkloads(ctx, d, ws, clients, Config{Ops: ops, Keys: 20, RangeWidth: 5, VectorDim: 4})
			if err != nil {
				t.Fatalf("RunWorkloads (log %s): %v", logPath, err)
			}
			got := map[string]bool{}
			for _, c := range cells {
				if c.Ops != ops || c.OpsPerS <= 0 {
					t.Fatalf("cell %s clients=%d: ops %d, ops/s %v; want %d, > 0", c.Workload, c.Clients, c.Ops, c.OpsPerS, ops)
				}
				got[fmt.Sprintf("%s/%d", c.Workload, c.Clients)] = true
			}
			names := []string{WorkloadKVPut, WorkloadKVGet, WorkloadKVRange, WorkloadSQLInsert, WorkloadSQLSelect, WorkloadVectorUpsert, WorkloadVectorSearch}
			for _, n := range names {
				for _, c := range clients {
					if k := fmt.Sprintf("%s/%d", n, c); !got[k] {
						t.Fatalf("no cell for %s (cells %v)", k, got)
					}
				}
			}
			if len(cells) != len(names)*len(clients) {
				t.Fatalf("%d cells, want %d", len(cells), len(names)*len(clients))
			}

			// Written before the clean stop: the warm restart keeps them.
			const warmPath = "bench/test/warm"
			if err := d.KV().Put(ctx, warmPath, []byte("warm")); err != nil {
				t.Fatalf("put %s: %v", warmPath, err)
			}
			warm, err := MeasureWarmStart(ctx, d)
			if err != nil {
				t.Fatalf("MeasureWarmStart (log %s): %v", logPath, err)
			}
			if warm <= 0 {
				t.Fatalf("warm start %v, want > 0", warm)
			}
			if got, err := d.KV().Get(ctx, warmPath); err != nil || string(got) != "warm" {
				t.Fatalf("after warm restart get %s = %q, %v", warmPath, got, err)
			}

			spy := &killSpy{Daemon: d}
			rec, err := MeasureRecovery(ctx, spy, recoveryTestKeys)
			if err != nil {
				t.Fatalf("MeasureRecovery (log %s): %v", logPath, err)
			}
			if rec <= 0 {
				t.Fatalf("recovery %v, want > 0", rec)
			}
			if spy.kills != 1 {
				t.Fatalf("MeasureRecovery killed %d times, want 1", spy.kills)
			}
			if spy.killPID == 0 || spy.killPID == d.PID() {
				t.Fatalf("recovered process PID %d, killed PID %d: want a new process", d.PID(), spy.killPID)
			}
			// Every write MeasureRecovery had acknowledged before the
			// SIGKILL is read back after the restart.
			for i := 0; i < recoveryTestKeys; i++ {
				key := fmt.Sprintf("bench/recovery/%08d", i)
				got, err := d.KV().Get(ctx, key)
				if err != nil {
					t.Fatalf("after recovery get %s: %v", key, err)
				}
				if !bytes.Equal(got, payload(i)) {
					t.Fatalf("after recovery %s = %q, want %q", key, got, payload(i))
				}
			}
		})
	}
}

func TestNewInvocationDirIsUniqueAndEmpty(t *testing.T) {
	work := filepath.Join(t.TempDir(), "work")
	a, err := NewInvocationDir(work)
	if err != nil {
		t.Fatalf("first NewInvocationDir: %v", err)
	}
	b, err := NewInvocationDir(work)
	if err != nil {
		t.Fatalf("second NewInvocationDir: %v", err)
	}
	if a == b {
		t.Fatalf("both invocations got %s", a)
	}
	for _, d := range []string{a, b} {
		if filepath.Dir(d) != work {
			t.Fatalf("%s is not beneath %s", d, work)
		}
		entries, err := os.ReadDir(d)
		if err != nil || len(entries) != 0 {
			t.Fatalf("%s: %d entries, %v; want an empty directory", d, len(entries), err)
		}
	}
}

func TestPrepareNodeDir(t *testing.T) {
	root := t.TempDir()

	fresh := filepath.Join(root, "fresh")
	if err := PrepareNodeDir(fresh); err != nil {
		t.Fatalf("absent dir: %v", err)
	}
	if fi, err := os.Stat(fresh); err != nil || !fi.IsDir() {
		t.Fatalf("absent dir not created: %v", err)
	}
	if err := PrepareNodeDir(fresh); err != nil {
		t.Fatalf("empty dir: %v", err)
	}

	occupied := filepath.Join(root, "occupied")
	if err := os.MkdirAll(filepath.Join(occupied, "data"), 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	err := PrepareNodeDir(occupied)
	var inUse *NodeDirInUseError
	if !errors.As(err, &inUse) {
		t.Fatalf("occupied dir: got %v, want *NodeDirInUseError", err)
	}
	if inUse.Dir != occupied {
		t.Fatalf("error names %s, want %s", inUse.Dir, occupied)
	}
}

// TestStartDaemonRefusesBadSetup drives StartDaemon into each setup step
// that can fail on a real filesystem, and checks the error names the step.
func TestStartDaemonRefusesBadSetup(t *testing.T) {
	ctx := context.Background()
	file := func(t *testing.T, path string) {
		t.Helper()
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	mkdir := func(t *testing.T, path string) {
		t.Helper()
		if err := os.MkdirAll(path, 0o700); err != nil {
			t.Fatalf("mkdir %s: %v", path, err)
		}
	}
	for _, tc := range []struct {
		name string
		// prepare lays out the node directory and returns the config.
		prepare func(t *testing.T, dir string) DaemonConfig
		step    string
	}{
		{"unknown mode", func(t *testing.T, dir string) DaemonConfig {
			return DaemonConfig{Mode: "cluster", Dir: dir}
		}, "mode"},
		{"work dir under a regular file", func(t *testing.T, dir string) DaemonConfig {
			file(t, filepath.Join(dir, "file"))
			return DaemonConfig{Mode: ModeStandalone, Dir: filepath.Join(dir, "file", "node")}
		}, "work dir"},
		{"data is a regular file", func(t *testing.T, dir string) DaemonConfig {
			file(t, filepath.Join(dir, "data"))
			return DaemonConfig{Mode: ModeStandalone, Dir: dir}
		}, "data dir"},
		{"config path is a directory", func(t *testing.T, dir string) DaemonConfig {
			mkdir(t, filepath.Join(dir, "qrdbd.yaml"))
			return DaemonConfig{Mode: ModeRaft, Dir: dir}
		}, "config"},
		{"tenant CA dir is a regular file", func(t *testing.T, dir string) DaemonConfig {
			file(t, filepath.Join(dir, "tenant-ca"))
			return DaemonConfig{Mode: ModeStandalone, Dir: dir}
		}, "tenant CA dir"},
		{"qrdbd binary missing", func(t *testing.T, dir string) DaemonConfig {
			return DaemonConfig{Qrdbd: filepath.Join(dir, "no-such-qrdbd"), Mode: ModeRaft, Dir: dir}
		}, "start qrdbd raft"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := tc.prepare(t, t.TempDir())
			d, err := StartDaemon(ctx, cfg)
			if d != nil {
				_ = d.Stop()
				t.Fatalf("StartDaemon returned a daemon on a bad setup")
			}
			var e *Error
			if !errors.As(err, &e) || e.Step != tc.step {
				t.Fatalf("got %v, want *Error at step %q", err, tc.step)
			}
		})
	}
}

// TestStartDaemonInitTimesOut starts a binary that is not qrdbd: it exits
// at once, nothing answers the first-boot ceremony, and StartDaemon gives
// up when the caller's deadline passes instead of hanging.
func TestStartDaemonInitTimesOut(t *testing.T) {
	notQrdbd, err := exec.LookPath("true")
	if err != nil {
		t.Fatalf("look up true: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: notQrdbd, Mode: ModeStandalone, Dir: t.TempDir()})
	if d != nil {
		_ = d.Stop()
		t.Fatal("StartDaemon returned a daemon with nothing serving")
	}
	var e *Error
	if !errors.As(err, &e) || e.Step != "init" {
		t.Fatalf("got %v, want *Error at step init", err)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("%v, want the deadline named", err)
	}
}

// TestStartDaemonSQLProvisionFails boots a real qrdbd with SQL on and a
// qrdb CLI path that does not exist: provisioning fails at its first CLI
// call, and StartDaemon stops the daemon it booted.
func TestStartDaemonSQLProvisionFails(t *testing.T) {
	bin := buildQrdbd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Qrdb: filepath.Join(dir, "no-such-qrdb"),
		Mode: ModeStandalone, Dir: filepath.Join(dir, "node"), SQL: true})
	if d != nil {
		_ = d.Stop()
		t.Fatal("StartDaemon returned a daemon whose SQL provisioning failed")
	}
	var e *Error
	if !errors.As(err, &e) || !strings.HasPrefix(e.Step, "tenant create") {
		t.Fatalf("got %v, want *Error at the tenant create step", err)
	}
}

// TestProvisionSQLStepFailures runs SQL provisioning on a real daemon with
// a qrdb CLI that answers some verbs and refuses one: each refusal is
// reported at its own step, and a CLI that only pretends to create the
// tenant leaves the MySQL wire refusing the tenant user at ping.
func TestProvisionSQLStepFailures(t *testing.T) {
	bin := buildQrdbd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Mode: ModeStandalone, Dir: filepath.Join(dir, "node")})
	if err != nil {
		t.Fatalf("StartDaemon: %v", err)
	}
	defer func() { _ = d.Stop() }()
	for _, tc := range []struct {
		name, refuse, step string
	}{
		{"database create", "database create", "database create runmodes --backend pebble"},
		{"update protocol", "database update-protocol", "database update-protocol runmodes --mysql"},
		{"tenant never created", "no verb", "ping sql"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli := filepath.Join(t.TempDir(), "qrdb")
			script := "#!/bin/sh\ncase \"$*\" in *\"" + tc.refuse + "\"*) echo refused; exit 3;; esac\nexit 0\n"
			if err := os.WriteFile(cli, []byte(script), 0o700); err != nil { // #nosec G306 -- the test's own CLI stand-in must be executable
				t.Fatalf("write CLI: %v", err)
			}
			d.cfg.Qrdb = cli
			err := d.provisionSQL(ctx)
			var e *Error
			if !errors.As(err, &e) || e.Step != tc.step {
				t.Fatalf("got %v, want *Error at step %q", err, tc.step)
			}
			if d.SQL() != nil {
				t.Fatal("a failed provisioning left a SQL pool on the daemon")
			}
		})
	}
}

// TestDaemonStopAndKillBeforeStart: a Daemon with no process stops and is
// killed without error, as the cleanup after a failed start relies on.
func TestDaemonStopAndKillBeforeStart(t *testing.T) {
	d := &Daemon{}
	if d.PID() != 0 || d.KV() != nil || d.Vector() != nil || d.SQL() != nil {
		t.Fatalf("unstarted daemon: PID %d, KV %v, Vector %v, SQL %v; want none", d.PID(), d.KV(), d.Vector(), d.SQL())
	}
	if err := d.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := d.Kill(); err != nil {
		t.Fatalf("Kill: %v", err)
	}
}
