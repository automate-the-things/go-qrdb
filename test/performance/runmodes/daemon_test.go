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
	for _, mode := range []string{ModeStandalone, ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			dir := t.TempDir()
			logPath := filepath.Join(dir, "qrdbd.log")
			log, err := os.Create(logPath)
			if err != nil {
				t.Fatalf("log: %v", err)
			}
			defer func() { _ = log.Close() }()
			nodeDir := filepath.Join(dir, "node")

			d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Mode: mode, Dir: nodeDir, SQL: true, Log: log})
			if err != nil {
				t.Fatalf("StartDaemon (log %s): %v", logPath, err)
			}
			defer func() { _ = d.Stop() }()
			if d.Startup <= 0 {
				t.Fatalf("first boot duration %v, want > 0", d.Startup)
			}
			if d.BenchSetup <= 0 {
				t.Fatalf("bench principal setup %v, want > 0 (timed apart from the first boot)", d.BenchSetup)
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

// TestDaemonStartStrictSeparation boots the harness under strict separation
// of duties, the RBAC posture every FIPS 140-only node forces, so the default
// build proves what the FIPS legs alone used to (#2265): the startup probe and
// the workloads run as the bench tenant's operator, never as the bootstrap
// admin, whose Owner grant the strict authorizer ignores.
func TestDaemonStartStrictSeparation(t *testing.T) {
	bin := buildQrdbd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "qrdbd.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatalf("log: %v", err)
	}
	defer func() { _ = log.Close() }()
	d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Mode: ModeStandalone, Dir: filepath.Join(dir, "node"),
		SQL: true, StrictSeparation: true, Log: log})
	if err != nil {
		t.Fatalf("StartDaemon under strict separation (log %s): %v", logPath, err)
	}
	defer func() { _ = d.Stop() }()

	// The posture is really strict: the bootstrap admin may not read data.
	d.mu.RLock()
	admin := d.adminClient
	d.mu.RUnlock()
	if _, err := admin.KV().Exists(ctx, "bench/startup-probe"); err == nil {
		t.Fatal("the bootstrap admin read a key under strict separation of duties: the posture is not strict")
	}

	const key = "bench/test/strict"
	if err := d.KV().Put(ctx, key, []byte("strict")); err != nil {
		t.Fatalf("put %s as the bench principal: %v", key, err)
	}
	if got, err := d.KV().Get(ctx, key); err != nil || string(got) != "strict" {
		t.Fatalf("get %s as the bench principal = %q, %v", key, got, err)
	}
	if err := d.SQL().PingContext(ctx); err != nil {
		t.Fatalf("ping provisioned SQL under strict separation: %v", err)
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
	notQrdbd := filepath.Join(t.TempDir(), "not-qrdbd")
	if err := os.WriteFile(notQrdbd, []byte("#!/bin/sh\nexit 0\n"), 0o700); err != nil {
		t.Fatalf("write stand-in binary: %v", err)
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

// TestProvisionSQLStepFailures runs each SQL provisioning step through the
// Go SDK admin client on a real daemon, out of order and twice: the MySQL
// wire refuses the tenant user before the tenant exists, a dial with an
// absent key pair fails at a grpc step, a repeated tenant or database
// create and a protocol update before the database exists are each
// reported at their own step and leave no SQL pool, and creating the tenant
// without an admin client reports errNotStarted.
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
	wantStep := func(t *testing.T, err error, step string) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || e.Step != step {
			t.Fatalf("got %v, want *Error at step %q", err, step)
		}
		if d.SQL() != nil {
			t.Fatal("a failed provisioning step left a SQL pool on the daemon")
		}
	}

	// The tenant does not exist yet: the MySQL wire refuses its user.
	wantStep(t, d.openSQL(ctx), "ping sql")

	missing := filepath.Join(dir, "absent")
	_, err = d.dial(ctx, &qrdbdharness.KeyPair{CertPath: missing + ".crt", KeyPath: missing + ".key"})
	var e *Error
	if !errors.As(err, &e) || !strings.HasPrefix(e.Step, "grpc ") {
		t.Fatalf("dial with absent key pair: got %v, want *Error at a grpc step", err)
	}

	if err := d.createSQLTenant(ctx); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	wantStep(t, d.createSQLTenant(ctx), "tenant create")

	user, err := d.dial(ctx, d.userKP)
	if err != nil {
		t.Fatalf("dial tenant user: %v", err)
	}
	defer func() { _ = user.Close() }()
	wantStep(t, enableMySQL(ctx, user.Database()), "database update-protocol")
	if err := createSQLDatabase(ctx, user.Database()); err != nil {
		t.Fatalf("create database: %v", err)
	}
	wantStep(t, createSQLDatabase(ctx, user.Database()), "database create")
	if err := enableMySQL(ctx, user.Database()); err != nil {
		t.Fatalf("enable MySQL: %v", err)
	}
	if err := d.openSQL(ctx); err != nil {
		t.Fatalf("open SQL after provisioning step by step: %v", err)
	}
	if err := d.SQL().PingContext(ctx); err != nil {
		t.Fatalf("ping provisioned SQL: %v", err)
	}

	// The whole provisioning on a node that already holds the tenant stops at
	// its first step.
	err = d.provisionSQL(ctx)
	if !errors.As(err, &e) || e.Step != "tenant create" {
		t.Fatalf("re-provision: got %v, want *Error at step %q", err, "tenant create")
	}

	d.closeClients()
	err = d.createSQLTenant(ctx)
	if !errors.As(err, &e) || e.Step != "tenant create" || !errors.Is(err, errNotStarted) {
		t.Fatalf("create tenant without an admin client: got %v, want errNotStarted at tenant create", err)
	}
}

// TestCreateBenchPrincipalSteps drives the bench principal's creation on a
// live node, one fresh bench tenant per case, through its success path and
// every step a real node refuses: the tenant exists, the tenant admin's key
// pair cannot be read, the user is refused, the certificate does not parse,
// the binding is refused.
func TestCreateBenchPrincipalSteps(t *testing.T) {
	bin := buildQrdbd(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dir := t.TempDir()
	d, err := StartDaemon(ctx, DaemonConfig{Qrdbd: bin, Mode: ModeStandalone, Dir: filepath.Join(dir, "node")})
	if err != nil {
		t.Fatalf("StartDaemon: %v", err)
	}
	defer func() { _ = d.Stop() }()
	d.mu.RLock()
	admin := d.adminClient
	d.mu.RUnlock()

	wantStep := func(t *testing.T, err error, step string) {
		t.Helper()
		var e *Error
		if !errors.As(err, &e) || e.Step != step {
			t.Fatalf("got %v, want *Error at step %q", err, step)
		}
	}
	// use points the daemon at a fresh bench tenant with its own
	// certificates under the tenant CA.
	use := func(t *testing.T, tenant string) {
		t.Helper()
		d.bench = benchIdentity{tenant: tenant, admin: tenant + "-admin", user: tenant + "-user"}
		certs := t.TempDir()
		if d.benchAdminKP, err = d.tenantCA.Issue(certs, qrdbdharness.WithSubject(d.bench.admin, tenant)); err != nil {
			t.Fatalf("issue tenant admin: %v", err)
		}
		if d.benchKP, err = d.tenantCA.Issue(certs, qrdbdharness.WithSubject(d.bench.user, tenant)); err != nil {
			t.Fatalf("issue bench user: %v", err)
		}
	}

	t.Run("tenant exists", func(t *testing.T) {
		// StartDaemon created the default bench tenant already.
		wantStep(t, d.createBenchPrincipal(ctx, admin), "bench tenant create")
	})
	t.Run("tenant admin key pair unreadable", func(t *testing.T) {
		use(t, "rmb-dial")
		missing := filepath.Join(t.TempDir(), "absent")
		d.benchAdminKP = &qrdbdharness.KeyPair{CertPEM: d.benchAdminKP.CertPEM, CertPath: missing + ".crt", KeyPath: missing + ".key"}
		err := d.createBenchPrincipal(ctx, admin)
		var e *Error
		if !errors.As(err, &e) || !strings.HasPrefix(e.Step, "grpc ") {
			t.Fatalf("got %v, want *Error at a grpc step", err)
		}
	})
	t.Run("user refused", func(t *testing.T) {
		// The bench user takes the tenant admin's name, which is taken.
		use(t, "rmb-user")
		d.bench.user = d.bench.admin
		wantStep(t, d.createBenchPrincipal(ctx, admin), "bench user create")
	})
	t.Run("certificate does not parse", func(t *testing.T) {
		use(t, "rmb-thumb")
		d.benchKP = &qrdbdharness.KeyPair{CertPEM: []byte("not a certificate")}
		wantStep(t, d.createBenchPrincipal(ctx, admin), "bench certificate thumbprint")
	})
	t.Run("binding refused", func(t *testing.T) {
		// The user presents the tenant admin's certificate, whose binding
		// belongs to the tenant admin.
		use(t, "rmb-bind")
		d.benchKP = d.benchAdminKP
		wantStep(t, d.createBenchPrincipal(ctx, admin), "bench certificate binding")
	})
	t.Run("created", func(t *testing.T) {
		use(t, "rmb-ok")
		if err := d.createBenchPrincipal(ctx, admin); err != nil {
			t.Fatalf("create bench principal: %v", err)
		}
		c, err := d.dial(ctx, d.benchKP)
		if err != nil {
			t.Fatalf("dial the new bench user: %v", err)
		}
		defer func() { _ = c.Close() }()
		if _, err := c.KV().Exists(ctx, "bench/startup-probe"); err != nil {
			t.Fatalf("the new bench user cannot read kv: %v", err)
		}
	})

	// A boot that still has to create the bench principal stops, with the
	// process, at the refused step; so does a boot whose bench user cannot
	// dial.
	t.Run("boot refused at bench tenant create", func(t *testing.T) {
		if err := d.Stop(); err != nil {
			t.Fatalf("stop: %v", err)
		}
		d.bench = benchIdentity{tenant: benchTenant, admin: benchTenantAdmin, user: benchPrincipal}
		d.benchCreated = false
		wantStep(t, d.Restart(ctx), "bench tenant create")
		if d.KV() != nil {
			t.Fatal("a refused boot left a workload client on the daemon")
		}
	})
	t.Run("boot refused at bench user dial", func(t *testing.T) {
		d.benchCreated = true
		missing := filepath.Join(t.TempDir(), "absent")
		d.benchKP = &qrdbdharness.KeyPair{CertPath: missing + ".crt", KeyPath: missing + ".key"}
		err := d.Restart(ctx)
		var e *Error
		if !errors.As(err, &e) || !strings.HasPrefix(e.Step, "grpc ") {
			t.Fatalf("got %v, want *Error at a grpc step", err)
		}
		if d.KV() != nil {
			t.Fatal("a refused boot left a workload client on the daemon")
		}
	})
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
