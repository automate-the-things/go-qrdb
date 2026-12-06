// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build linux

package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealretire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// The raft-mode system migration does not go through Node.EnableEncryption
// (which refuses a clustered node): the daemon recodes the system barrier
// with recodeSystemBarrier and recovers at boot with recoverSystemMigration.
// These tests kill that path at every sync boundary the power-loss recorder
// sees, then boot and check M3/M4: every store is under exactly one key, any
// journal left names it, and the migration rolled back (and re-runs) or
// rolled forward.

const (
	recodeCrashHelperEnvVar = "QRDB_RECODE_CRASH_HELPER"
	recodeCrashRootEnvVar   = "QRDB_RECODE_CRASH_ROOT"
	recodeCrashImageEnvVar  = "QRDB_RECODE_CRASH_IMAGE"
	recodeCrashCutEnvVar    = "QRDB_RECODE_CRASH_CUT"
	recodeCrashSyncsLine    = "RECODE_SYNCS="
	recodeCrashRootKey      = "system/root-key"
	recodeCrashPass         = "daemon-migrate-pw"
	// recodeCrashL0Never is an L0 file count the helper's seal store never
	// reaches, so writes never stall with its automatic compactions off.
	recodeCrashL0Never = 1 << 20
	// recodeCrashWorkers bounds the cut helpers that run at once.
	recodeCrashWorkers = 8
)

var recodeCrashSecrets = map[string]string{"alpha": "alpha-recode-crash", "beta": "beta-recode-crash"}

type recodeCrashLayout struct{ seal, pebble, file, wal string }

func newRecodeCrashLayout(root string) recodeCrashLayout {
	return recodeCrashLayout{
		seal:   filepath.Join(root, "seal"),
		pebble: filepath.Join(root, "vector"),
		file:   filepath.Join(root, "sm", "shard-1-replica-1"),
		wal:    filepath.Join(root, "wal"),
	}
}

func (l recodeCrashLayout) stores() service.MigrationStores {
	return service.MigrationStores{Pebble: []string{l.pebble}, File: []string{l.file}}
}

func (l recodeCrashLayout) dirs() []string { return []string{l.pebble, l.file, l.wal} }

// TestHelperProcess_RecodeSystemCrash is the child: it builds a none-strategy
// system barrier on a real seal store plus a pebble, a file and a WAL store,
// then recodes it to a passphrase, killing itself with SIGKILL after the
// cut-th sync of the migration (none when the cut is 0).
func TestHelperProcess_RecodeSystemCrash(t *testing.T) {
	if os.Getenv(recodeCrashHelperEnvVar) != "1" {
		t.Skip("helper process; only runs when re-exec'd by the recode crash test")
	}
	ctx := context.Background()
	root := os.Getenv(recodeCrashRootEnvVar)
	cut, err := strconv.Atoi(os.Getenv(recodeCrashCutEnvVar))
	if root == "" || err != nil {
		t.Fatalf("helper: %s/%s not set", recodeCrashRootEnvVar, recodeCrashCutEnvVar)
	}
	r := powerloss.New(t, root, os.Getenv(recodeCrashImageEnvVar))
	l := newRecodeCrashLayout(root)
	if err := os.MkdirAll(l.wal, 0o700); err != nil {
		t.Fatalf("helper: %v", err)
	}
	// The cut points are the syncs the recode makes, so the counting run and
	// every cut run must cross the same ones. Pebble's automatic compactions
	// (L0 and tombstone elision) run on background goroutines and race the
	// recode's own flushes and compaction of the seal store: two such
	// compactions share a directory sync or not, and the same migration
	// crossed 176 to 178 boundaries, so a cut counted in one run never fired
	// in the next. With them off the seal store's tables change only when
	// the recode flushes or compacts it (sealretire.Compactor), the only
	// compaction the migration depends on.
	store, retirer, err := sealretire.OpenConfig(&pebblestore.Config{
		DataDir:                     l.seal,
		DisableAutomaticCompactions: true,
		L0StopWritesThreshold:       recodeCrashL0Never,
	}, nil)
	if err != nil {
		t.Fatalf("helper: open the seal store: %v", err)
	}
	source := newRecodeSourceBarrierOn(t, seal.NewStorageAdapter(store))
	putRecodeSealStoreSecrets(t, source, recodeCrashSecrets)
	enc := atrest.New(source)
	writeRecodePebbleStore(t, l.pebble, enc, map[string]string{"k": "pebble-v"})
	writeRecodeFileStore(t, l.file, enc, map[string]string{"k": "file-v"})
	before := r.Syncs()
	if cut > 0 {
		r.CutAfter(before+cut, func() {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		})
	}
	if err := recodeSystemBarrier(ctx, source, l.stores(), l.wal, validSystemMigrateOpts(),
		func() error { return retirer.Retire(ctx) }); err != nil {
		t.Fatalf("helper: recodeSystemBarrier: %v", err)
	}
	fmt.Printf("%s%d\n", recodeCrashSyncsLine, r.Syncs()-before)
}

func runRecodeCrashChild(t *testing.T, root, image string, cut int) (string, bool) {
	t.Helper()
	out, killed, err := execRecodeCrashChild(root, image, cut)
	if err != nil {
		t.Fatalf("cut %d: helper failed: %v\n%s", cut, err, out)
	}
	return out, killed
}

// execRecodeCrashChild runs the helper for one cut. It reports whether
// SIGKILL ended the helper, and an error for any other failure; it does not
// touch t, so the cut runs can execute on worker goroutines.
func execRecodeCrashChild(root, image string, cut int) (string, bool, error) {
	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess_RecodeSystemCrash$", "-test.v")
	cmd.Env = append(os.Environ(),
		recodeCrashHelperEnvVar+"=1",
		recodeCrashRootEnvVar+"="+root,
		recodeCrashImageEnvVar+"="+image,
		recodeCrashCutEnvVar+"="+strconv.Itoa(cut),
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), false, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
			return string(out), true, nil
		}
	}
	return string(out), false, err
}

// recodeCrashCut is one cut run: its directories and what the helper did.
type recodeCrashCut struct {
	root, image string
	out         string
	killed      bool
	err         error
}

// runRecodeCrashCuts runs the helper once per cut 1..total. The helpers are
// separate processes on separate directories, so they run side by side on a
// bounded pool; the caller checks each one afterwards on the test goroutine.
func runRecodeCrashCuts(t *testing.T, total int) []recodeCrashCut {
	t.Helper()
	cuts := make([]recodeCrashCut, total)
	for i := range cuts {
		cuts[i].root, cuts[i].image = t.TempDir(), t.TempDir()
	}
	workers := min(runtime.GOMAXPROCS(0), recodeCrashWorkers)
	next := make(chan int)
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for i := range next {
				c := &cuts[i]
				c.out, c.killed, c.err = execRecodeCrashChild(c.root, c.image, i+1)
			}
		})
	}
	for i := range cuts {
		next <- i
	}
	close(next)
	wg.Wait()
	return cuts
}

func recodeMigrationSyncs(t *testing.T) int {
	t.Helper()
	out, killed := runRecodeCrashChild(t, t.TempDir(), t.TempDir(), 0)
	if killed {
		t.Fatalf("uncut helper was killed:\n%s", out)
	}
	for _, line := range strings.Split(out, "\n") {
		if rest, ok := strings.CutPrefix(line, recodeCrashSyncsLine); ok {
			n, err := strconv.Atoi(strings.TrimSpace(rest))
			if err != nil || n < 1 {
				t.Fatalf("bad sync count %q", rest)
			}
			return n
		}
	}
	t.Fatalf("helper printed no sync count:\n%s", out)
	return 0
}

// recodeCrashBoot opens the seal store and runs the daemon's boot recovery.
func recodeCrashBoot(t *testing.T, l recodeCrashLayout) (seal.StorageBackend, *sealretire.Retirer, func()) {
	t.Helper()
	store, retirer, err := sealretire.Open(l.seal, nil)
	if err != nil {
		t.Fatalf("boot: open the seal store: %v", err)
	}
	backend := seal.NewStorageAdapter(store)
	if err := recoverSystemMigration(context.Background(), backend, retirer, recodeCrashRootKey, l.dirs()); err != nil {
		_ = store.Close()
		t.Fatalf("boot: recoverSystemMigration: %v", err)
	}
	return backend, retirer, func() { _ = store.Close() }
}

// requireRecodeM3M4 boots onto the crashed tree and returns the strategy it
// found every store under.
func requireRecodeM3M4(t *testing.T, root string, cut int) seal.StrategyID {
	t.Helper()
	ctx := context.Background()
	l := newRecodeCrashLayout(root)
	backend, retirer, closeStore := recodeCrashBoot(t, l)
	defer closeStore()

	if j, err := seal.LoadMigrationJournalFrom(ctx, backend, recodeCrashRootKey); err != nil || (j != nil && !j.Terminal()) {
		t.Fatalf("cut %d: journal after boot = %+v (err %v), want none or terminal", cut, j, err)
	}
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err == nil && d.IsDir() && (strings.HasSuffix(p, database.KeyedDirSuffix) || strings.HasSuffix(p, ".premigrate")) {
			t.Fatalf("cut %d: migration dir %s left after boot", cut, p)
		}
		return nil
	})

	strategy := seal.PersistedStrategyFrom(ctx, backend, recodeCrashRootKey)
	switch strategy {
	case seal.StrategyPassphrase:
		requireRecodeKeyed(t, backend, l, cut)
	case seal.StrategyNone:
		// Rolled back: the stores read under the old key, and the
		// migration runs again to the end.
		source, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
			seal.BarrierConfig{RootKeyPath: recodeCrashRootKey}, seal.NewNoneStrategy())
		if err != nil {
			t.Fatalf("cut %d: NewStorageBarrier: %v", cut, err)
		}
		if err := source.Unseal(ctx, seal.Credentials{}); err != nil {
			t.Fatalf("cut %d: unseal the rolled-back barrier: %v", cut, err)
		}
		assertRecodeSealStoreSecrets(t, source, recodeCrashSecrets)
		if got := readRecodePebbleStore(t, l.pebble, atrest.New(source), "k"); got != "pebble-v" {
			t.Fatalf("cut %d: rolled-back pebble value = %q, want %q", cut, got, "pebble-v")
		}
		if err := recodeSystemBarrier(ctx, source, l.stores(), l.wal, validSystemMigrateOpts(),
			func() error { return retirer.Retire(ctx) }); err != nil {
			t.Fatalf("cut %d: re-run after roll-back: %v", cut, err)
		}
		_ = source.Close()
		closeStore()
		backend, _, closeStore = recodeCrashBoot(t, l)
		requireRecodeKeyed(t, backend, l, cut)
	default:
		t.Fatalf("cut %d: persisted strategy %q, want %q or %q", cut, strategy, seal.StrategyNone, seal.StrategyPassphrase)
	}
	return strategy
}

func requireRecodeKeyed(t *testing.T, backend seal.StorageBackend, l recodeCrashLayout, cut int) {
	t.Helper()
	ctx := context.Background()
	strategy, err := seal.NewSoftwareStrategy(ctx, []byte(recodeCrashPass))
	if err != nil {
		t.Fatalf("NewSoftwareStrategy: %v", err)
	}
	keyed, err := seal.NewStorageBarrier(slog.New(slog.DiscardHandler), backend,
		seal.BarrierConfig{RootKeyPath: recodeCrashRootKey}, strategy)
	if err != nil {
		t.Fatalf("cut %d: NewStorageBarrier: %v", cut, err)
	}
	defer func() { _ = keyed.Close() }()
	if err := keyed.Unseal(ctx, seal.MustCredentials(ctx, []byte(recodeCrashPass))); err != nil {
		t.Fatalf("cut %d: unseal the keyed barrier: %v", cut, err)
	}
	assertRecodeSealStoreSecrets(t, keyed, recodeCrashSecrets)
	if got := readRecodePebbleStore(t, l.pebble, atrest.New(keyed), "k"); got != "pebble-v" {
		t.Fatalf("cut %d: keyed pebble value = %q, want %q", cut, got, "pebble-v")
	}
}

func TestRecodeSystemBarrier_SIGKILLAndPowerLossMidMigration_ResumesOrRollsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("re-execs one migration per sync boundary")
	}
	total := recodeMigrationSyncs(t)
	t.Logf("the recode crosses %d sync boundaries", total)
	for _, mode := range []string{"sigkill", "powerloss"} {
		t.Run(mode, func(t *testing.T) {
			outcomes := map[seal.StrategyID]int{}
			for i, c := range runRecodeCrashCuts(t, total) {
				cut := i + 1
				if c.err != nil {
					t.Fatalf("cut %d: helper failed: %v\n%s", cut, c.err, c.out)
				}
				if !c.killed {
					t.Fatalf("cut %d of %d: helper finished without the cut:\n%s", cut, total, c.out)
				}
				if mode == "powerloss" {
					powerloss.Restore(t, c.root, c.image)
				}
				outcomes[requireRecodeM3M4(t, c.root, cut)]++
			}
			t.Logf("outcomes: %v", outcomes)
			if outcomes[seal.StrategyNone] == 0 || outcomes[seal.StrategyPassphrase] == 0 {
				t.Fatalf("outcomes %v: the cuts must span the commit point", outcomes)
			}
		})
	}
}
