// Copyright (c) 2025 Jeremy Hahn
// Copyright (c) 2025 Automate The Things, LLC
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

//go:build !integration

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// The SIGKILL migration harness re-execs this test binary as a child that
// boots a none-strategy standalone node, writes data, and runs the real
// system encryption migration (none -> passphrase) with the system barrier
// routed through migrateKillBackend. The backend SIGKILLs the child right
// after its Nth durable key-choice write: a migration-journal checkpoint or
// the canonical root-key adoption. The parent restarts the node from what the
// kill left and checks invariant M3 (plan 923): every store opens under
// exactly one key, the one the journal named at the kill.
const (
	migrateKillHelperEnv = "QRDB_MIGRATE_KILL_HELPER"
	migrateKillRootEnv   = "QRDB_MIGRATE_KILL_ROOT"
	migrateKillAtEnv     = "QRDB_MIGRATE_KILL_AT"
	migrateKillPass      = "migrate-kill-pass"
	// migrateKillPointTag prefixes the child's report of the write it died
	// after; migrateKillDoneTag reports a migration that ran past every kill
	// point.
	migrateKillPointTag = "MIGRATE-KILLPOINT "
	migrateKillDoneTag  = "MIGRATE-DONE "
	// migrateKillMaxPoints bounds the sweep: a migration with more key-choice
	// writes than this is a harness defect, not a longer sweep.
	migrateKillMaxPoints = 64
)

// migrateKillKVs and migrateKillSecrets are the acknowledged data the child
// writes before the migration: every one must read back after the restart.
var (
	migrateKillKVs = func() map[string]string {
		kvs := make(map[string]string, 50)
		for i := 0; i < 50; i++ {
			kvs[fmt.Sprintf("kill/key/%03d", i)] = fmt.Sprintf("kill-value-%d", i)
		}
		return kvs
	}()
	migrateKillSecrets = map[string][]byte{
		"db-primary":  []byte("migrate-kill-secret-one"),
		"api-signing": []byte("migrate-kill-secret-two"),
	}
)

// migrateKillPoint is what the child reports about the write it died after.
type migrateKillPoint struct {
	Key       string              `json:"key"`
	Phase     seal.MigrationPhase `json:"phase"`
	Committed bool                `json:"committed"`
	StoreDirs []string            `json:"store_dirs"`
}

// migrateKillBackend counts the key-choice writes (journal checkpoints and
// canonical root-key puts) and SIGKILLs the process after the killAt-th one
// returns, so the write itself is as durable as the store makes it.
type migrateKillBackend struct {
	seal.StorageBackend
	journalKey string
	rootKey    string
	killAt     int

	mu        sync.Mutex
	writes    int
	committed bool
	storeDirs []string
}

func (b *migrateKillBackend) Put(ctx context.Context, key string, value []byte) error {
	if err := b.StorageBackend.Put(ctx, key, value); err != nil {
		return err
	}
	if key != b.journalKey && key != b.rootKey {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	point := migrateKillPoint{Key: "root"}
	if key == b.journalKey {
		var j seal.MigrationJournal
		if err := json.Unmarshal(value, &j); err != nil {
			return fmt.Errorf("decode the journal checkpoint: %w", err)
		}
		point.Key, point.Phase = "journal", j.Phase
		if j.Committed() {
			b.committed = true
		}
		if len(j.StoreDirs) > 0 {
			b.storeDirs = append([]string(nil), j.StoreDirs...)
		}
	}
	b.writes++
	if b.writes < b.killAt {
		return nil
	}
	point.Committed, point.StoreDirs = b.committed, b.storeDirs
	line, err := json.Marshal(point)
	if err != nil {
		return err
	}
	fmt.Fprintf(os.Stdout, "\n%s%s\n", migrateKillPointTag, line)
	_ = os.Stdout.Sync()
	return syscall.Kill(os.Getpid(), syscall.SIGKILL)
}

// TestHelperProcess_MigrateEncryptionKill is the re-exec'd child. It never
// runs on its own.
func TestHelperProcess_MigrateEncryptionKill(t *testing.T) {
	if os.Getenv(migrateKillHelperEnv) != "1" {
		t.Log("helper process; only runs when re-exec'd by TestMigrateEncryption_SIGKILLMidMigration_ResumesOrRollsBack")
		return
	}
	ctx := context.Background()
	dataDir := os.Getenv(migrateKillRootEnv)
	killAt, err := strconv.Atoi(os.Getenv(migrateKillAtEnv))
	if dataDir == "" || err != nil {
		t.Fatalf("helper: %s=%q, %s: %v", migrateKillRootEnv, dataDir, migrateKillAtEnv, err)
	}
	n, err := NewStandaloneNode(ctx, stagedFaultConfig(dataDir), nil)
	if err != nil {
		t.Fatalf("helper: NewStandaloneNode: %v", err)
	}
	for k, v := range migrateKillKVs {
		if err := n.KVService().Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("helper: Put(%s): %v", k, err)
		}
	}
	for name, secret := range migrateKillSecrets {
		if err := n.Client().SealStore().SealStorePut(ctx, &transport.SealStorePutRequest{Name: name, Secret: secret}); err != nil {
			t.Fatalf("helper: SealStorePut(%s): %v", name, err)
		}
	}
	// Route the system barrier through the killing backend: the same seal
	// store, the same barrier config (newFaultNode's seam).
	cfg := n.barrier.Load().Config()
	kb := &migrateKillBackend{
		StorageBackend: seal.NewStorageAdapter(n.sealStore),
		journalKey:     cfg.RootKeyPath + ".migration",
		rootKey:        cfg.RootKeyPath,
		killAt:         killAt,
	}
	killing, err := seal.NewStorageBarrier(n.logger, kb, cfg, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("helper: NewStorageBarrier: %v", err)
	}
	if err := killing.Unseal(ctx, seal.Credentials{}); err != nil {
		t.Fatalf("helper: Unseal: %v", err)
	}
	n.barrier.Store(killing)
	n.barrierRegistry.Load().SetSystemBarrier(killing)

	opts := seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(ctx, []byte(migrateKillPass)),
	}
	merr := n.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, opts)
	fmt.Fprintf(os.Stdout, "\n%s%v\n", migrateKillDoneTag, merr)
	_ = n.Close()
}

// runMigrateKillChild runs the child against dataDir, killing it after the
// killAt-th key-choice write. It returns the kill point the child reported,
// or nil when the migration ran past every kill point.
func runMigrateKillChild(t *testing.T, dataDir string, killAt int) *migrateKillPoint {
	t.Helper()
	cmd := helperProcessCommand("TestHelperProcess_MigrateEncryptionKill",
		migrateKillHelperEnv+"=1",
		migrateKillRootEnv+"="+dataDir,
		migrateKillAtEnv+"="+strconv.Itoa(killAt),
	)
	out, runErr := cmd.CombinedOutput()
	var exitErr *exec.ExitError
	if !errors.As(runErr, &exitErr) {
		require.NoErrorf(t, runErr, "child (kill at %d) output:\n%s", killAt, out)
		require.Containsf(t, string(out), migrateKillDoneTag+"<nil>", "child (kill at %d) ran past every kill point but the migration failed:\n%s", killAt, out)
		return nil
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	require.Truef(t, ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL,
		"child (kill at %d) did not die by SIGKILL: %v\n%s", killAt, runErr, out)
	for _, line := range strings.Split(string(out), "\n") {
		if rest, found := strings.CutPrefix(line, migrateKillPointTag); found {
			var p migrateKillPoint
			require.NoError(t, json.Unmarshal([]byte(rest), &p))
			return &p
		}
	}
	t.Fatalf("child (kill at %d) died by SIGKILL without reporting its kill point:\n%s", killAt, out)
	return nil
}

// requireOneKey restarts the node over dataDir and checks M3: the canonical
// root key is the one the journal chose (the keyed one once the journal was
// committed, the source one before), the recovery left no journal, staging
// copy or backup, and every acknowledged write reads back through that key.
func requireOneKey(t *testing.T, dataDir string, p *migrateKillPoint, label string) {
	t.Helper()
	ctx := context.Background()
	rn, err := NewStandaloneNode(ctx, stagedFaultConfig(dataDir), nil, WithSealPassphrase([]byte(migrateKillPass)))
	require.NoErrorf(t, err, "%s: restart", label)
	defer func() { _ = rn.Close() }()
	require.Falsef(t, rn.IsSealed(), "%s: the restarted node must unseal", label)

	want := seal.StrategyNone
	if p.Committed {
		want = seal.StrategyPassphrase
	}
	got, err := canonicalRootKeyStrategy(ctx, rn)
	require.NoErrorf(t, err, "%s: canonical root key", label)
	require.Equalf(t, want, got, "%s: the canonical root key must be the one the journal chose (committed=%v)", label, p.Committed)
	j, err := rn.barrier.Load().LoadMigrationJournal(ctx)
	require.NoErrorf(t, err, "%s: load the migration journal", label)
	require.Nilf(t, j, "%s: the recovery must leave no migration journal", label)
	for _, dir := range p.StoreDirs {
		for _, leftover := range []string{dir + database.KeyedDirSuffix, dir + database.BackupDirSuffix} {
			_, serr := os.Stat(leftover)
			require.Truef(t, os.IsNotExist(serr), "%s: %s survived the recovery (a copy under the other key)", label, leftover)
		}
	}
	for k, v := range migrateKillKVs {
		val, gerr := rn.KVService().Get(ctx, k)
		require.NoErrorf(t, gerr, "%s: Get(%q)", label, k)
		require.Equalf(t, v, string(val), "%s: value of %q", label, k)
	}
	for name, secret := range migrateKillSecrets {
		resp, gerr := rn.Client().SealStore().SealStoreGet(ctx, &transport.SealStoreGetRequest{Name: name})
		require.NoErrorf(t, gerr, "%s: SealStoreGet(%q)", label, name)
		require.Equalf(t, secret, resp.Secret, "%s: secret %q", label, name)
	}
}

// TestMigrateEncryption_SIGKILLMidMigration_ResumesOrRollsBack kills the
// real system encryption migration of a standalone node after each of its
// key-choice writes, and, at the commit checkpoint, between and inside each
// directory swap. After every kill the restart must open every store under
// exactly one key, the one the journal named: the source key (rolled back)
// before the journal commits, the keyed one (rolled forward) after.
//
// A clustered (raft) node refuses the SDK's system-scope migration
// (nodeMigrationProvider.StoreDirs); its system migration is qrdbd's
// recodeSystemBarrier, killed the same way by
// TestRecodeSystemBarrier_SIGKILLMidMigration_ResumesOrRollsBack.
func TestMigrateEncryption_SIGKILLMidMigration_ResumesOrRollsBack(t *testing.T) {
	sawRollback, sawRollForward, sawSwaps := false, false, false
	for killAt := 1; ; killAt++ {
		require.LessOrEqualf(t, killAt, migrateKillMaxPoints, "the migration never ran past its kill points")
		dataDir := t.TempDir()
		p := runMigrateKillChild(t, dataDir, killAt)
		if p == nil {
			break
		}
		label := fmt.Sprintf("kill after write %d (%s %s)", killAt, p.Key, p.Phase)
		if p.Key == "journal" && p.Phase == seal.PhaseCommitting && !sawSwaps {
			// The first commit checkpoint: no swap has begun. (Each swap
			// writes the journal again in the same phase; the kill itself
			// leaves the state of those later checkpoints.) Replay the states a kill inside the
			// swaps leaves (the renames are durable, so SIGKILL leaves the
			// same tree): the first i stores swapped, store i moved aside
			// with its keyed copy not yet in place.
			sawSwaps = true
			require.NotEmptyf(t, p.StoreDirs, "%s: the commit checkpoint names no store", label)
			for i := range p.StoreDirs {
				swapDir := t.TempDir()
				sp := runMigrateKillChild(t, swapDir, killAt)
				require.NotNil(t, sp)
				for _, done := range sp.StoreDirs[:i] {
					require.NoError(t, database.SwapStoreDir(done))
				}
				half := sp.StoreDirs[i]
				if _, serr := os.Stat(half); serr == nil {
					require.NoError(t, os.Rename(half, half+database.BackupDirSuffix))
				}
				requireOneKey(t, swapDir, sp, fmt.Sprintf("%s, %d stores swapped, %s moved aside", label, i, half))
			}
		}
		if p.Committed {
			sawRollForward = true
		} else {
			sawRollback = true
		}
		requireOneKey(t, dataDir, p, label)
	}
	require.True(t, sawRollback, "no kill point fell before the commit")
	require.True(t, sawRollForward, "no kill point fell past the commit")
	require.True(t, sawSwaps, "no kill point fell at the commit checkpoint")
}
