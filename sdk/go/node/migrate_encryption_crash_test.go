package node

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// Invariant M3 (plan 923): a crash or a power loss during a system
// encryption migration leaves every store under exactly one key, with a
// durable record of which. Invariant M4: a torn target is never served.
//
// The child boots a standalone node with strategy "none" under the
// power-loss recorder (pkg/util/fsync/powerloss), writes acknowledged keys,
// arms a cut at the k-th sync boundary the migration crosses and runs the
// real Node.EnableEncryption path. At the cut the child SIGKILLs itself and
// the parent restarts on the files the kill left behind.
//
// The cuts are the sync boundaries the recorder sees: each directory sync of
// a keyed copy (SyncStoreTree), each rename of a directory swap (fsync.Rename
// in swapDir) and each durable removal of a pre-migration backup. The seal
// store, which holds the journal (StorageBarrier.writeMigrationJournal) and
// the root key, opens through pebble.NewNoRecycleFS(nil) on vfs.Default, so
// its synced writes are not boundaries: each journal checkpoint lands
// between two cuts, and every journal phase from Copying to Complete is
// left durable by some cut.

const (
	migrateCrashHelperEnvVar = "QRDB_MIGRATE_CRASH_HELPER"
	migrateCrashRootEnvVar   = "QRDB_MIGRATE_CRASH_ROOT"
	migrateCrashCutEnvVar    = "QRDB_MIGRATE_CRASH_CUT"
	migrateCrashImageEnvVar  = "QRDB_MIGRATE_CRASH_IMAGE"
	// migrateCrashSyncsLine prefixes the line the uncut child prints with
	// the number of sync boundaries the migration crossed.
	migrateCrashSyncsLine = "MIGRATION_SYNCS="
	migrateCrashPass      = "migrate-crash-passphrase"
	migrateCrashKeys      = 20
)

// migrateCrashConfig is the standalone, seal-enabled, strategy-none node the
// crash tests migrate: one Pebble database, no protocol servers.
func migrateCrashConfig(dataDir string) *qrdbconfig.Config {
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
	return cfg
}

func migrateCrashKV(i int) (string, string) {
	return fmt.Sprintf("crash/%03d", i), fmt.Sprintf("value-%d", i)
}

func migrateCrashOptions() seal.MigrationOptions {
	return seal.MigrationOptions{
		TargetStrategy: seal.StrategyPassphrase,
		Mechanism:      seal.MechanismSwap,
		Availability:   seal.AvailabilityQuiesced,
		Credentials:    seal.MustCredentials(context.Background(), []byte(migrateCrashPass)),
	}
}

// TestHelperProcess_MigrateEncryptionCrash is the child: boot, write, cut
// at the k-th migration sync boundary. With no cut it prints the number of
// boundaries the migration crossed and exits cleanly.
func TestHelperProcess_MigrateEncryptionCrash(t *testing.T) {
	if os.Getenv(migrateCrashHelperEnvVar) != "1" {
		t.Skip("helper process; only runs when re-exec'd by the migrate-encryption crash tests")
	}
	ctx := context.Background()
	root := os.Getenv(migrateCrashRootEnvVar)
	cut, err := strconv.Atoi(os.Getenv(migrateCrashCutEnvVar))
	if root == "" || err != nil {
		t.Fatalf("helper: %s/%s not set", migrateCrashRootEnvVar, migrateCrashCutEnvVar)
	}
	// The data dir exists before the recorder starts, as a provisioned
	// directory does: the test is about the stores the node creates in it.
	if err := os.MkdirAll(filepath.Join(root, "data"), 0o700); err != nil {
		t.Fatalf("helper: %v", err)
	}
	r := powerloss.New(t, root, os.Getenv(migrateCrashImageEnvVar))

	n, err := NewStandaloneNode(ctx, migrateCrashConfig(filepath.Join(root, "data")), nil)
	if err != nil {
		t.Fatalf("helper: NewStandaloneNode: %v", err)
	}
	for i := 0; i < migrateCrashKeys; i++ {
		k, v := migrateCrashKV(i)
		if err := n.KVService().Put(ctx, k, []byte(v)); err != nil {
			t.Fatalf("helper: Put(%s): %v", k, err)
		}
	}

	// Make the pre-migration state durable, as a node that has been running a
	// while is: node bootstrap does not dir-sync the store directories it
	// creates in the data dir (pebble/, vector/) nor fsync .qrdb-run-mode, so
	// without this a power cut drops those stores whatever the migration does.
	// That gap belongs to bootstrap, not to the migration under test here.
	if err := database.SyncStoreTree(filepath.Join(root, "data")); err != nil {
		t.Fatalf("helper: sync pre-migration state: %v", err)
	}
	before := r.Syncs()
	if cut > 0 {
		r.CutAfter(before+cut, func() {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		})
	}
	if err := n.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, migrateCrashOptions()); err != nil {
		t.Fatalf("helper: EnableEncryption: %v", err)
	}
	fmt.Printf("%s%d\n", migrateCrashSyncsLine, r.Syncs()-before)
	_ = n.Close()
}

// runMigrateCrashChild runs the child with the cut at the k-th migration
// boundary (0: no cut) and returns its output and whether it was SIGKILLed.
func runMigrateCrashChild(t *testing.T, root, image string, cut int) (string, bool) {
	t.Helper()
	// #nosec G204,G702 -- re-exec of this test binary: argv[0] is os.Args[0], the path `go test` invoked, and every other argument is a compile-time literal. No shell is involved and nothing from outside the process reaches this argv.
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess_MigrateEncryptionCrash$", "-test.v")
	cmd.Env = append(os.Environ(),
		migrateCrashHelperEnvVar+"=1",
		migrateCrashRootEnvVar+"="+root,
		migrateCrashImageEnvVar+"="+image,
		migrateCrashCutEnvVar+"="+strconv.Itoa(cut),
	)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), false
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() && ws.Signal() == syscall.SIGKILL {
			return string(out), true
		}
	}
	t.Fatalf("cut %d: helper failed: %v\n%s", cut, err, out)
	return "", false
}

// migrationSyncs runs the uncut child and returns the number of sync
// boundaries the migration crossed.
func migrationSyncs(t *testing.T) int {
	t.Helper()
	out, killed := runMigrateCrashChild(t, t.TempDir(), t.TempDir(), 0)
	require.False(t, killed, "uncut helper was killed:\n%s", out)
	for _, line := range strings.Split(out, "\n") {
		if s, ok := strings.CutPrefix(line, migrateCrashSyncsLine); ok {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			require.NoError(t, err)
			require.Positive(t, n, "the migration crossed no sync boundary")
			return n
		}
	}
	t.Fatalf("uncut helper printed no %s line:\n%s", migrateCrashSyncsLine, out)
	return 0
}

// requireMigrationM3M4 restarts the node on dataDir and checks M3 and M4:
// it boots and unseals, the canonical root key names exactly one strategy,
// any journal left is terminal and names that strategy, no keyed copy or
// pre-migration backup is left beside a store (a second copy under the other
// key), every acknowledged key reads back (a torn target is never served),
// and the migration resumes to completion when it was rolled back. It
// returns the strategy the restart found: none (rolled back) or passphrase
// (rolled forward).
func requireMigrationM3M4(t *testing.T, dataDir string, cut int) seal.StrategyID {
	t.Helper()
	ctx := context.Background()
	n, err := NewStandaloneNode(ctx, migrateCrashConfig(dataDir), nil, WithSealPassphrase([]byte(migrateCrashPass)))
	require.NoError(t, err, "cut %d: restart", cut)
	defer func() { _ = n.Close() }()
	require.False(t, n.IsSealed(), "cut %d: restarted node is sealed", cut)

	strategy, err := canonicalRootKeyStrategy(ctx, n)
	require.NoError(t, err, "cut %d: canonical root key", cut)
	require.Contains(t, []seal.StrategyID{seal.StrategyNone, seal.StrategyPassphrase}, strategy,
		"cut %d: canonical root key strategy", cut)

	j, err := seal.LoadMigrationJournalFrom(ctx, seal.NewStorageAdapter(n.sealStore), canonicalRootKeyPath(n))
	require.NoError(t, err, "cut %d: migration journal", cut)
	if j != nil {
		require.True(t, j.Terminal(), "cut %d: journal left in phase %s after recovery", cut, j.Phase)
		if j.Committed() {
			require.Equal(t, j.TargetStrategy, strategy, "cut %d: committed journal names another key", cut)
		} else {
			require.Equal(t, seal.StrategyNone, strategy, "cut %d: failed journal but root key moved", cut)
		}
	}

	require.NoError(t, filepath.WalkDir(dataDir, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if d.IsDir() && (strings.HasSuffix(p, database.KeyedDirSuffix) || strings.HasSuffix(p, ".premigrate")) {
			return fmt.Errorf("cut %d: %s left beside its store after recovery", cut, p)
		}
		return nil
	}))

	requireMigrateCrashKeys(t, n, cut)
	if strategy == seal.StrategyNone {
		// Rolled back: the migration runs again to completion.
		require.NoError(t, n.EnableEncryption(ctx, service.BarrierScope{Kind: service.ScopeSystem}, migrateCrashOptions()),
			"cut %d: migration after a rollback", cut)
		again, err := canonicalRootKeyStrategy(ctx, n)
		require.NoError(t, err)
		require.Equal(t, seal.StrategyPassphrase, again, "cut %d: resumed migration", cut)
		requireMigrateCrashKeys(t, n, cut)
	}
	return strategy
}

func requireMigrateCrashKeys(t *testing.T, n *Node, cut int) {
	t.Helper()
	kv := n.KVService()
	require.NotNil(t, kv, "cut %d: KV service", cut)
	for i := 0; i < migrateCrashKeys; i++ {
		k, v := migrateCrashKV(i)
		got, err := kv.Get(context.Background(), k)
		require.NoError(t, err, "cut %d: acknowledged key %q", cut, k)
		require.Equal(t, v, string(got), "cut %d: value of %q", cut, k)
	}
}

// TestMigrateEncryption_SIGKILLMidMigration_ResumesOrRollsBack SIGKILLs the
// child at every sync boundary of the migration and restarts on the files
// the kill left behind.
func TestMigrateEncryption_SIGKILLMidMigration_ResumesOrRollsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("re-execs one node per migration sync boundary")
	}
	total := migrationSyncs(t)
	t.Logf("the migration crosses %d sync boundaries", total)
	outcomes := map[seal.StrategyID]int{}
	for cut := 1; cut <= total; cut++ {
		root := t.TempDir()
		out, killed := runMigrateCrashChild(t, root, t.TempDir(), cut)
		require.True(t, killed, "cut %d of %d: helper finished without the cut:\n%s", cut, total, out)
		s := requireMigrationM3M4(t, filepath.Join(root, "data"), cut)
		t.Logf("cut %d of %d: restart found the stores under %q", cut, total, s)
		outcomes[s]++
	}
	// The cuts span the commit point: some restarts roll back, some forward.
	require.Positive(t, outcomes[seal.StrategyNone], "no cut landed before the commit point")
	require.Positive(t, outcomes[seal.StrategyPassphrase], "no cut landed past the commit point")
}
