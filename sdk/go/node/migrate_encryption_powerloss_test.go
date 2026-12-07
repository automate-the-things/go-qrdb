//go:build linux

package node

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/util/fsync/powerloss"
)

// TestMigrateEncryption_PowerLossMidMigration_ResumesOrRollsBack is the
// power-loss form of the SIGKILL test. The child is the same; after the kill
// the data root is rebuilt from the recorder's image, which keeps only bytes
// that were fsynced (file data and directory entries) when the cut landed.
// The restart must then hold M3/M4 exactly as after a plain SIGKILL: every
// store under one key, named by the journal, and the migration resumed or
// rolled back.
//
// Stores the harness covers: every file written through filesys.Default,
// fsync.File/Dir/Rename and Pebble's default VFS, which includes the seal
// store (journal and root key) through NewNoRecycleFS(nil). Syncs made
// outside those paths are logged by Restore as UNOBSERVED and their bytes are
// dropped, so any such store shows up in the log and fails M3/M4 here.
func TestMigrateEncryption_PowerLossMidMigration_ResumesOrRollsBack(t *testing.T) {
	if testing.Short() {
		t.Skip("re-execs one node per migration sync boundary")
	}
	total := migrationSyncs(t)
	t.Logf("the migration crosses %d sync boundaries", total)
	outcomes := map[seal.StrategyID]int{}
	for cut := 1; cut <= total; cut++ {
		root, image := t.TempDir(), t.TempDir()
		out, killed := runMigrateCrashChild(t, root, image, cut)
		require.True(t, killed, "cut %d of %d: helper finished without the cut:\n%s", cut, total, out)
		t.Logf("cut %d of %d: image holds %d syncs", cut, total, powerloss.ImageSyncs(t, image))
		powerloss.Restore(t, root, image)
		s := requireMigrationM3M4(t, filepath.Join(root, "data"), cut)
		t.Logf("cut %d of %d: power-loss restart found the stores under %q", cut, total, s)
		outcomes[s]++
	}
	require.Positive(t, outcomes[seal.StrategyNone], "no cut landed before the commit point")
	require.Positive(t, outcomes[seal.StrategyPassphrase], "no cut landed past the commit point")
}
