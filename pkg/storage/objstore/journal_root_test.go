package objstore

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPhysicalJournalRoot covers how the journal tree of a data root resolves
// while the tree, or directories above it, do not exist: through the deepest
// existing ancestor, symlinks resolved, the missing tail joined back.
func TestPhysicalJournalRoot(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	require.NoError(t, err)
	target := filepath.Join(base, "target")
	require.NoError(t, os.Mkdir(target, 0o700))
	alias := filepath.Join(base, "alias")
	require.NoError(t, os.Symlink(target, alias))

	for name, tail := range map[string]string{
		"journal missing":            "db",
		"parent missing":             filepath.Join("a", "db"),
		"two levels above it absent": filepath.Join("a", "b", "db"),
	} {
		t.Run(name, func(t *testing.T) {
			got, err := physicalJournalRoot(filepath.Join(alias, tail))
			require.NoError(t, err)
			assert.Equal(t, filepath.Join(target, tail)+journalTreeSuffix, got)
		})
	}

	t.Run("existing journal symlink followed", func(t *testing.T) {
		shared := filepath.Join(base, "shared")
		require.NoError(t, os.Mkdir(shared, 0o700))
		require.NoError(t, os.Symlink(shared, filepath.Join(target, "linked"+journalTreeSuffix)))
		got, err := physicalJournalRoot(filepath.Join(alias, "linked"))
		require.NoError(t, err)
		assert.Equal(t, shared, got)
	})

	t.Run("unresolvable journal refused", func(t *testing.T) {
		loop := filepath.Join(target, "loop"+journalTreeSuffix)
		require.NoError(t, os.Symlink(loop, loop))
		_, err := physicalJournalRoot(filepath.Join(alias, "loop"))
		require.Error(t, err)
		assert.NotErrorIs(t, err, os.ErrNotExist)
	})
}
