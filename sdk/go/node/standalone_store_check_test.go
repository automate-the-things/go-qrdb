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

package node

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

func dataDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	slices.Sort(names)
	return names
}

// A seal-disabled boot over a data directory holding another backend's
// node store is refused before the backup destination is opened and before
// the run mode is claimed: the refused upgrade creates no backup repository
// and leaves the data directory as it was.
func TestNewStandaloneNode_BackendMismatch_TouchesNeitherBackupNorDataDir(t *testing.T) {
	dataDir := t.TempDir()
	writePebbleNodeStore(t, dataDir)
	before := dataDirNames(t, dataDir)

	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendFile))
	destination := filepath.Join(t.TempDir(), "repo")
	cfg.Backup.Destination = localDestination(destination)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	if n != nil {
		_ = n.Close()
	}
	var mm *lifecycle.StoreBackendMismatchError
	require.True(t, errors.As(err, &mm), "err = %v (%T), want *lifecycle.StoreBackendMismatchError", err, err)
	var sce *StorageCreateError
	require.True(t, errors.As(err, &sce), "err = %v (%T), want *StorageCreateError", err, err)
	require.Equal(t, database.BackendPebble, mm.Found)
	require.Equal(t, database.BackendFile, mm.Configured)

	_, statErr := os.Stat(destination)
	require.True(t, errors.Is(statErr, os.ErrNotExist), "backup destination after the refusal: stat = %v, want not exist", statErr)
	require.Equal(t, before, dataDirNames(t, dataDir), "the refused boot changed the data directory")
}

// With the backends matching, the same boot opens the backup destination
// and the store: the early check refuses only the mismatch.
func TestNewStandaloneNode_BackendMatch_BootsWithBackupDestination(t *testing.T) {
	dataDir := t.TempDir()
	writePebbleNodeStore(t, dataDir)
	cfg := unsealedStandaloneConfig(dataDir, string(database.BackendPebble))
	cfg.Backup.Destination = localDestination(filepath.Join(t.TempDir(), "repo"))

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NoError(t, n.Close())
}

// A configuration error is still reported before any side effect.
func TestCheckStandaloneNodeStore_ConfigError(t *testing.T) {
	cfg := unsealedStandaloneConfig("", string(database.BackendPebble))
	var ce *ConfigError
	require.ErrorAs(t, checkStandaloneNodeStore(cfg), &ce)
	require.NoError(t, checkStandaloneNodeStore(unsealedStandaloneConfig("", string(database.BackendMemory))))
}
