// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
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

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	pebblestore "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

// ---------------------------------------------------------------------------
// runStart: sealConfig.Enabled + initSealSubsystem failure
// (covers line 874-876 of runStart)
// ---------------------------------------------------------------------------

func TestRunStart_SealConfig_ShamirInvalidParams_ReturnsError(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Enabled:         true,
			Strategy:        "shamir",
			ShamirThreshold: 10,
			ShamirTotal:     2, // invalid: threshold > total
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "memory",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err = runStart(f)
	require.Error(t, err, "runStart must fail with invalid Shamir params")
	var sealErr *SealStrategyError
	require.True(t, errors.As(err, &sealErr), "error must be SealStrategyError, got %T: %v", err, err)
	assert.Equal(t, "shamir", sealErr.Strategy)
}

// ---------------------------------------------------------------------------
// runStart: volume pool wired into startup
//
// Exercises openConfiguredVolumes in runStart by setting
// storageConfig.VolumePools. Owner ruling 2026-10-06 flipped the DEFAULT:
// a pool that fails to open now fails qrdbd start outright (see
// TestRunStart_VolumePoolConfigured_DefaultFailsLoud below); the behavior
// this test exercises -- a pool that fails to open never aborts boot,
// invariant 6's old default -- is now opt-in via
// storageConfig.AllowDegradedVolumeBoot (--storage-allow-degraded-volume-boot). With
// it set, the SM still fails at initializeNode (unknown type) regardless of
// whether the configured pool opened.
// ---------------------------------------------------------------------------

func TestRunStart_VolumePoolConfigured_DegradedBootFailsAtSM(t *testing.T) {
	dir := t.TempDir()
	volDir := filepath.Join(dir, "vol1")

	f := &startFlags{Config: qrdbconfig.Config{
		Storage: qrdbconfig.StorageConfig{
			VolumePools: []qrdbconfig.VolumePoolConfig{
				{Name: "default", Path: volDir},
			},
			AllowDegradedVolumeBoot: true,
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "nonexistent-sm-vp",
			ListenAddress: "0.0.0.0:0",
			RaftAddress:   "127.0.0.1:0",
			ShardID:       1,
			ReplicaID:     1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err := runStart(f)
	require.Error(t, err)
	// Must fail at SM resolution, not at volume-pool setup: the degraded
	// boot opt-in let startup proceed past the pool that failed to open.
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr),
		"should fail with UnknownSMError, got %T: %v", err, err)
}

// TestRunStart_VolumePoolConfigured_DefaultFailsLoud proves the owner's
// 2026-10-06 ruling's default: the SAME unopenable pool as above, but
// WITHOUT --storage-allow-degraded-volume-boot, fails qrdbd start outright with a
// typed *volume.OpenAtBootError naming the pool and the reason -- startup
// never reaches SM resolution, so UnknownSMError must NOT be the error.
func TestRunStart_VolumePoolConfigured_DefaultFailsLoud(t *testing.T) {
	dir := t.TempDir()
	volDir := filepath.Join(dir, "vol1")

	f := &startFlags{Config: qrdbconfig.Config{
		Storage: qrdbconfig.StorageConfig{
			VolumePools: []qrdbconfig.VolumePoolConfig{
				{Name: "default", Path: volDir},
			},
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "nonexistent-sm-vp",
			ListenAddress: "0.0.0.0:0",
			RaftAddress:   "127.0.0.1:0",
			ShardID:       1,
			ReplicaID:     1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server:    qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err := runStart(f)
	require.Error(t, err)
	var bootErr *volume.OpenAtBootError
	require.True(t, errors.As(err, &bootErr),
		"should fail with *volume.OpenAtBootError, got %T: %v", err, err)
	require.Len(t, bootErr.Failures, 1)
	assert.Equal(t, "default", bootErr.Failures[0].Pool)
	assert.Contains(t, err.Error(), "default")
	assert.Contains(t, err.Error(), "allow-degraded-volume-boot")

	var smErr *UnknownSMError
	require.False(t, errors.As(err, &smErr),
		"must fail before SM resolution, not reach it: got %T: %v", err, err)
}

// ---------------------------------------------------------------------------
// initSealSubsystem: happy path creates all components
// ---------------------------------------------------------------------------

func TestInitSealSubsystem_SoftwareStrategy(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:    "", // software/passphrase
			RootKeyPath: "seal-root",
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, sub)
	require.NotNil(t, sub.SealStore)
	require.NotNil(t, sub.SealBarrier)
	require.NotNil(t, sub.CredCoreSvc)
	require.NotNil(t, sub.BarrierRegistry)
	assert.NotEmpty(t, sub.SealDataDir)

	require.NoError(t, sub.Close())
}

func TestInitSealSubsystem_SecondBootIdempotent(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:    "",
			RootKeyPath: "seal-root",
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	// First boot.
	sub1, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	require.NoError(t, sub1.Close())

	// Second boot on same dataDir must succeed (format sentinel already written).
	sub2, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, sub2)
	require.NoError(t, sub2.Close())
}

func TestInitSealSubsystem_ShamirStrategy(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 2,
			ShamirTotal:     3,
			RootKeyPath:     "seal-root",
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	require.NotNil(t, sub)
	require.NoError(t, sub.Close())
}

func TestInitSealSubsystem_InvalidShamirReturnsError(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 10,
			ShamirTotal:     2, // threshold > total — invalid
			RootKeyPath:     "seal-root",
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var stratErr *SealStrategyError
	require.True(t, errors.As(err, &stratErr))
	assert.Equal(t, "shamir", stratErr.Strategy)
}

func TestInitSealSubsystem_SealStore_ClosedAfterError(t *testing.T) {
	// Block the seal data dir creation so the first MkdirAll fails,
	// triggering the &SealStorageError path before any Pebble is opened.
	tmpDir := t.TempDir()
	blocker := filepath.Join(tmpDir, "seal")
	require.NoError(t, os.WriteFile(blocker, []byte("x"), 0o600))
	// Use a path that traverses the blocker file.
	badDir := filepath.Join(blocker, "sub")

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      badDir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var storErr *SealStorageError
	require.True(t, errors.As(err, &storErr))
}

// TestInitSealSubsystem_SealPebbleDirectoryLocked verifies that
// initSealSubsystem returns *SealStorageError (seal_subsystem.go:97-99) when
// pebblestore.New fails because the seal directory is already held by another
// PebbleStorage instance in the same process. Pebble's vfs.Lock maintains an
// in-process lockedFiles map; a second attempt to lock the same path returns
// "lock held by current process", which New wraps in *storage.OpError.
func TestInitSealSubsystem_SealPebbleDirectoryLocked(t *testing.T) {
	dir := t.TempDir()
	sealDir := filepath.Join(dir, "seal")
	require.NoError(t, os.MkdirAll(sealDir, 0o700))

	// Open and HOLD the first PebbleStorage — this acquires the vfs LOCK.
	lockedStore, err := pebblestore.New(&pebblestore.Config{DataDir: sealDir})
	require.NoError(t, err, "setup: first pebble open must succeed")
	t.Cleanup(func() { _ = lockedStore.Close() })

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	// Second pebble.Open on the same sealDir must fail ("lock held by current
	// process"), causing initSealSubsystem to return *SealStorageError at
	// seal_subsystem.go:97-99.
	_, err = initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err, "initSealSubsystem must fail when seal directory is locked")
	var storErr *SealStorageError
	require.True(t, errors.As(err, &storErr),
		"expected *SealStorageError from locked pebble directory, got %T: %v", err, err)
}

func TestInitSealSubsystem_SealPebbleOpenFails(t *testing.T) {
	dir := t.TempDir()

	// Create a regular FILE at <dataDir>/seal so os.MkdirAll succeeds (dir exists)
	// but pebblestore.New fails because it can't create subdirs inside a file.
	sealPath := filepath.Join(dir, "seal")
	require.NoError(t, os.WriteFile(sealPath, []byte("x"), 0o600))

	// Now make sealPath a "directory" by removing the file and creating a dir,
	// then creating a file inside it where pebble would want a directory.
	require.NoError(t, os.Remove(sealPath))
	require.NoError(t, os.Mkdir(sealPath, 0o700))
	// Put a file at the pebble data location to block pebble.New.
	pebbleDataPath := filepath.Join(sealPath, "MANIFEST-000001")
	require.NoError(t, os.WriteFile(pebbleDataPath, []byte("not-a-pebble-manifest"), 0o600))

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	// pebblestore.New may succeed even with an existing file — so this test
	// verifies there's no panic and handles both success and error.
	sub, err := initSealSubsystem(f, context.Background(), nil)
	if err != nil {
		var storErr *SealStorageError
		// If it fails, must be SealStorageError.
		if !errors.As(err, &storErr) {
			t.Errorf("expected SealStorageError or success, got %T: %v", err, err)
		}
	} else {
		require.NoError(t, sub.Close())
	}
}

func TestInitSealSubsystem_LegacyDataDir_ReturnsError(t *testing.T) {
	dir := t.TempDir()
	sealDir := filepath.Join(dir, "seal")

	// Create the seal Pebble store and write a non-sentinel key so the store
	// is non-empty. EnsureFormatSentinel will detect the absence of the
	// sentinel and return ErrLegacyDataDir.
	storage, err := pebblestore.New(&pebblestore.Config{DataDir: sealDir})
	require.NoError(t, err)
	require.NoError(t, storage.Set([]byte("legacy/key"), []byte("value")))
	require.NoError(t, storage.Close())

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, err = initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)

	// A pre-encfs data dir is an operator-actionable refusal, not a generic
	// barrier failure. This used to assert SealBarrierError, which is what the
	// daemon returned: an operator saw "seal barrier initialization failed"
	// with no directory and no statement of the cause, for a condition with no
	// in-place upgrade path (go-qrdb#243).
	//
	// Both halves are asserted, because a wrapper that kept the sentinel
	// matchable while dropping the directory would still satisfy errors.Is.
	var legacy *LegacyDataDirError
	require.True(t, errors.As(err, &legacy),
		"a pre-encfs data dir must be refused with *LegacyDataDirError, got %T: %v", err, err)
	assert.Equal(t, dir, legacy.DataDir,
		"the refusal must name the data dir the operator has to act on")
	assert.Contains(t, err.Error(), dir,
		"the operator-facing message must contain the data dir")
	assert.Contains(t, err.Error(), "pre-encfs format detected",
		"the operator-facing message must say what was detected")

	// The sentinel stays matchable through Unwrap, so any caller written
	// against seal.ErrLegacyDataDir keeps working.
	assert.True(t, errors.Is(err, seal.ErrLegacyDataDir),
		"LegacyDataDirError must unwrap to seal.ErrLegacyDataDir")
}

func TestSealSubsystem_Close_WithRealSealStore(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	// Close must succeed.
	require.NoError(t, sub.Close())
	// Second Close is a no-op (Pebble guards against double-close).
	require.NoError(t, sub.Close())
}
