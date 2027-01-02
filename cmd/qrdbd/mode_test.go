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

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/capabilities"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

// TestApplyConfigToFlags_ModeFromConfig verifies the YAML mode key reaches
// the start flags when the CLI flag was not explicitly set.
func TestApplyConfigToFlags_ModeFromConfig(t *testing.T) {
	t.Parallel()

	cmd := newStartCmd()
	f := &startFlags{mode: "raft", host: testBindHost}
	cfg := &qrdbconfig.Config{Mode: capabilities.ModeStandalone}
	applyConfigToFlags(cmd, f, cfg)

	assert.Equal(t, capabilities.ModeStandalone, f.mode)
}

// TestApplyConfigToFlags_ModeCLIPrecedence verifies an explicit --mode
// flag wins over the YAML value.
func TestApplyConfigToFlags_ModeCLIPrecedence(t *testing.T) {
	t.Parallel()

	cmd := newStartCmd()
	require.NoError(t, cmd.Flags().Set("mode", "raft"))

	f := &startFlags{mode: "raft"}
	cfg := &qrdbconfig.Config{Mode: capabilities.ModeStandalone}
	applyConfigToFlags(cmd, f, cfg)

	assert.Equal(t, "raft", f.mode)
}

// TestBuildServerConfig_CarriesMode pins that the flag-derived server
// config carries the run mode, so EffectiveCapabilities computes the
// right profile for flags-only boots.
func TestBuildServerConfig_CarriesMode(t *testing.T) {
	t.Parallel()

	f := &startFlags{mode: capabilities.ModeStandalone, adminPort: 63002, host: testBindHost}
	cfg, cfgErr := buildServerConfig(f)
	if cfgErr != nil {
		t.Fatalf("buildServerConfig: %v", cfgErr)
	}
	assert.Equal(t, capabilities.ModeStandalone, cfg.Mode)

	caps := cfg.EffectiveCapabilities()
	assert.Equal(t, capabilities.ModeStandalone, caps.Mode)
	assert.True(t, caps.MVCC, "MVCC is served in both modes (go-qrdb#582)")
	assert.True(t, caps.Watch, "watch is served in both modes (go-qrdb#582)")
	assert.False(t, caps.Cluster)
	assert.True(t, caps.KV)
}

// capabilitiesFromYAML loads a config file as `qrdbd start --config` does,
// applies it to the start flags and returns the profile the daemon reports.
func capabilitiesFromYAML(t *testing.T, mode, yaml string) capabilities.Capabilities {
	t.Helper()
	path := filepath.Join(t.TempDir(), "qrdbd.yaml")
	require.NoError(t, os.WriteFile(path, []byte("mode: "+mode+"\nraft:\n  sm_type: mvcc\n"+yaml), 0o600))
	cfg, err := qrdbconfig.Load(path)
	require.NoError(t, err)

	f := &startFlags{host: testBindHost}
	applyConfigToFlags(newStartCmd(), f, cfg)
	profile, err := nodeCapabilities(f)
	require.NoError(t, err)
	require.Equal(t, mode, profile.Mode)
	return profile
}

// TestNodeCapabilities_RAG pins that the daemon reports RAG exactly when it
// serves it: a vector build with an embedding provider configured
// (go-qrdb#2929).
func TestNodeCapabilities_RAG(t *testing.T) {
	t.Parallel()

	const provider = `embedding:
  providers:
    - name: default
      base_url: http://127.0.0.1:1
      model: m
`
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, capabilities.Has("vector"), capabilitiesFromYAML(t, mode, provider).RAG,
				"with a provider, RAG must follow the vector build")
			assert.False(t, capabilitiesFromYAML(t, mode, "").RAG, "RAG needs an embedding provider")
		})
	}
}

// TestNodeCapabilities_Lock pins that the daemon reports locks on only when it
// reports transactions, lease and watch on, in both modes, and that each
// section's enabled key reaches the report (go-qrdb#2929).
func TestNodeCapabilities_Lock(t *testing.T) {
	t.Parallel()

	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		for _, tc := range []struct {
			name, yaml               string
			mvcc, lease, watch, lock bool
		}{
			{"defaults", "", true, true, true, true},
			{"lease off", "lease:\n  enabled: false\n", true, false, true, false},
			{"watch off", "watch:\n  enabled: false\n", true, true, false, false},
			{"mvcc off", "mvcc:\n  enabled: false\n", false, true, true, true},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				caps := capabilitiesFromYAML(t, mode, tc.yaml)
				assert.True(t, caps.Transaction, "transaction")
				assert.Equal(t, tc.mvcc, caps.MVCC, "mvcc")
				assert.Equal(t, tc.lease, caps.Lease, "lease")
				assert.Equal(t, tc.watch, caps.Watch, "watch")
				assert.Equal(t, tc.lock, caps.Lock, "lock")
			})
		}
	}
}

// TestBuildServerConfig_CarriesTheCoordinationKeys: the server decides from its
// own configuration which of the MVCC, watch and lease services it serves, so
// each key set in the config file must reach it.
func TestBuildServerConfig_CarriesTheCoordinationKeys(t *testing.T) {
	t.Parallel()

	for _, key := range []string{"mvcc", "watch", "lease"} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			path := filepath.Join(t.TempDir(), "qrdbd.yaml")
			require.NoError(t, os.WriteFile(path, []byte("mode: standalone\n"+key+":\n  enabled: false\n"), 0o600))
			fileCfg, err := qrdbconfig.Load(path)
			require.NoError(t, err)
			f := &startFlags{host: testBindHost}
			applyConfigToFlags(newStartCmd(), f, fileCfg)

			cfg, err := buildServerConfig(f)
			require.NoError(t, err)
			profile := cfg.EffectiveCapabilities()
			for _, other := range []string{"mvcc", "watch", "lease"} {
				assert.Equal(t, other == key, capabilities.TurnedOff(profile, other+".enabled"), other+".enabled")
			}
		})
	}
}

// TestResolveStartFlags_EtcdListenerNeedsMVCC: `qrdbd start --config` refuses
// an etcd listener together with mvcc.enabled: false, naming both keys.
func TestResolveStartFlags_EtcdListenerNeedsMVCC(t *testing.T) {
	for _, mode := range []string{capabilities.ModeStandalone, capabilities.ModeRaft} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "qrdbd.yaml")
			require.NoError(t, os.WriteFile(path, []byte("mode: "+mode+`
mvcc:
  enabled: false
databases:
  - name: default
    backend: raft
    etcd:
      enabled: true
`), 0o600))
			cmd, f := newStartCmdWithFlags()
			require.NoError(t, cmd.ParseFlags([]string{"--config", path}))

			err := resolveStartFlags(cmd, f)
			var invalid *qrdbconfig.ValidationError
			require.ErrorAs(t, err, &invalid)
			assert.Contains(t, err.Error(), "mvcc.enabled")
			assert.Contains(t, err.Error(), "databases[0].etcd.enabled")
		})
	}
}

// TestNodeCapabilities_Refusals pins that no profile is reported for flags the
// node cannot start from.
func TestNodeCapabilities_Refusals(t *testing.T) {
	t.Parallel()

	_, err := nodeCapabilities(&startFlags{mode: capabilities.ModeStandalone})
	var noHost *MissingBindHostError
	require.ErrorAs(t, err, &noHost)

	_, err = nodeCapabilities(&startFlags{mode: capabilities.ModeRaft, host: testBindHost, smType: "no-such-sm"})
	var unknown *UnknownSMError
	require.ErrorAs(t, err, &unknown)
	assert.Equal(t, "no-such-sm", unknown.Name)
}

// TestStandaloneErrors_MessagesNameTheRemedy pins the typed refusal texts.
func TestStandaloneErrors_MessagesNameTheRemedy(t *testing.T) {
	t.Parallel()

	if msg := (&StandaloneRaftBackendError{}).Error(); !strings.Contains(msg, "requires mode: raft") {
		t.Errorf("StandaloneRaftBackendError = %q, must name the remedy", msg)
	}
	if msg := (&StandaloneMigrationError{}).Error(); !strings.Contains(msg, "requires mode: raft") {
		t.Errorf("StandaloneMigrationError = %q, must name the remedy", msg)
	}
}

// TestLocalDataPlaneCloser_ClosesBackendThenStorage verifies both halves
// are closed and the backend goes first.
func TestLocalDataPlaneCloser_ClosesBackendThenStorage(t *testing.T) {
	t.Parallel()

	stg := memory.NewStorage()
	eng, err := lifecycle.NewLocalEngine(database.BackendMemory, stg, nil, nil)
	require.NoError(t, err)
	c := localDataPlaneCloser{local: backend.NewLocalBackend(eng), storage: stg}
	require.NoError(t, c.Close())

	// Storage is closed: subsequent operations must fail.
	_, err = stg.Get([]byte("k"))
	assert.Error(t, err, "storage must be closed by the closer")
}

// TestResolveCreateFunc_SMStorage pins the --sm-storage rules on the
// flags-only boot path. Which state machines are storage-generic is the
// registry's answer (Descriptor.StorageGeneric), so a new storage-generic type
// needs no change here.
func TestResolveCreateFunc_SMStorage(t *testing.T) {
	t.Parallel()
	root := t.TempDir()

	for _, ok := range []struct{ smType, smBackend, kind string }{
		{"pebble", "", ""},
		{"disk", "", "file"},
		{"fast", "", "memory"},
		{"standard", "fast", "memory"},
	} {
		if _, err := resolveCreateFunc(ok.smType, ok.smBackend, statemachine.StorageConfig{Root: root, Kind: ok.kind}); err != nil {
			t.Fatalf("%s/%s over %q must resolve: %v", ok.smType, ok.smBackend, ok.kind, err)
		}
	}

	_, err := resolveCreateFunc("disk", "", statemachine.StorageConfig{Root: root, Kind: "objstore"})
	var unknown *UnknownSMStorageError
	if !errors.As(err, &unknown) {
		t.Fatalf("objstore: got %v, want *UnknownSMStorageError", err)
	}
	if !strings.Contains(err.Error(), "snapshot/backup tier") {
		t.Errorf("objstore refusal %q must explain the tier positioning", err.Error())
	}

	for _, own := range []string{"mvcc", "pebble", "memory", "highperf"} {
		_, err = resolveCreateFunc(own, "", statemachine.StorageConfig{Root: root, Kind: "file"})
		var mismatch *SMStorageTypeMismatchError
		if !errors.As(err, &mismatch) {
			t.Fatalf("%s over file storage: got %v, want *SMStorageTypeMismatchError", own, err)
		}
	}
}

// TestMVCCFastIsNotRegistered pins the removal of the mvcc-fast sm_type
// (go-qrdb#136). It composed its MVCC store in a keyspace separate from the
// KV plane — a transaction could not see a plain Put — and kept that store in
// a temporary directory; every state machine now serves transactions natively.
func TestMVCCFastIsNotRegistered(t *testing.T) {
	t.Parallel()
	_, err := resolveCreateFunc("mvcc-fast", "", statemachine.StorageConfig{})
	var smErr *UnknownSMError
	if !errors.As(err, &smErr) {
		t.Fatalf("mvcc-fast resolved (%v); it must be unknown", err)
	}
}
