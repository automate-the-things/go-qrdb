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

//go:build !integration

package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/atrest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/release/releasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	pebbleStorage "github.com/jeremyhahn/go-qrdb/pkg/storage/pebble"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// ---------------------------------------------------------------------------
// NewStandaloneNode
// ---------------------------------------------------------------------------

func TestNewStandaloneNode_NilConfig(t *testing.T) {
	_, err := NewStandaloneNode(context.Background(), nil, nil)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	assert.Equal(t, "cfg", cfgErr.Field)
}

func TestNewStandaloneNode_MemoryBackend(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	// In-memory primary storage AND no data directory at all: the vector
	// subsystem used to require one regardless (PebbleDB-only, go-qrdb#578),
	// so a memory-engine node had to be handed a t.TempDir() it never
	// otherwise needed. It no longer does.
	cfg.Raft.DataDir = ""
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	// This test is about construction and the memory-engine/no-data-dir
	// capability, not authorization; see sdk/go/transport/embedded's probe
	// tests and node/auth_middleware_test.go for dedicated auth-enabled
	// coverage.
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	// Disable all protocol servers so Start() doesn't try to bind ports.
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	wd, err := os.Getwd()
	require.NoError(t, err)
	before, err := os.ReadDir(wd)
	require.NoError(t, err)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NotNil(t, n)

	assert.NotNil(t, n.Server(), "Server must be non-nil after successful construction")
	assert.NotNil(t, n.Client(), "Client must be non-nil after successful construction")
	assert.NotNil(t, n.Services(), "Services must be non-nil after successful construction")
	assert.NotNil(t, n.KVService(), "KVService must be non-nil")
	assert.NotNil(t, n.AdminService(), "AdminService must be non-nil")

	// Serves KV: an empty-DataDir node is a working node, not just one that
	// constructs without error.
	ctx := context.Background()
	require.NoError(t, n.Client().KV().Put(ctx, "k", []byte("v")))
	val, err := n.Client().KV().Get(ctx, "k")
	require.NoError(t, err)
	assert.Equal(t, []byte("v"), val)

	require.NoError(t, n.Close())

	after, err := os.ReadDir(wd)
	require.NoError(t, err)
	assert.Equal(t, len(before), len(after), "an empty-DataDir memory node must create nothing on disk")
}

func TestNewStandaloneNode_ObjstoreBackend(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	// Objstore is a persistent backend (KVEngine, like file). Use the local
	// provider rooted under the node data dir by default.
	cfg.Storage.Backend = string(database.BackendObjstore)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendObjstore)}}
	cfg.Storage.Objstore = qrdbconfig.ObjstoreConfig{Provider: "local"}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NotNil(t, n)
	assert.NotNil(t, n.Client(), "objstore-backed node must expose a Client")
	assert.NotNil(t, n.KVService(), "objstore-backed node must expose a KV service")
	require.NoError(t, n.Close())
}

func TestNewStandaloneNode_DoesNotConstructSMCreateFunc(t *testing.T) {
	// Standalone mode must NOT call host.StartShard. Verifying this
	// indirectly: if the node builds with no host and no state machine
	// factory, construction must succeed for a memory backend.
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	// host is nil for standalone — no quicraft.Host created.
	assert.Nil(t, n.host, "standalone node must have nil host (no Raft)")
	require.NoError(t, n.Close())
}

func TestNewStandaloneNode_CloseIsIdempotentAfterPartialBuild(t *testing.T) {
	// Even if construction fails, Close on a partially-built Node must not panic.
	n := &Node{}
	assert.NoError(t, n.Close())
}

// ---------------------------------------------------------------------------
// NewClusteredNode
// ---------------------------------------------------------------------------

func TestNewClusteredNode_NilConfig(t *testing.T) {
	_, err := NewClusteredNode(context.Background(), nil, map[uint64]string{1: "127.0.0.1:63001"}, nil)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
}

func TestNewClusteredNode_EmptyMembers(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	_, err := NewClusteredNode(context.Background(), cfg, nil, nil)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	assert.Equal(t, "members", cfgErr.Field)
}

// ---------------------------------------------------------------------------
// clusteredCreateFunc — Raft state-machine selection
// ---------------------------------------------------------------------------

func TestClusteredCreateFunc_EmptySMTypeDefaultsPebble(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.SMType = ""
	fn, err := clusteredCreateFunc(cfg, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, fn)
}

func TestClusteredCreateFunc_MemoryUnsealed(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.SMType = "memory"
	fn, err := clusteredCreateFunc(cfg, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	require.NotNil(t, fn)
}

// TestClusteredCreateFunc_UnderTheSealBarrier pins that a clustered node may
// run every state machine and storage while the seal barrier is enabled — the
// same rule the daemon applies: state machines that persist nothing
// (memory-class, or disk/fast over memory storage) and disk/fast over pebble
// or file storage, both opened on the barrier's encfs, build.
func TestClusteredCreateFunc_UnderTheSealBarrier(t *testing.T) {
	sealed := atrest.New(sealtest.UnsealedBarrier(t))
	for _, tc := range []struct{ smType, storage string }{
		{"memory", ""},
		{"highperf", ""},
		{"disk", "pebble"},
		{"fast", "memory"},
		{"disk", "file"},
		{"fast", "file"},
	} {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Raft.DataDir = t.TempDir()
		cfg.Raft.SMType = tc.smType
		cfg.Raft.SMStorage = tc.storage
		_, err := clusteredCreateFunc(cfg, nil, nil, sealed, nil, nil)
		require.NoError(t, err, "%s over %q under the barrier", tc.smType, tc.storage)
	}
}

func TestClusteredCreateFunc_UnknownSMTypeErrors(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.SMType = "does-not-exist"
	_, err := clusteredCreateFunc(cfg, nil, nil, nil, nil, nil)
	require.Error(t, err)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	assert.Equal(t, "raft.sm_type", cfgErr.Field)
}

// TestClusteredCreateFunc_HonoursSMStorage pins go-qrdb#136's plumbing: a
// storage-generic sm_type composes the storage raft.sm_storage selects, in the
// per-replica directory under raft.data_dir — as the daemon does — rather than
// the SDK ignoring the setting.
func TestClusteredCreateFunc_HonoursSMStorage(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	cfg.Raft.SMType = "disk"
	cfg.Raft.SMStorage = "file"
	fn, err := clusteredCreateFunc(cfg, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	machine := fn(3, 4)
	disk, ok := machine.(interface {
		Open(context.Context, string, <-chan struct{}) (uint64, error)
		Close(context.Context) error
	})
	require.True(t, ok, "sm_type disk must build a disk state machine, got %T", machine)
	t.Cleanup(func() { _ = disk.Close(context.Background()) })

	info, err := os.Stat(filepath.Join(cfg.Raft.DataDir, "sm", "shard-3-replica-4"))
	require.NoError(t, err, "sm_storage file must root the replica under raft.data_dir")
	assert.True(t, info.IsDir())
}

// TestClusteredCreateFunc_RefusesInapplicableSMStorage: a non-pebble
// sm_storage for a state machine that carries its own storage is refused,
// never silently ignored.
func TestClusteredCreateFunc_RefusesInapplicableSMStorage(t *testing.T) {
	for _, smType := range []string{"", "mvcc", "memory", "highperf"} {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Raft.DataDir = t.TempDir()
		cfg.Raft.SMType = smType
		cfg.Raft.SMStorage = "file"
		_, err := clusteredCreateFunc(cfg, nil, nil, nil, nil, nil)
		var cfgErr *ConfigError
		require.ErrorAs(t, err, &cfgErr, "sm_type %q over sm_storage file", smType)
	}
}

// TestClusteredProfile_ReportsTheRealSMType pins the capability report: a node
// on a registry state machine reports transactions and batches, and not the
// watch / lease / MVCC / time-series families only the default MVCC store
// serves; the default reports those.
func TestClusteredProfile_ReportsTheRealSMType(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.SMType = "memory"
	p, err := clusteredProfile(cfg)
	require.NoError(t, err)
	assert.True(t, p.KV && p.Batch && p.Transaction && p.Lease, "memory serves KV, batches, transactions and leases")
	assert.False(t, p.MVCC || p.Watch || p.Lock || p.TimeSeries,
		"memory must not report families it does not serve: %+v", p)

	cfg.Raft.SMType = ""
	p, err = clusteredProfile(cfg)
	require.NoError(t, err)
	assert.True(t, p.MVCC && p.Watch && p.Lease && p.Transaction, "the default MVCC store serves them: %+v", p)
}

// ---------------------------------------------------------------------------
// resolveBackend
// ---------------------------------------------------------------------------

func TestResolveBackend_EmptyDataDir_Errors(t *testing.T) {
	// No data dir and no explicit backend defaults to PebbleDB, which requires
	// a data directory — this is a misconfiguration, NOT a silent fallback to
	// an in-memory store.
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = ""
	cfg.Databases = nil
	_, _, err := resolveBackend(cfg)
	require.Error(t, err)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	assert.Equal(t, "raft.data_dir", cfgErr.Field)
}

func TestResolveBackend_EmptyDataDir_ExplicitMemory(t *testing.T) {
	// An in-memory store is permitted with no data dir only when explicitly
	// requested through storage.backend.
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = ""
	cfg.Storage.Backend = string(database.BackendMemory)
	bt, dir, err := resolveBackend(cfg)
	require.NoError(t, err)
	assert.Equal(t, database.BackendMemory, bt)
	assert.Equal(t, "", dir)
}

func TestResolveBackend_PebbleDefault(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = "/tmp/test-data"
	cfg.Databases = nil
	bt, dir, err := resolveBackend(cfg)
	require.NoError(t, err)
	assert.Equal(t, database.BackendPebble, bt)
	assert.Equal(t, "/tmp/test-data", dir)
}

func TestResolveBackend_DatabasesZeroBackendIgnored(t *testing.T) {
	// databases[0].backend records that database only: it never picks the
	// node store. With storage.backend empty the node store is pebble ...
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = "/tmp/test-data"
	cfg.Storage.Backend = ""
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendMemory)},
	}
	bt, dir, err := resolveBackend(cfg)
	require.NoError(t, err)
	assert.Equal(t, database.BackendPebble, bt)
	assert.Equal(t, "/tmp/test-data", dir)

	// ... and with no data directory it is the misconfiguration that names
	// storage.backend, never a silent memory store.
	cfg.Raft.DataDir = ""
	_, _, err = resolveBackend(cfg)
	var cfgErr *ConfigError
	require.ErrorAs(t, err, &cfgErr)
	assert.Equal(t, "raft.data_dir", cfgErr.Field)
	assert.Contains(t, cfgErr.Message, `storage.backend="memory"`)
	assert.NotContains(t, cfgErr.Message, "databases[0]")
}

func TestResolveBackend_StorageBackendSelects(t *testing.T) {
	// storage.backend configures the node store (the control plane),
	// whatever databases[0] names.
	for _, tc := range []struct {
		storage, entry0 database.BackendType
	}{
		{database.BackendMemory, database.BackendPebble},
		{database.BackendFile, database.BackendMemory},
		{database.BackendObjstore, database.BackendFile},
		{database.BackendPebble, database.BackendMemory},
	} {
		cfg := qrdbconfig.DefaultConfig()
		cfg.Raft.DataDir = "/tmp/test-data"
		cfg.Storage.Backend = string(tc.storage)
		cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(tc.entry0)}}
		bt, dir, err := resolveBackend(cfg)
		require.NoError(t, err, "storage.backend=%s", tc.storage)
		assert.Equal(t, tc.storage, bt)
		assert.Equal(t, "/tmp/test-data", dir)
	}
}

// ---------------------------------------------------------------------------
// buildNodeServerConfig
// ---------------------------------------------------------------------------

func TestBuildNodeServerConfig_Defaults(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	out := buildNodeServerConfig(cfg)
	assert.Equal(t, 63001, out.Server.AdminPort)
	assert.Equal(t, 63002, out.Server.GRPCPort)
	assert.Equal(t, "127.0.0.1", out.Server.Host)
}

func TestBuildNodeServerConfig_PreservesExistingPorts(t *testing.T) {
	cfg := &qrdbconfig.Config{}
	cfg.Server.AdminPort = 9000
	cfg.Server.GRPCPort = 9001
	cfg.Server.Host = "0.0.0.0"
	out := buildNodeServerConfig(cfg)
	assert.Equal(t, 9000, out.Server.AdminPort)
	assert.Equal(t, 9001, out.Server.GRPCPort)
	assert.Equal(t, "0.0.0.0", out.Server.Host)
}

// ---------------------------------------------------------------------------
// Node.Close
// ---------------------------------------------------------------------------

func TestNode_Close_NilSvcNode(t *testing.T) {
	// The data-plane handles are published through atomic.Pointer, whose zero
	// value already reads nil, so an un-booted Node needs no explicit nils.
	n := &Node{}
	assert.Nil(t, n.Services())
	assert.Nil(t, n.Client())
	assert.Nil(t, n.Server())
	assert.NoError(t, n.Close())
}

// ---------------------------------------------------------------------------
// NodeOption
// ---------------------------------------------------------------------------

func TestNodeOptions_RecordTheirSeams(t *testing.T) {
	var o nodeOptions
	WithAuthorizerWrapper(func(inner auth.Authorizer) auth.Authorizer { return inner })(&o)
	if o.authorizerWrapper == nil || o.authorizerWrapper(nil) != nil {
		t.Fatal("WithAuthorizerWrapper did not record the wrapper")
	}

	WithVolumeKeyProvider(refusingVolumeKeyProvider{})(&o)
	if _, ok := o.volumeKeyProvider.(refusingVolumeKeyProvider); !ok {
		t.Fatalf("WithVolumeKeyProvider recorded %T", o.volumeKeyProvider)
	}
	WithVolumeKeyProvider(nil)(&o)
	if _, ok := o.volumeKeyProvider.(refusingVolumeKeyProvider); !ok {
		t.Fatal("WithVolumeKeyProvider(nil) replaced the configured provider")
	}

	WithABACPolicyDir("/etc/qrdb/abac")(&o)
	if o.abacPolicyDir != "/etc/qrdb/abac" {
		t.Fatalf("abacPolicyDir = %q", o.abacPolicyDir)
	}
}

func TestNodeOptions_RecordKeyDeliveryAndClusterCA(t *testing.T) {
	var o nodeOptions
	dec := &stubDecrypter{}
	WithKeyDeliveryDecrypter(dec)(&o)
	if o.keyDecrypter != keydelivery.Decrypter(dec) {
		t.Fatalf("keyDecrypter = %v, want the configured decrypter", o.keyDecrypter)
	}
	WithClusterCAMaterial([]byte("ca-cert"), []byte("ca-key"))(&o)
	if string(o.clusterCACertPEM) != "ca-cert" || string(o.clusterCAKeyPEM) != "ca-key" {
		t.Fatalf("cluster CA material = %q, %q", o.clusterCACertPEM, o.clusterCAKeyPEM)
	}
}

// ---------------------------------------------------------------------------
// IsSealed / Unseal — passphrase + software strategy
// ---------------------------------------------------------------------------

// TestNewStandaloneNode_SealEnabled_WithPassphrase verifies that a standalone
// node configured with passphrase sealing and WithSealPassphrase boots fully
// (IsSealed() == false, Server/Client non-nil).
func TestNewStandaloneNode_SealEnabled_WithPassphrase(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("test-secret")),
	)
	require.NoError(t, err)
	require.NotNil(t, n)

	assert.False(t, n.IsSealed(), "node must be unsealed after WithSealPassphrase")
	assert.NotNil(t, n.Server(), "server must be non-nil after full boot")
	assert.NotNil(t, n.Client(), "client must be non-nil after full boot")
	assert.NotNil(t, n.Services(), "services must be non-nil after full boot")

	require.NoError(t, n.Close())
}

// TestNewStandaloneNode_SealEnabled_NoPassphrase_ReturnsSealedNode verifies
// that a node with passphrase sealing but no WithSealPassphrase is returned
// in the sealed state: IsSealed() == true, Server/Client nil, but
// Services().Barrier is non-nil.
func TestNewStandaloneNode_SealEnabled_NoPassphrase_ReturnsSealedNode(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NotNil(t, n)

	assert.True(t, n.IsSealed(), "node must be in sealed state when no passphrase is supplied")
	assert.Nil(t, n.Server(), "server must be nil in sealed state")
	assert.Nil(t, n.Client(), "client must be nil in sealed state")
	require.NotNil(t, n.Services(), "services must not be nil even in sealed state")
	assert.NotNil(t, n.Services().Barrier, "barrier service must be reachable in sealed state")
	assert.NotNil(t, n.Services().Ceremony, "ceremony service must be reachable in sealed state")

	require.NoError(t, n.Close())
}

// TestNode_Unseal_CompletesBootAndServesRequests verifies that calling
// Unseal on a sealed node unseals the barrier and completes BuildServices +
// server wiring so the node becomes fully operational.
func TestNode_Unseal_CompletesBootAndServesRequests(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	// First boot: supply passphrase to initialize + unseal the barrier.
	n1, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("my-passphrase")),
	)
	require.NoError(t, err)
	require.NotNil(t, n1)
	require.False(t, n1.IsSealed())
	require.NoError(t, n1.Close())

	// Second boot: no passphrase → sealed node.
	n2, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NotNil(t, n2)
	require.True(t, n2.IsSealed())
	assert.Nil(t, n2.Server())
	assert.Nil(t, n2.Client())

	// Unseal with the correct passphrase → full boot.
	creds := seal.MustCredentials(context.Background(), []byte("my-passphrase"))
	require.NoError(t, n2.Unseal(context.Background(), creds))

	assert.False(t, n2.IsSealed(), "must be unsealed after Unseal()")
	assert.NotNil(t, n2.Server(), "server must be wired after Unseal()")
	assert.NotNil(t, n2.Client(), "client must be wired after Unseal()")
	assert.NotNil(t, n2.KVService(), "KVService must be non-nil after Unseal()")

	require.NoError(t, n2.Close())
}

// TestNewStandaloneNode_SealedBoot_RefusesOtherBackendStoreAtUnseal pins S1
// on a sealed boot: the node store opens at unseal, so a node whose
// storage.backend names file over a directory holding a pebble store comes
// up sealed and its Unseal is refused with *lifecycle.StoreBackendMismatchError
// before a file store is created; the pebble node still unseals after.
func TestNewStandaloneNode_SealedBoot_RefusesOtherBackendStoreAtUnseal(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)
	n1, err := NewStandaloneNode(ctx, cfg, nil, WithSealPassphrase([]byte("s1-passphrase")))
	require.NoError(t, err)
	require.NoError(t, n1.KVService().Put(ctx, "s1-key", []byte("s1-value")))
	require.NoError(t, n1.Close())

	fileCfg := sealedStandaloneConfig(t, dataDir)
	fileCfg.Storage.Backend = string(database.BackendFile)
	n2, err := NewStandaloneNode(ctx, fileCfg, nil)
	require.NoError(t, err)
	require.True(t, n2.IsSealed())
	// The refusal keeps the pending boot: a second Unseal on the same node,
	// with the mismatch still present, refuses again instead of reporting
	// success with no data plane.
	for attempt := 1; attempt <= 2; attempt++ {
		err = n2.Unseal(ctx, seal.MustCredentials(ctx, []byte("s1-passphrase")))
		var mm *lifecycle.StoreBackendMismatchError
		require.True(t, errors.As(err, &mm), "Unseal %d err = %v (%T), want *lifecycle.StoreBackendMismatchError", attempt, err, err)
		require.Equal(t, dataDir, mm.DataDir)
		require.Equal(t, database.BackendPebble, mm.Found)
		require.Equal(t, database.BackendFile, mm.Configured)
		require.Nil(t, n2.Client(), "Unseal %d: a refused boot has no client", attempt)
	}
	_ = n2.Close()
	_, statErr := os.Stat(filepath.Join(dataDir, "file"))
	require.True(t, errors.Is(statErr, os.ErrNotExist), "file root after the refusal: stat err = %v", statErr)

	n3, err := NewStandaloneNode(ctx, cfg, nil)
	require.NoError(t, err)
	defer func() { _ = n3.Close() }()
	require.NoError(t, n3.Unseal(ctx, seal.MustCredentials(ctx, []byte("s1-passphrase"))))
	got, err := n3.KVService().Get(ctx, "s1-key")
	require.NoError(t, err)
	require.Equal(t, "s1-value", string(got))
}

// TestNode_Unseal_WrongPassphrase_ReturnsError verifies that Unseal with an
// incorrect passphrase returns a typed UnsealError and leaves the node sealed.
func TestNode_Unseal_WrongPassphrase_ReturnsError(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	// Initialize the barrier on first boot.
	n1, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("correct-passphrase")),
	)
	require.NoError(t, err)
	require.NoError(t, n1.Close())

	// Second boot: sealed node.
	n2, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.True(t, n2.IsSealed())

	// Wrong passphrase must return an UnsealError.
	err = n2.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte("wrong-passphrase")))
	var unsealErr *UnsealError
	require.True(t, errors.As(err, &unsealErr), "expected UnsealError, got %T: %v", err, err)
	assert.True(t, n2.IsSealed(), "node must remain sealed after failed Unseal")

	require.NoError(t, n2.Close())
}

// TestNode_Unseal_Idempotent verifies that calling Unseal on a node that is
// already unsealed is a no-op and returns nil.
func TestNode_Unseal_Idempotent(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("idempotent-test")),
	)
	require.NoError(t, err)
	require.False(t, n.IsSealed())

	// Second Unseal on an already-unsealed node must not error.
	assert.NoError(t, n.Unseal(context.Background(), seal.MustCredentials(context.Background(), []byte("idempotent-test"))))
	assert.False(t, n.IsSealed())
	require.NoError(t, n.Close())
}

// TestNode_Unseal_NoSeal_IsNoop verifies that calling Unseal on a node with
// seal disabled is a no-op.
func TestNode_Unseal_NoSeal_IsNoop(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Raft.DataDir = t.TempDir()
	// In-memory node store (storage.backend) and database, but vector
	// storage still requires a disk directory. t.TempDir() above satisfies
	// that requirement.
	cfg.Storage.Backend = string(database.BackendMemory)
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendMemory)},
	}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.False(t, n.IsSealed())
	assert.NoError(t, n.Unseal(context.Background(), seal.Credentials{}))
	assert.False(t, n.IsSealed())
	require.NoError(t, n.Close())
}

// TestNodeUnseal_InitializeRefusalIsTyped: a fresh barrier that refuses its
// first key leaves the node sealed and reports why as an UnsealError.
func TestNodeUnseal_InitializeRefusalIsTyped(t *testing.T) {
	barrier, closeBarrier := newTestBarrier(t)
	defer closeBarrier()
	n := &Node{}
	n.barrier.Store(barrier)

	var unsealErr *UnsealError
	if err := n.Unseal(context.Background(), seal.Credentials{}); !errors.As(err, &unsealErr) || unsealErr.Err == nil {
		t.Fatalf("Unseal with empty credentials = %v; want an UnsealError carrying the refusal", err)
	}
	if !barrier.IsSealed() {
		t.Fatal("a refused Unseal left the barrier unsealed")
	}
}

// TestIsSealed_NilBarrier verifies IsSealed returns false when no barrier is set.
func TestIsSealed_NilBarrier(t *testing.T) {
	n := &Node{}
	assert.False(t, n.IsSealed())
}

// ---------------------------------------------------------------------------
// BarrierRegistry
// ---------------------------------------------------------------------------

// TestBarrierRegistry_NilWhenSealDisabled verifies that a node built without
// cfg.Seal.Enabled exposes a nil BarrierRegistry (no seal subsystem was built).
func TestBarrierRegistry_NilWhenSealDisabled(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	// DefaultConfig's seal defaults to enabled (go-qrdb#548); this test is
	// specifically about the disabled case, so both are turned off
	// explicitly (auth.enabled now requires seal.enabled, were this node
	// to validate its config, which NewStandaloneNode does not).
	cfg.Seal.Enabled = false
	cfg.Auth.Enabled = qrdbconfig.BoolPtr(false)
	cfg.Raft.DataDir = t.TempDir()
	cfg.Databases = []qrdbconfig.DatabaseConfig{
		{Name: "default", Backend: string(database.BackendMemory)},
	}
	cfg.Protocols.REST = false
	cfg.Protocols.GRPC = false
	cfg.Protocols.QUIC = false
	cfg.Protocols.Unix = false
	cfg.Protocols.MCP = false

	n, err := NewStandaloneNode(context.Background(), cfg, nil)
	require.NoError(t, err)
	require.NotNil(t, n)

	assert.Nil(t, n.BarrierRegistry(),
		"BarrierRegistry must be nil when seal is disabled")

	require.NoError(t, n.Close())
}

// TestBarrierRegistry_NonNilAfterSealEnabled verifies that a seal-enabled node
// exposes a non-nil BarrierRegistry once fully booted. The registry is built
// during the seal subsystem phase (before BuildServices) and is the object
// embedders use to reach a tenant's barrier.
func TestBarrierRegistry_NonNilAfterSealEnabled(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedStandaloneConfig(t, dataDir)

	n, err := NewStandaloneNode(
		context.Background(), cfg, nil,
		WithSealPassphrase([]byte("registry-test-secret")),
	)
	require.NoError(t, err)
	require.NotNil(t, n)
	require.False(t, n.IsSealed(), "node must be unsealed after WithSealPassphrase")

	assert.NotNil(t, n.BarrierRegistry(),
		"BarrierRegistry must be non-nil for a seal-enabled, unsealed node")

	require.NoError(t, n.Close())
}

// ---------------------------------------------------------------------------
// attemptAutoUnseal
// ---------------------------------------------------------------------------

// TestAttemptAutoUnseal_StrategyNone verifies that StrategyNone always
// auto-unseals the barrier (no credentials required).
func TestAttemptAutoUnseal_StrategyNone(t *testing.T) {
	dir := t.TempDir()
	store, err := pebbleStorage.New(pebbleStorage.DefaultConfig(dir))
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	backend := seal.NewStorageAdapter(store)
	barrier, err := seal.NewStorageBarrier(
		slog.Default(), backend,
		seal.BarrierConfig{
			RootKeyPath:     "root-key",
			PreferenceOrder: []seal.StrategyID{seal.StrategyNone},
		},
		seal.NewNoneStrategy(),
	)
	require.NoError(t, err)

	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyNone)}
	result := attemptAutoUnseal(context.Background(), barrier, sealCfg, nil, slog.Default())
	assert.True(t, result, "StrategyNone must auto-unseal")
	assert.False(t, barrier.IsSealed())
}

// TestAttemptAutoUnseal_PassphraseWithCreds verifies that the passphrase
// strategy auto-unseals when a passphrase is supplied.
func TestAttemptAutoUnseal_PassphraseWithCreds(t *testing.T) {
	barrier, cleanup := newTestBarrier(t)
	defer cleanup()

	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyPassphrase)}
	result := attemptAutoUnseal(context.Background(), barrier, sealCfg, []byte("secret"), slog.Default())
	assert.True(t, result, "passphrase strategy with creds must auto-unseal")
	assert.False(t, barrier.IsSealed())
}

// TestAttemptAutoUnseal_PassphraseWithoutCreds verifies that the passphrase
// strategy does NOT auto-unseal when no passphrase is supplied.
func TestAttemptAutoUnseal_PassphraseWithoutCreds(t *testing.T) {
	barrier, cleanup := newTestBarrier(t)
	defer cleanup()

	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyPassphrase)}
	result := attemptAutoUnseal(context.Background(), barrier, sealCfg, nil, slog.Default())
	assert.False(t, result, "passphrase strategy without creds must not auto-unseal")
	assert.True(t, barrier.IsSealed())
}

// TestAttemptAutoUnseal_ShamirNeverAutoUnseals verifies that the Shamir
// strategy never auto-unseals (always requires operator quorum).
func TestAttemptAutoUnseal_ShamirNeverAutoUnseals(t *testing.T) {
	dir := t.TempDir()
	store, err := pebbleStorage.New(pebbleStorage.DefaultConfig(dir))
	require.NoError(t, err)
	defer func() { _ = store.Close() }()

	backend := seal.NewStorageAdapter(store)
	shamirStrat, err := seal.NewShamirStrategy(2, 3)
	require.NoError(t, err)
	barrier, err := seal.NewStorageBarrier(
		slog.Default(), backend,
		seal.BarrierConfig{
			RootKeyPath:     "root-key",
			PreferenceOrder: []seal.StrategyID{seal.StrategyShamir},
			Shamir:          &seal.ShamirConfig{Threshold: 2, TotalShares: 3},
		},
		shamirStrat,
	)
	require.NoError(t, err)

	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyShamir)}
	result := attemptAutoUnseal(context.Background(), barrier, sealCfg, nil, slog.Default())
	assert.False(t, result, "Shamir must never auto-unseal")
	assert.True(t, barrier.IsSealed())
}

// TestAttemptAutoUnseal_SubsequentBoot_PassphraseAlreadyInitialized verifies
// that attemptAutoUnseal correctly handles the ErrAlreadyInitialized path
// (subsequent boots after the barrier has been initialized).
func TestAttemptAutoUnseal_SubsequentBoot_PassphraseAlreadyInitialized(t *testing.T) {
	barrier, cleanup := newTestBarrier(t)
	defer cleanup()

	// First call: initializes + unseals.
	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyPassphrase)}
	result1 := attemptAutoUnseal(context.Background(), barrier, sealCfg, []byte("secret"), slog.Default())
	require.True(t, result1)
	require.False(t, barrier.IsSealed())

	// Re-seal to simulate a restart.
	_ = barrier.Seal()

	// Second call: already initialized → unseal path.
	result2 := attemptAutoUnseal(context.Background(), barrier, sealCfg, []byte("secret"), slog.Default())
	assert.True(t, result2, "must unseal on subsequent boot")
	assert.False(t, barrier.IsSealed())
}

// TestAttemptAutoUnseal_PendingSystemSOIntentKeepsBarrierSealed covers an
// embedded restart after a single-admin initialization that requested a
// system SO and crashed before the SO record was durable: the standing
// intent keeps the barrier sealed on every auto-unseal strategy, and once
// the handoff clears the intent the next restart unseals.
func TestAttemptAutoUnseal_PendingSystemSOIntentKeepsBarrierSealed(t *testing.T) {
	for _, tc := range []struct {
		name       string
		strategy   seal.StrategyID
		passphrase []byte
		newBarrier func(t *testing.T) (*seal.StorageBarrier, func())
	}{
		{name: "none", strategy: seal.StrategyNone, newBarrier: newNoneTestBarrier},
		{name: "passphrase", strategy: seal.StrategyPassphrase, passphrase: []byte("secret"), newBarrier: newTestBarrier},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			barrier, cleanup := tc.newBarrier(t)
			defer cleanup()
			sealCfg := qrdbconfig.SealConfig{Strategy: string(tc.strategy)}

			// The ceremony writes the intent before it initializes the
			// barrier: a crash in between leaves an uninitialized barrier
			// with the intent standing, and the first auto-unseal must
			// neither initialize nor unseal it.
			require.NoError(t, barrier.MarkSystemSOIntent(ctx))
			assert.False(t, attemptAutoUnseal(ctx, barrier, sealCfg, tc.passphrase, slog.Default()),
				"a pending system SO intent must keep an uninitialized barrier sealed")
			assert.True(t, barrier.IsSealed())
			initialized, err := barrier.Initialized(ctx)
			require.NoError(t, err)
			assert.False(t, initialized, "auto-unseal must not initialize a barrier whose SO intent stands")
			require.NoError(t, barrier.ClearSystemSOIntent(ctx))

			require.True(t, attemptAutoUnseal(ctx, barrier, sealCfg, tc.passphrase, slog.Default()))
			require.NoError(t, barrier.MarkSystemSOIntent(ctx))
			_ = barrier.Seal()

			assert.False(t, attemptAutoUnseal(ctx, barrier, sealCfg, tc.passphrase, slog.Default()),
				"a pending system SO intent must keep the barrier sealed")
			assert.True(t, barrier.IsSealed())

			require.NoError(t, barrier.ClearSystemSOIntent(ctx))
			assert.True(t, attemptAutoUnseal(ctx, barrier, sealCfg, tc.passphrase, slog.Default()))
			assert.False(t, barrier.IsSealed())
		})
	}
}

// intentReadFailingBackend fails every read of the system SO intent record
// and passes everything else through.
type intentReadFailingBackend struct {
	seal.StorageBackend
}

func (b intentReadFailingBackend) Get(ctx context.Context, path string) ([]byte, error) {
	if strings.HasSuffix(path, ".system-so-intent") {
		return nil, errors.New("intent read failed")
	}
	return b.StorageBackend.Get(ctx, path)
}

// TestAttemptAutoUnseal_UnreadableSystemSOIntentKeepsBarrierSealed: an intent
// that cannot be read is treated as standing (fail closed), on an
// uninitialized barrier and on an initialized one.
func TestAttemptAutoUnseal_UnreadableSystemSOIntentKeepsBarrierSealed(t *testing.T) {
	ctx := context.Background()
	store, err := pebbleStorage.New(pebbleStorage.DefaultConfig(t.TempDir()))
	require.NoError(t, err)
	defer func() { _ = store.Close() }()
	cfg := seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyNone}}
	sealCfg := qrdbconfig.SealConfig{Strategy: string(seal.StrategyNone)}

	failing, err := seal.NewStorageBarrier(slog.Default(), intentReadFailingBackend{seal.NewStorageAdapter(store)}, cfg, seal.NewNoneStrategy())
	require.NoError(t, err)
	assert.False(t, attemptAutoUnseal(ctx, failing, sealCfg, nil, slog.Default()),
		"an unreadable SO intent must keep an uninitialized barrier sealed")
	initialized, err := failing.Initialized(ctx)
	require.NoError(t, err)
	assert.False(t, initialized, "auto-unseal must not initialize a barrier whose SO intent is unreadable")

	healthy, err := seal.NewStorageBarrier(slog.Default(), seal.NewStorageAdapter(store), cfg, seal.NewNoneStrategy())
	require.NoError(t, err)
	require.True(t, attemptAutoUnseal(ctx, healthy, sealCfg, nil, slog.Default()))

	restarted, err := seal.NewStorageBarrier(slog.Default(), intentReadFailingBackend{seal.NewStorageAdapter(store)}, cfg, seal.NewNoneStrategy())
	require.NoError(t, err)
	assert.False(t, attemptAutoUnseal(ctx, restarted, sealCfg, nil, slog.Default()),
		"an unreadable SO intent must keep an initialized barrier sealed")
	assert.True(t, restarted.IsSealed())
}

// newNoneTestBarrier returns an uninitialized barrier whose only strategy is
// none, on a fresh pebble store.
func newNoneTestBarrier(t *testing.T) (*seal.StorageBarrier, func()) {
	t.Helper()
	store, err := pebbleStorage.New(pebbleStorage.DefaultConfig(t.TempDir()))
	require.NoError(t, err)
	barrier, err := seal.NewStorageBarrier(
		slog.Default(), seal.NewStorageAdapter(store),
		seal.BarrierConfig{RootKeyPath: "root-key", PreferenceOrder: []seal.StrategyID{seal.StrategyNone}},
		seal.NewNoneStrategy(),
	)
	require.NoError(t, err)
	return barrier, func() { _ = store.Close() }
}

// ---------------------------------------------------------------------------
// buildNodeSealSubsystem
// ---------------------------------------------------------------------------

// TestBuildNodeSealSubsystem_CreatesBarrierAndRegistry verifies that
// buildNodeSealSubsystem returns a fully populated subsystem struct.
func TestBuildNodeSealSubsystem_CreatesBarrierAndRegistry(t *testing.T) {
	dataDir := t.TempDir()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "passphrase"
	cfg.Seal.RootKeyPath = "root-key"
	cfg.Seal.CredentialStrategy = "barrier"

	sub, err := buildNodeSealSubsystem(context.Background(), cfg, dataDir, slog.Default(), nil, server.CryptoOptions{})
	require.NoError(t, err)
	require.NotNil(t, sub)
	assert.NotNil(t, sub.barrier)
	assert.NotNil(t, sub.credCoreSvc)
	assert.NotNil(t, sub.barrierRegistry)
	assert.NotNil(t, sub.sealStore)
	assert.NotEmpty(t, sub.sealDataDir)

	require.NoError(t, sub.close())
}

// TestBuildNodeSealSubsystem_StrategyNone creates a StrategyNone subsystem.
func TestBuildNodeSealSubsystem_StrategyNone(t *testing.T) {
	dataDir := t.TempDir()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = string(seal.StrategyNone)
	cfg.Seal.RootKeyPath = "root-key"

	sub, err := buildNodeSealSubsystem(context.Background(), cfg, dataDir, slog.Default(), nil, server.CryptoOptions{})
	require.NoError(t, err)
	require.NotNil(t, sub)
	require.NoError(t, sub.close())
}

// TestBuildNodeSealSubsystem_AppliesSealDrainTimeout proves an SDK node
// honours seal.drain_timeout as the daemon does: the system barrier carries
// it, and a tenant barrier the registry builds inherits it.
func TestBuildNodeSealSubsystem_AppliesSealDrainTimeout(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = string(seal.StrategyNone)
	cfg.Seal.RootKeyPath = "root-key"
	cfg.Seal.DrainTimeout = "250ms"

	sub, err := buildNodeSealSubsystem(context.Background(), cfg, t.TempDir(), slog.Default(), nil, server.CryptoOptions{})
	require.NoError(t, err)
	defer func() { require.NoError(t, sub.close()) }()
	assert.Equal(t, 250*time.Millisecond, sub.barrier.Config().SealDrainTimeout)

	tb, err := sub.barrierRegistry.RegisterTenantDefault("t1")
	require.NoError(t, err)
	assert.Equal(t, 250*time.Millisecond, tb.Barrier().Config().SealDrainTimeout)
}

// TestBuildNodeSealSubsystem_InvalidSealDrainTimeout verifies that an
// unparseable seal.drain_timeout fails the build rather than falling back.
func TestBuildNodeSealSubsystem_InvalidSealDrainTimeout(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = string(seal.StrategyNone)
	cfg.Seal.RootKeyPath = "root-key"
	cfg.Seal.DrainTimeout = "soon"

	_, err := buildNodeSealSubsystem(context.Background(), cfg, t.TempDir(), slog.Default(), nil, server.CryptoOptions{})
	var create *StorageCreateError
	require.ErrorAs(t, err, &create)
	assert.Equal(t, "seal-barrier", create.Backend)
}

// TestBuildNodeSealSubsystem_InvalidShamirConfig verifies that an invalid
// Shamir threshold returns an error (not a panic).
func TestBuildNodeSealSubsystem_InvalidShamirConfig(t *testing.T) {
	dataDir := t.TempDir()
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = "shamir"
	cfg.Seal.ShamirThreshold = 5 // threshold > total is invalid
	cfg.Seal.ShamirTotal = 3

	_, err := buildNodeSealSubsystem(context.Background(), cfg, dataDir, nil, nil, server.CryptoOptions{})
	require.Error(t, err, "invalid Shamir params must return an error")
	var sce *StorageCreateError
	require.True(t, errors.As(err, &sce))
	assert.Equal(t, "seal-strategy", sce.Backend)
}

// A malformed audit failure policy or mTLS binding policy fails the boot
// with a typed error, on the unsealed and the auto-unsealed path alike. The
// malformed revocation cache TTL is covered by
// TestNewStandaloneNode_FailedBootLeavesNoReclaimSweeper.
func TestNewStandaloneNode_MalformedAuthSettingFailsBoot(t *testing.T) {
	isServices := func(err error) bool { var e *ServicesCreateError; return errors.As(err, &e) }
	for name, set := range map[string]func(*qrdbconfig.Config){
		"audit failure policy": func(c *qrdbconfig.Config) { c.Auth.AuditFailurePolicy = "shrug" },
		"mtls binding policy":  func(c *qrdbconfig.Config) { c.Auth.MTLSBindingPolicy = "sometimes" },
	} {
		t.Run(name+"/unsealed", func(t *testing.T) {
			cfg := qrdbconfig.DefaultConfig()
			cfg.Raft.DataDir = t.TempDir()
			cfg.Storage.Backend = string(database.BackendMemory)
			cfg.Databases = []qrdbconfig.DatabaseConfig{{Name: "default", Backend: string(database.BackendMemory)}}
			cfg.Protocols.REST, cfg.Protocols.GRPC, cfg.Protocols.QUIC = false, false, false
			cfg.Protocols.Unix, cfg.Protocols.MCP = false, false
			set(cfg)
			if n, err := NewStandaloneNode(context.Background(), cfg, nil); n != nil || !isServices(err) {
				t.Fatalf("node = %v, err = %v", n, err)
			}
		})
		t.Run(name+"/auto-unsealed", func(t *testing.T) {
			cfg := sealedStandaloneConfig(t, t.TempDir())
			set(cfg)
			if n, err := NewStandaloneNode(context.Background(), cfg, nil, WithSealPassphrase([]byte("correct horse"))); n != nil || !isServices(err) {
				t.Fatalf("node = %v, err = %v", n, err)
			}
		})
	}
}

func TestAttemptAutoUnseal_FailuresKeepTheBarrierSealed(t *testing.T) {
	ctx := context.Background()
	log := slog.New(slog.DiscardHandler)
	passphrase := qrdbconfig.SealConfig{Strategy: string(seal.StrategyPassphrase)}

	t.Run("wrong passphrase", func(t *testing.T) {
		barrier, cleanup := newTestBarrier(t)
		t.Cleanup(cleanup)
		if !attemptAutoUnseal(ctx, barrier, passphrase, []byte("correct horse"), log) {
			t.Fatal("first boot did not initialize and unseal")
		}
		if err := barrier.Seal(); err != nil {
			t.Fatal(err)
		}
		if attemptAutoUnseal(ctx, barrier, passphrase, []byte("battery staple"), log) {
			t.Fatal("a wrong passphrase unsealed the barrier")
		}
		if !barrier.IsSealed() {
			t.Fatal("barrier unsealed after a failed attempt")
		}
	})

	t.Run("already unsealed", func(t *testing.T) {
		barrier, cleanup := newTestBarrier(t)
		t.Cleanup(cleanup)
		if !attemptAutoUnseal(ctx, barrier, passphrase, []byte("correct horse"), log) {
			t.Fatal("first boot did not initialize and unseal")
		}
		if !attemptAutoUnseal(ctx, barrier, passphrase, []byte("correct horse"), log) || barrier.IsSealed() {
			t.Fatal("an attempt on an unsealed barrier must report it unsealed")
		}
	})

	t.Run("unknown strategy cannot initialize without hardware", func(t *testing.T) {
		barrier, cleanup := newTestBarrier(t)
		t.Cleanup(cleanup)
		if attemptAutoUnseal(ctx, barrier, qrdbconfig.SealConfig{Strategy: "hsm-of-the-future"}, nil, log) {
			t.Fatal("an unknown strategy with no credentials unsealed the barrier")
		}
		if !barrier.IsSealed() {
			t.Fatal("barrier unsealed")
		}
	})
}

// An explicitly ephemeral node (no data directory) keeps its seal store in
// memory, defaults the root-key path and credential strategy, and configures
// Shamir from the seal settings -- and leaves no seal directory behind in
// the process's working directory.
func TestBuildNodeSealSubsystem_EphemeralShamirDefaults(t *testing.T) {
	cfg := qrdbconfig.DefaultConfig()
	cfg.Seal.Enabled = true
	cfg.Seal.Strategy = string(seal.StrategyShamir)
	cfg.Seal.ShamirThreshold, cfg.Seal.ShamirTotal = 2, 3
	cfg.Seal.RootKeyPath = ""
	cfg.Seal.CredentialStrategy = ""

	sub, err := buildNodeSealSubsystem(context.Background(), cfg, "", slog.New(slog.DiscardHandler), nil, server.CryptoOptions{})
	if err != nil {
		t.Fatalf("buildNodeSealSubsystem: %v", err)
	}
	t.Cleanup(func() { _ = sub.close() })
	if !sub.barrier.IsSealed() {
		t.Error("a freshly built barrier must be sealed")
	}
	if sub.credCoreSvc == nil || sub.barrierRegistry == nil || sub.pinBackend == nil {
		t.Fatalf("subsystem = %+v; want credentials, registry and PIN backend", sub)
	}
	if _, err := os.Stat(sub.sealDataDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("ephemeral seal store touched %q on disk: %v", sub.sealDataDir, err)
	}
}

// Each construction step's failure is the typed StorageCreateError naming
// the step, with its cause unwrapping.
func TestBuildNodeSealSubsystem_Refusals(t *testing.T) {
	notADir := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(notADir, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		dataDir string
		set     func(*qrdbconfig.Config)
		backend string
		cause   func(error) bool
	}{
		"seal store under a file": {dataDir: notADir, set: func(*qrdbconfig.Config) {}, backend: "seal",
			cause: func(err error) bool { return err != nil }},
		"unknown strategy": {set: func(c *qrdbconfig.Config) { c.Seal.Strategy = "hsm-of-the-future" }, backend: "seal-strategy",
			cause: func(err error) bool {
				var e *seal.StrategyNotRegisteredError
				return errors.As(err, &e) && e.Name == "hsm-of-the-future"
			}},
		"unknown credential strategy": {set: func(c *qrdbconfig.Config) { c.Seal.CredentialStrategy = "carrier-pigeon" }, backend: "seal-credentials",
			cause: func(err error) bool { return errors.Is(err, credentials.ErrInvalidStrategy) }},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := qrdbconfig.DefaultConfig()
			cfg.Seal.Enabled = true
			cfg.Seal.Strategy = string(seal.StrategyPassphrase)
			tc.set(cfg)
			dataDir := tc.dataDir
			if dataDir == "" {
				dataDir = t.TempDir()
			}
			sub, err := buildNodeSealSubsystem(context.Background(), cfg, dataDir, slog.New(slog.DiscardHandler), nil, server.CryptoOptions{})
			var create *StorageCreateError
			if sub != nil || !errors.As(err, &create) || create.Backend != tc.backend || !tc.cause(create.Err) {
				t.Fatalf("buildNodeSealSubsystem = %v, %v; want *StorageCreateError for %s", sub, err, tc.backend)
			}
		})
	}
}

// A node with no volume registry starts no reporter; a reporter that cannot
// be constructed or started is logged and not recorded on the node.
func TestStartVolumeReporter_Refusals(t *testing.T) {
	ctx := context.Background()
	svcNode := newBareStandaloneNode(t).svcNode.Load()
	registry, err := newVolumeRegistry()
	if err != nil {
		t.Fatal(err)
	}

	bare := &Node{}
	bare.startVolumeReporter(ctx, svcNode, "node-1")
	if bare.volumeReporter != nil {
		t.Fatal("a node with no volume registry recorded a reporter")
	}

	for name, tc := range map[string]struct {
		nodeID string
		sealed bool
		want   string
	}{
		"no node id":  {nodeID: "", want: "failed to construct volume-pool Reporter"},
		"sealed node": {nodeID: "node-1", sealed: true, want: "failed to start volume-pool Reporter"},
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			n := &Node{volumeRegistry: registry, logger: slog.New(slog.NewTextHandler(&logs, nil))}
			if tc.sealed {
				barrier, cleanup := newTestBarrier(t)
				t.Cleanup(cleanup)
				n.barrier.Store(barrier)
			}
			n.startVolumeReporter(ctx, svcNode, tc.nodeID)
			if n.volumeReporter != nil {
				t.Fatal("a refused reporter was recorded on the node")
			}
			if !strings.Contains(logs.String(), tc.want) {
				t.Fatalf("logs = %q; want %q", logs.String(), tc.want)
			}
		})
	}
}

// With no host there is no catalog to attach, and that is not an error.
func TestAttachVolumeCatalog_NothingToAttach(t *testing.T) {
	if err := (&Node{}).attachVolumeCatalog(nil); err != nil {
		t.Fatalf("attachVolumeCatalog = %v", err)
	}
}

// TestBackgroundWork_NothingToRun: a node with nothing to complete, no lease
// host and no reclaim sweeper starts no background work, so no background
// context is created.
func TestBackgroundWork_NothingToRun(t *testing.T) {
	n := &Node{}
	if err := n.completeBoot(context.Background()); err != nil {
		t.Fatalf("completeBoot: %v", err)
	}
	if err := n.startLeaseExpiry(nil, nil, nil, nil, 0, qrdbconfig.LeaseConfig{}); err != nil {
		t.Fatalf("startLeaseExpiry: %v", err)
	}
	n.startReclaimSweep(nil, nil, 0)
	if n.bgCtx != nil {
		t.Fatal("no background context may be created when there is nothing to run")
	}
}

// sealedCallerProbe is an embedder's own sealed-window probe that reports
// the node sealed.
type sealedCallerProbe struct{}

func (sealedCallerProbe) IsSealed() bool { return true }

// TestNode_CallerSealedWindowProbeWins: a sealed-window probe the embedder
// passes in its server options is the one the network listeners read. The
// node's own default probe (open on this seal-disabled node) must not
// replace it, so a REST data-plane call is refused as sealed.
func TestNode_CallerSealedWindowProbeWins(t *testing.T) {
	tlsCfg, pool := preboundServerTLS(t)
	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Seal.Enabled = false
	cfg.Seal.Strategy = "none"
	cfg.Server.Host = "127.0.0.1"
	cfg.Protocols.REST = true
	cfg.Auth = qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}
	n, err := NewStandaloneNode(context.Background(), cfg, []server.ServerOption{
		server.WithTLS(tlsCfg), server.WithRESTListener(restLn),
		server.WithSealedWindowProbe(sealedCallerProbe{}),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}},
	}
	defer client.CloseIdleConnections()
	resp, err := client.Get("https://" + n.Server().RESTAddr() + "/v1/kv/foo")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusServiceUnavailable, resp.StatusCode, "body: %s", body)
	require.Contains(t, string(body), "SEALED", "the embedder's probe must decide the sealed window")
}

// TestNode_DataPlaneAccessorsClosedUntilReleaseAdmission (SPEC rolling
// upgrades clause (3)): Services, KVService and AdminService hand an
// embedder the raw service graph, which no seal probe guards, so on a
// clustered node they return nil until the restart release check admits
// the node, and stay nil when the check refuses it (quarantine).
func TestNode_DataPlaneAccessorsClosedUntilReleaseAdmission(t *testing.T) {
	t.Cleanup(releasetest.Set("0.60.0-alpha"))
	cases := []struct {
		name     string
		last     string
		admitted bool
	}{
		{name: "same release admitted", last: "0.60.0-alpha", admitted: true},
		{name: "gap refused", last: "0.58.0-alpha"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			kv := &releaseHistoryKV{keys: map[string]bool{featuregate.ReleasePrefix + "1/" + tc.last: true}}
			n := gatedNode(t, kv, embedded.WithLeaseService(noLeases{}))
			n.svcNode.Store(&lifecycle.Node{KV: kv, Admin: struct{ service.AdminServicer }{},
				Rebalance: struct{ service.RebalanceServicer }{}, User: struct{ user.UserServicer }{}})
			var factors service.AuthFactorServicer = struct{ service.AuthFactorServicer }{}
			n.authFactorSvc.Store(&factors)
			var login service.UserAuthFactorServicer = struct{ service.UserAuthFactorServicer }{}
			n.loginFactorSvc.Store(&login)
			l := &closingLeader{}
			n.startFeatureGate(l, kv)
			t.Cleanup(func() {
				n.bgCancel()
				require.NoError(t, n.stopFeatureGate())
			})
			require.Eventually(t, func() bool { return l.asked.Load() > 0 }, 2*time.Second, 5*time.Millisecond)

			assert.Nil(t, n.Services(), "Services before release admission")
			assert.Nil(t, n.KVService(), "KVService before release admission")
			assert.Nil(t, n.AdminService(), "AdminService before release admission")
			// Codex round 30 P1 (node.go:5783): every public data-plane
			// accessor, the factor services included, is closed alike.
			assert.Nil(t, n.RebalanceService(), "RebalanceService before release admission")
			assert.Nil(t, n.UserService(), "UserService before release admission")
			assert.Nil(t, n.AuthFactorService(), "AuthFactorService before release admission")
			assert.Nil(t, n.UserAuthFactorService(), "UserAuthFactorService before release admission")

			l.known.Store(true)
			n.featureWG.Wait()
			if tc.admitted {
				require.NoError(t, n.Refusal())
				assert.NotNil(t, n.Services(), "an admitted node hands out its services")
				assert.NotNil(t, n.KVService())
				assert.NotNil(t, n.AdminService())
				assert.NotNil(t, n.RebalanceService())
				assert.NotNil(t, n.UserService())
				assert.NotNil(t, n.AuthFactorService())
				assert.NotNil(t, n.UserAuthFactorService())
				return
			}
			require.Error(t, n.Refusal(), "a gap restart is quarantined")
			assert.Nil(t, n.Services(), "a quarantined node hands out no services")
			assert.Nil(t, n.KVService())
			assert.Nil(t, n.AdminService())
			assert.Nil(t, n.RebalanceService())
			assert.Nil(t, n.UserService())
			assert.Nil(t, n.AuthFactorService())
			assert.Nil(t, n.UserAuthFactorService())
		})
	}
}
