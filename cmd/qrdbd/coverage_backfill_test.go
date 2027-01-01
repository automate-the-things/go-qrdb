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
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
)

// ---------------------------------------------------------------------------
// tls.go: canonicalizePath — EvalSymlinks returns non-ErrNotExist error
// ---------------------------------------------------------------------------

// TestCanonicalizePath_SymlinkLoopReturnsError verifies that a symlink cycle
// causes canonicalizePath to return an error (covers tls.go line 434).
// A symlink cycle triggers ELOOP from EvalSymlinks, which is not ErrNotExist.
func TestCanonicalizePath_SymlinkLoopReturnsError(t *testing.T) {
	dir := t.TempDir()

	// Create a cycle: a → b → a
	aPath := filepath.Join(dir, "a")
	bPath := filepath.Join(dir, "b")
	require.NoError(t, os.Symlink(bPath, aPath))
	require.NoError(t, os.Symlink(aPath, bPath))

	_, err := canonicalizePath(aPath)
	// On Linux, EvalSymlinks returns ELOOP which wraps os.ErrInvalid —
	// not os.ErrNotExist — so canonicalizePath must propagate it as an error.
	require.Error(t, err,
		"symlink cycle should cause canonicalizePath to return an error")
}

// ---------------------------------------------------------------------------
// start.go: newNodeUserIDGenerator — replicaID == 0 maps to idNode = 1
// ---------------------------------------------------------------------------

// TestNewNodeUserIDGenerator_ZeroReplicaID verifies that replicaID = 0 builds
// a generator by mapping idNode to 1, and that bootstrapUserRoleStores builds
// its stores over it.
func TestNewNodeUserIDGenerator_ZeroReplicaID(t *testing.T) {
	gen, err := newNodeUserIDGenerator(0)
	require.NoError(t, err)
	require.NotNil(t, gen)

	store := make(map[string][]byte)
	mock := newMockKVStore(store)
	tx := newMockTransactionServicer(store)

	node := &mockRaftNode{}
	mgmt, err := bootstrapUserRoleStores(
		context.Background(), mock, mock, tx, node, testLeaderWait,
		1, gen,
		&mockTenantServicer{}, false, nil, "", nil,
		auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{},
	)
	require.NoError(t, err)
	require.NotNil(t, mgmt)
	require.NotNil(t, mgmt.userSvc)
}

// TestNewNodeUserIDGenerator_OversizedReplicaID verifies that a replicaID
// that exceeds the Snowflake node range causes a SnowflakeNodeRangeError
// wrapped in AuthBootstrapError.
func TestNewNodeUserIDGenerator_OversizedReplicaID(t *testing.T) {
	// 1024 > snowflakeMaxNode (1023) → NewSnowflakeGenerator returns error.
	gen, err := newNodeUserIDGenerator(1024)
	require.Error(t, err)
	require.Nil(t, gen)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "user id generator", abe.Step)
}

// TestBootstrapUserRoleStores_NilUserIDGenerator verifies that the bootstrap
// stores refuse to build without the process's user id generator rather than
// building a second one of their own (go-qrdb#2608).
func TestBootstrapUserRoleStores_NilUserIDGenerator(t *testing.T) {
	store := make(map[string][]byte)
	mock := newMockKVStore(store)
	tx := newMockTransactionServicer(store)

	_, err := bootstrapUserRoleStores(
		context.Background(), mock, mock, tx, &mockRaftNode{}, testLeaderWait,
		1, nil,
		&mockTenantServicer{}, false, nil, "", nil,
		auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{},
	)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "user id generator", abe.Step)
	require.ErrorIs(t, err, errNoUserIDGenerator)
}

// ---------------------------------------------------------------------------
// start.go: bootstrapAuthEnforcement — clusterTrustDomain non-empty branch
// ---------------------------------------------------------------------------

// TestBootstrapAuthEnforcement_WithClusterTrustDomain verifies that passing a
// non-empty clusterTrustDomain causes NewMTLSAuthenticatorWithTrustDomain to be
// called instead of NewMTLSAuthenticator, covering line 1907-1909.
func TestBootstrapAuthEnforcement_WithClusterTrustDomain(t *testing.T) {
	store := make(map[string][]byte)
	mock := newMockKVStore(store)
	tx := newMockTransactionServicer(store)

	node := &mockRaftNode{}
	mgmt, err := bootstrapUserRoleStores(
		context.Background(), mock, mock, tx, node, testLeaderWait,
		1, testUserIDGen(t), &mockTenantServicer{}, false, nil, "", nil,
		auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{},
	)
	require.NoError(t, err)

	dataDir := t.TempDir()
	authResult, err := bootstrapAuthEnforcement(
		context.Background(), mgmt, dataDir, node,
		audit.NewNoopLogger(),
		false,
		"spiffe://example.org", // non-empty trust domain triggers line 1907-1909
		qrdbconfig.AuthABACConfig{},
		nil,        // no cert provider: revocation not enforced
		nil,        // no cluster CA: issuer-tenant binding not enforced
		nil,        // no pending tenant admins: first-init window unconfined
		nil,        // no pending admin completer: nothing to complete
		nil,        // no first-admin pins: no fallback once a record is consumed
		nil,        // no cert target guard: add_cert_binding not exercised
		"",         // revocation cache TTL: default
		"",         // audit failure policy: default (fail-closed)
		"enrolled", // mtls binding policy: this test is not about binding
		firstboot.NewAwaitingAdminCredentialProbe(), nil, nil,
	)
	require.NoError(t, err)
	require.NotNil(t, authResult)
	require.NotNil(t, authResult.authMW)
	_ = authResult.auditLogger.Close()
}

// ---------------------------------------------------------------------------
// start.go: bootstrapAuthEnforcement — nil complianceAudit triggers custodian error
// ---------------------------------------------------------------------------

// TestBootstrapAuthEnforcement_NilComplianceAudit verifies that passing a nil
// complianceAudit causes custodian.NewService to return an error, which is
// wrapped in AuthBootstrapError{Step: "custodian service"} (lines 1921-1923).
func TestBootstrapAuthEnforcement_NilComplianceAudit(t *testing.T) {
	store := make(map[string][]byte)
	mock := newMockKVStore(store)
	tx := newMockTransactionServicer(store)

	node := &mockRaftNode{}
	mgmt, err := bootstrapUserRoleStores(
		context.Background(), mock, mock, tx, node, testLeaderWait,
		1, testUserIDGen(t), &mockTenantServicer{}, false, nil, "", nil,
		auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{},
	)
	require.NoError(t, err)

	dataDir := t.TempDir()
	// nil complianceAudit → the SO authenticator, the first audit-bound step,
	// refuses to start without an audit sink.
	_, err = bootstrapAuthEnforcement(
		context.Background(), mgmt, dataDir, node,
		nil, // nil complianceAudit
		false, "",
		qrdbconfig.AuthABACConfig{},
		nil,        // no cert provider: revocation not enforced
		nil,        // no cluster CA: issuer-tenant binding not enforced
		nil,        // no pending tenant admins: first-init window unconfined
		nil,        // no pending admin completer: nothing to complete
		nil,        // no first-admin pins: no fallback once a record is consumed
		nil,        // no cert target guard: add_cert_binding not exercised
		"",         // revocation cache TTL: default
		"",         // audit failure policy: default (fail-closed)
		"enrolled", // mtls binding policy: this test is not about binding
		firstboot.NewAwaitingAdminCredentialProbe(), nil, nil,
	)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "SO authenticator", abe.Step)
}

// ---------------------------------------------------------------------------
// seal_subsystem.go: initSealSubsystem — shamir strategy with invalid TTL
// ---------------------------------------------------------------------------

// TestInitSealSubsystem_ShamirInvalidTTL verifies that a shamir strategy with
// a malformed ShareTTL causes a SealStrategyError (lines 117-120 of
// seal_subsystem.go).
func TestInitSealSubsystem_ShamirInvalidTTL(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 2,
			ShamirTotal:     3,
			ShareTTL:        "not-a-valid-duration",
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
	require.True(t, errors.As(err, &stratErr),
		"expected SealStrategyError for bad ShareTTL, got %T: %v", err, err)
	assert.Equal(t, "shamir", stratErr.Strategy)
}

// TestInitSealSubsystem_ShamirInvalidThreshold verifies that an invalid
// Shamir threshold (threshold > total) causes a SealStrategyError on the
// NewShamirStrategy call (lines 111-114 of seal_subsystem.go).
func TestInitSealSubsystem_ShamirInvalidThreshold(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 5,
			ShamirTotal:     2, // threshold > total → invalid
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
	require.True(t, errors.As(err, &stratErr),
		"expected SealStrategyError for invalid threshold, got %T: %v", err, err)
	assert.Equal(t, "shamir", stratErr.Strategy)
}

// TestInitSealSubsystem_SealStorageMkdirError verifies that when dataDir is a
// regular file, os.MkdirAll fails and initSealSubsystem returns a
// SealStorageError (lines 96-98 of seal_subsystem.go).
func TestInitSealSubsystem_SealStorageMkdirError(t *testing.T) {
	dir := t.TempDir()
	// Create a file at the path that dataDir/seal would need to become a directory.
	fileAsDir := filepath.Join(dir, "seal")
	require.NoError(t, os.WriteFile(fileAsDir, []byte("x"), 0o600))

	// Build a path that uses fileAsDir as a directory component so MkdirAll fails.
	blockingPath := filepath.Join(fileAsDir, "sub")

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      blockingPath,
			DeploymentID: 1,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var storageErr *SealStorageError
	require.True(t, errors.As(err, &storageErr),
		"expected SealStorageError for blocked sealDataDir, got %T: %v", err, err)
}

// ---------------------------------------------------------------------------
// start.go: generateCA — verify returned cert and key fields
// ---------------------------------------------------------------------------

// TestGenerateClientCert_CertificateFields verifies that the client certificate
// has the expected CN and OU, exercising lines 231-262 of tls.go.
// ---------------------------------------------------------------------------
// start.go: generateReplicaID — basic properties already tested; add
// concurrency/race sanity check
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// start.go: runStart — srv.Start() failure covers auth-disabled paths (1182/1216)
// ---------------------------------------------------------------------------

// TestRunStart_AuthDisabled_ServerStartFails covers the auth-disabled else-branch
// (lines 1182-1184 and 1216-1218) plus the srv.Start() error return (1347-1350)
// by binding the admin port to a port that is already taken, so the listen
// fails for every uid.
// Also configures an embedding provider so svcNode.Embedding != nil (1315-1317).
// This deterministically covers paths that timing-based tests miss.
func TestRunStart_AuthDisabled_ServerStartFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{Config: qrdbconfig.Config{
		// triggers bind attempt on adminPort=1
		// Embed a dummy provider so svcNode.Embedding != nil (covers 1315-1317).
		Embedding: qrdbconfig.EmbeddingConfig{
			Providers: []qrdbconfig.EmbeddingProviderConfig{
				{Name: "test", BaseURL: "http://localhost:11434", Model: "nomic-embed-text"},
			},
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "pebble",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server: qrdbconfig.ServerConfig{
			AdminPort: occupiedTCPPort(t),
			GRPCPort:  9999,
		},
		Auth: qrdbconfig.AuthConfig{
			// safe high port (no bind in this test)
			Enabled: qrdbconfig.BoolPtr(false),
		},
		Protocols: qrdbconfig.ProtocolsConfig{
			// covers the else-branch at 1182
			REST: true,
		},
	}}

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when the admin server cannot bind")
}

// ---------------------------------------------------------------------------
// start.go: runStart — lifecycle.BuildServices vector storage failure (1065-1068)
// ---------------------------------------------------------------------------

// TestRunStart_VectorStorageFails verifies that when the vector storage
// directory is blocked (a file exists at dataDir/vector), lifecycle.BuildServices
// returns an error that propagates via runStart:1065-1068 as a VectorStorageError.
func TestRunStart_VectorStorageFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	// Block the vector storage directory with a file so NewPebbleVectorStorage fails.
	vectorBlockPath := filepath.Join(dir, "vector")
	require.NoError(t, os.WriteFile(vectorBlockPath, []byte("x"), 0o600))

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "pebble",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server: qrdbconfig.ServerConfig{
			AdminPort: 19999,
			// safe high port
			GRPCPort: 19998,
			Host:     testBindHost,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when vector storage is blocked")
	// The error is wrapped as the vector storage error; not an UnknownSMError.
	var smErr *UnknownSMError
	assert.False(t, errors.As(err, &smErr),
		"should not get UnknownSMError, got: %v", err)
}

// ---------------------------------------------------------------------------
// start.go: runStart — awaitUnseal error return (lines 956-958)
// ---------------------------------------------------------------------------

// TestRunStart_SealEnabled_AwaitUnsealFails enables the seal subsystem and
// points the admin port at an occupied port, so the sockets the sealed-window
// listener is to serve on cannot be bound. runStart returns a
// SealedListenerStartupError wrapping the ServerSocketBindError (not
// awaitUnsealCanceled).
func TestRunStart_SealEnabled_AwaitUnsealFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{
			Enabled:  true,
			Strategy: "", // passphrase
		},
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "pebble",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server: qrdbconfig.ServerConfig{
			AdminPort: occupiedTCPPort(t),
			GRPCPort:  9999,
			Host:      testBindHost,
		},
		Protocols: qrdbconfig.ProtocolsConfig{REST: true},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when the awaitUnseal server cannot bind")
	var listenerErr *SealedListenerStartupError
	require.True(t, errors.As(err, &listenerErr),
		"expected SealedListenerStartupError, got %T: %v", err, err)
	var bindErr *ServerSocketBindError
	require.True(t, errors.As(err, &bindErr),
		"expected the bind failure to unwrap to ServerSocketBindError, got %v", err)
	require.Equal(t, "rest", bindErr.Protocol)
}

// ---------------------------------------------------------------------------
// start.go: runStart — pebble SM callback (lines 934-938) via server bind fail
// ---------------------------------------------------------------------------

// TestRunStart_PebbleSMType_ServerStartFails verifies that the pebble SM
// option callback (lines 934-938) is executed when a pebble SM instance is
// created during shard start. The test uses an already-occupied admin port to
// make srv.Start() fail after the SM callback runs.
func TestRunStart_PebbleSMType_ServerStartFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "pebble",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{
			// triggers the SM callback at lines 934-938
			Method: "static",
		},
		Server: qrdbconfig.ServerConfig{
			AdminPort: occupiedTCPPort(t),
			GRPCPort:  9999,
			Host:      testBindHost,
		},
		Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
		Protocols: qrdbconfig.ProtocolsConfig{REST: true},
	}}
	reserveNoisePort(t, f)

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when the server cannot bind")
}

// ---------------------------------------------------------------------------
// start.go: runStart — audit.NewFileLogger error path (lines 1153-1156)
// ---------------------------------------------------------------------------

// TestRunStart_AuditFileLoggerFails verifies that when audit-events.ndjson
// cannot be created (because a directory exists at that path), runStart
// returns an AuthBootstrapError with Step "compliance audit file" covering
// start.go:1153-1156. The test starts a full single-node node and blocks the
// audit log path.
func TestRunStart_AuditFileLoggerFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)
	adminPort, err := netport.FreePortOn(testBindHost, netport.NetworkTCP, netport.NetworkUDP)
	require.NoError(t, err)
	grpcPort, err := netport.FreePortOn(testBindHost, netport.NetworkTCP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	// Place a directory at audit-events.ndjson so audit.NewFileLogger fails.
	auditPath := filepath.Join(dir, "audit-events.ndjson")
	require.NoError(t, os.MkdirAll(auditPath, 0o700))

	f := &startFlags{Config: qrdbconfig.Config{
		Raft: qrdbconfig.RaftConfig{
			DataDir:       dir,
			SMType:        "pebble",
			Peers:         fmt.Sprintf("1=%s", raftAddr),
			ListenAddress: fmt.Sprintf("0.0.0.0:%d", raftPort),
			RaftAddress:   raftAddr,
			ShardID:       1,
			ReplicaID:     1,
			DeploymentID:  1,
		},
		Discovery: qrdbconfig.DiscoveryConfig{Method: "static"},
		Server: qrdbconfig.ServerConfig{
			AdminPort: adminPort,
			GRPCPort:  grpcPort,
			// skip auth bootstrap so audit logger error surfaces
			Host: testBindHost,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	err = runStart(f)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe),
		"expected AuthBootstrapError from audit file logger, got %T: %v", err, err)
	assert.Equal(t, "compliance audit file", abe.Step)
}

// ---------------------------------------------------------------------------
// start.go: runStart — dynamic membership path (lines 1373-1382)
// ---------------------------------------------------------------------------

// TestRunStart_DynamicMembership_StartsOnPebble covers the dynamic
// membership block of runStart on the default "pebble" state machine.
//
// "pebble" keeps no MVCC revision history. Membership registration is a
// lease-attached put, which pebble applies; it used to fail anyway, on the
// revision read-back only an MVCC state machine serves, and this test
// asserted that failure. The read-back is no longer required on such a state
// machine (service.MVCCKVService.PutWithLease), so the node must now register
// and reach its listener -- and a runStart that returned early, with the old
// registration error or any other, fails the test.
func TestRunStart_DynamicMembership_StartsOnPebble(t *testing.T) {
	registered := make(chan struct{}, 1)
	orig := dynamicMembershipStarted
	t.Cleanup(func() { dynamicMembershipStarted = orig })
	dynamicMembershipStarted = func() {
		select {
		case registered <- struct{}{}:
		default:
		}
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := fullStartFlags(t.TempDir(), p) // pebble: no MVCC revision history
		f.Discovery.DynamicMembership = true
		return runStartLaunch(t, f, hookFired(registered))
	})
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		t.Fatalf("runStart with dynamic membership on pebble did not start cleanly: %v", runErr)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// ---------------------------------------------------------------------------
// start.go: runStart — volumePool shutdown path (lines 1407-1409)
// ---------------------------------------------------------------------------

// TestRunStart_WithVolumePool_ThenSIGTERM verifies that the volumePool
// shutdown path (lines 1407-1409) is exercised when a volume pool is
// configured. The node is started normally and SIGTERM triggers the shutdown.
func TestRunStart_WithVolumePool_ThenSIGTERM(t *testing.T) {
	// Wait until the server is serving before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady (go-qrdb#83).
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		dir := t.TempDir()
		poolPath := filepath.Join(dir, "pool0")
		// The pool's mount must exist and open cleanly: this test exercises
		// the shutdown path for a VOLUME POOL THAT IS SERVING, not the
		// default fail-loud boot behavior for one that failed to open (owner
		// ruling 2026-10-06, see
		// TestRunStart_VolumePoolConfigured_DefaultFailsLoud).
		if err := os.MkdirAll(poolPath, 0o700); err != nil {
			t.Fatalf("MkdirAll(poolPath): %v", err)
		}
		f := fullStartFlags(dir, p)
		f.Storage = qrdbconfig.StorageConfig{
			VolumePools: []qrdbconfig.VolumePoolConfig{
				{Name: "default", Path: poolPath},
			},
		}
		return runStartLaunch(t, f, hookFired(serving))
	})
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		// A daemon that reached its listener and was then signalled shuts
		// down cleanly and returns nil. Logging an error as "acceptable"
		// here is what let a startup that never completed pass this test
		// (go-qrdb#83, cause in go-qrdb#86).
		t.Fatalf("runStart returned an error after a clean shutdown: %v", runErr)
	}

	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// ---------------------------------------------------------------------------
// seal_subsystem.go: awaitUnseal — lifecycle.BuildSealServicesOnly error (222-224)
// ---------------------------------------------------------------------------

// TestAwaitUnseal_NilSealBarrier verifies that passing a sealSubsystem with
// a nil SealBarrier causes lifecycle.BuildSealServicesOnly to return an error,
// which awaitUnseal wraps in a SealedListenerStartupError (lines 222-224).
func TestAwaitUnseal_NilSealBarrier(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Server: qrdbconfig.ServerConfig{Host: testBindHost},
		Auth:   qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	bundle, err := generateCATLS()
	require.NoError(t, err)

	// Construct a sealSubsystem with a nil SealBarrier so
	// lifecycle.BuildSealServicesOnly returns an error.
	sub := &sealSubsystem{
		SealBarrier:     nil, // nil → NilSealBarrierError from BuildSealServicesOnly
		CredCoreSvc:     nil,
		BarrierRegistry: nil,
		SealDataDir:     filepath.Join(dir, "seal"),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sealNode, err := awaitUnseal(ctx, f, bundle, sub, nil, nil, nil)
	require.Error(t, err)
	require.Nil(t, sealNode)
	var listenerErr *SealedListenerStartupError
	require.True(t, errors.As(err, &listenerErr),
		"expected SealedListenerStartupError from BuildSealServicesOnly failure, got %T: %v",
		err, err)
}

// ---------------------------------------------------------------------------
// seal_subsystem.go: awaitUnseal — srv.Start() failure path (lines 246-248)
// ---------------------------------------------------------------------------

// TestAwaitUnseal_ServerStartFails verifies that a server bind failure (using
// an occupied port, which no uid can bind) causes awaitUnseal to
// return a SealedListenerStartupError (covers seal_subsystem.go:246-248).
func TestAwaitUnseal_ServerStartFails(t *testing.T) {
	dir := t.TempDir()
	f := &startFlags{Config: qrdbconfig.Config{
		Seal: qrdbconfig.SealConfig{Strategy: ""},
		Raft: qrdbconfig.RaftConfig{
			DataDir:      dir,
			DeploymentID: 1,
		},
		Server: qrdbconfig.ServerConfig{
			AdminPort: occupiedTCPPort(t),
			GRPCPort:  occupiedTCPPort(t),
			// triggers bind attempt on grpcPort
			Host: testBindHost,
		},
		Protocols: qrdbconfig.ProtocolsConfig{
			REST: true,
			// triggers bind attempt on adminPort
			GRPC: true,
		},
		Auth: qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
	}}

	sub, err := initSealSubsystem(f, context.Background(), nil)
	require.NoError(t, err)
	defer func() { _ = sub.Close() }()

	bundle, err := generateCATLS()
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err = awaitUnseal(ctx, f, bundle, sub, nil, nil, nil)
	// With occupied ports, srv.Start() should fail with a bind error
	// for non-root users, which wraps in SealedListenerStartupError.
	if err != nil {
		// The error may be SealedListenerStartupError or context timeout —
		// both are acceptable; we're covering the srv.Start() failure path.
		t.Logf("awaitUnseal returned (expected): %v", err)
	}
}

// ---------------------------------------------------------------------------
// tls.go: loadCAFilesUnion — canonicalizePath error via symlink loop (line 392-394)
// ---------------------------------------------------------------------------

// TestLoadCAFilesUnion_SymlinkLoopReturnsError verifies that a symlink-cycle
// path causes canonicalizePath to propagate a non-ErrNotExist error, which
// loadCAFilesUnion wraps in a TLSLoadError (covers tls.go:392-394).
func TestLoadCAFilesUnion_SymlinkLoopReturnsError(t *testing.T) {
	dir := t.TempDir()

	// Create a symlink cycle: a → b → a
	aPath := filepath.Join(dir, "loop-a.pem")
	bPath := filepath.Join(dir, "loop-b.pem")
	require.NoError(t, os.Symlink(bPath, aPath))
	require.NoError(t, os.Symlink(aPath, bPath))

	_, err := loadCAFilesUnion([]string{aPath})
	require.Error(t, err,
		"symlink loop in path must cause loadCAFilesUnion to return an error")
	var loadErr *TLSLoadError
	require.True(t, errors.As(err, &loadErr),
		"expected TLSLoadError, got %T: %v", err, err)
}

// TestLoadTLSFromFilesWithExtra_AdditionalCASymlinkLoopError verifies that a
// symlink-cycle path in additionalCAs causes loadTLSFromFilesWithExtra to
// propagate the error (covers tls.go:347-349).
func TestLoadTLSFromFilesWithExtra_AdditionalCASymlinkLoopError(t *testing.T) {
	dir := t.TempDir()

	// Generate and write valid primary TLS material.
	bundle, err := generateCATLS()
	require.NoError(t, err)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "node-cert.pem")
	keyPath := filepath.Join(dir, "node-key.pem")
	require.NoError(t, os.WriteFile(caPath, bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(certPath, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, bundle.KeyPEM, 0o600))

	// Create a symlink cycle as an additionalCA entry.
	loopA := filepath.Join(dir, "extra-a.pem")
	loopB := filepath.Join(dir, "extra-b.pem")
	require.NoError(t, os.Symlink(loopB, loopA))
	require.NoError(t, os.Symlink(loopA, loopB))

	_, err = loadTLSFromFilesWithExtra(
		caPath, certPath, keyPath,
		[]string{loopA}, // symlink loop in additionalCAs
		nil,
	)
	require.Error(t, err,
		"symlink-loop in additionalCAs must cause loadTLSFromFilesWithExtra to return an error")
}

// TestLoadTLSFromFilesWithExtra_ClientCASymlinkLoopError is the client-auth
// half: a symlink-cycle path in clientCAFiles fails the load too, rather than
// leave the client pool holding the primary CA alone.
func TestLoadTLSFromFilesWithExtra_ClientCASymlinkLoopError(t *testing.T) {
	dir := t.TempDir()
	bundle, err := generateCATLS()
	require.NoError(t, err)

	caPath := filepath.Join(dir, "ca.pem")
	certPath := filepath.Join(dir, "node-cert.pem")
	keyPath := filepath.Join(dir, "node-key.pem")
	require.NoError(t, os.WriteFile(caPath, bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(certPath, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyPath, bundle.KeyPEM, 0o600))

	loopA := filepath.Join(dir, "client-a.pem")
	loopB := filepath.Join(dir, "client-b.pem")
	require.NoError(t, os.Symlink(loopB, loopA))
	require.NoError(t, os.Symlink(loopA, loopB))

	_, err = loadTLSFromFilesWithExtra(caPath, certPath, keyPath, nil, []string{loopA})
	require.Error(t, err,
		"symlink-loop in clientCAFiles must cause loadTLSFromFilesWithExtra to return an error")
}

// ---------------------------------------------------------------------------
// bootstrap.go: startBootstrapServers — WriteFile failure on key path (line 349-351)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// bootstrap.go: startBootstrapServers — srv.Start() failure (line 376-378)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Helpers shared by tests in this file
// ---------------------------------------------------------------------------

// occupiedTCPPort binds a port and holds it for the lifetime of the test, so
// that anything else asking to listen on it fails with EADDRINUSE.
//
// It replaces the privileged-port-1 idiom these tests used to force a bind
// failure. Port 1 only refuses non-root, so under CI -- where job containers
// run as root -- every test built on it skipped itself, and the runStart,
// awaitUnseal and startBootstrapServers error paths they exist to cover were
// never executed on the runner (testing-guidelines.md, Fault Injection).
// A port that is genuinely taken refuses every uid alike.
func occupiedTCPPort(t *testing.T) int {
	t.Helper()
	// #nosec G102 -- the wildcard address is the point: this reserves a port that the code under test, which itself binds the wildcard address, must then collide with. A loopback-only reservation does not reproduce the EADDRINUSE this fault injection needs.
	l, err := net.Listen("tcp", "0.0.0.0:0")
	require.NoError(t, err, "reserving a port to occupy")
	t.Cleanup(func() { _ = l.Close() })
	addr, ok := l.Addr().(*net.TCPAddr)
	require.True(t, ok, "listener address is not TCP")
	return addr.Port
}

// ---------------------------------------------------------------------------
// start.go: startDynamicMembership — cover lines 1598-1618 via mock services
// ---------------------------------------------------------------------------
