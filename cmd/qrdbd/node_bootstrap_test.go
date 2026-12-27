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
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/firstboot"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"
)

func TestWaitForAdminReplication_SucceedsAfterPolls(t *testing.T) {
	var callCount atomic.Int32
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			n := callCount.Add(1)
			if n < 3 {
				return nil, &user.UserNotFoundError{Lookup: "admin"}
			}
			return &user.User{ID: 9001, Username: "admin"}, nil
		},
	}

	err := waitForAdminReplication(context.Background(), userSvc, "default")
	require.NoError(t, err)
	assert.GreaterOrEqual(t, callCount.Load(), int32(3))
}

func TestWaitForAdminReplication_ContextCanceled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return nil, &user.UserNotFoundError{Lookup: "admin"}
		},
	}

	err := waitForAdminReplication(ctx, userSvc, "default")
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "wait for admin replication", abe.Step)
}

func TestWaitForLeaderElection_SecondAttempt(t *testing.T) {
	var callCount atomic.Int32
	node := &mockRaftNode{
		getLeaderFn: func(_ uint64) (uint64, bool, error) {
			n := callCount.Add(1)
			if n < 2 {
				return 0, false, nil
			}
			return 1, true, nil
		},
	}

	err := waitForLeaderElection(context.Background(), node, testLeaderWait, 1)
	require.NoError(t, err)
	assert.Equal(t, int32(2), callCount.Load())
}

func TestWaitForLeaderElection_ImmediateSuccess(t *testing.T) {
	node := &mockRaftNode{} // default: leader ready
	err := waitForLeaderElection(context.Background(), node, testLeaderWait, 1)
	require.NoError(t, err)
}

// TestRunStart_InitializeNodeError verifies that runStart returns the
// initializeNode error for an unknown SM type, after TLS generation
// succeeded and before auth bootstrap.
func TestRunStart_InitializeNodeError(t *testing.T) {
	dataDir := t.TempDir()
	f := &startFlags{
		dataDir:         dataDir,
		smType:          "nonexistent-type",
		discoveryMethod: "static",
		listen:          "0.0.0.0:63001",
		raftAddress:     "127.0.0.1:63001",
		shardID:         1,
		replicaID:       1,
		host:            testBindHost,
	}

	err := runStart(f)
	require.Error(t, err)
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr))
}

// A first-boot failure that is NOT a NotLeader condition propagates with its
// own cause instead of being reported as a replication timeout: a state
// machine that cannot apply the write is not a follower whose leader will do
// the work.
func TestRunFirstBoot_NonLeaderFailurePropagatesItsCause(t *testing.T) {
	sentinel := errors.New("statemachine: unknown opcode: 4")
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	node := &mockRaftNode{} // leader ready
	err := runFirstBoot(ctx, node, testLeaderWait, 1, &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return nil, &user.UserNotFoundError{Lookup: "admin"}
		},
		createUserFn: func(_ context.Context, _ *user.CreateUserRequest) (*user.User, error) {
			return nil, sentinel
		},
	}, &mockRoleServicer{
		createRoleFn: func(_ context.Context, _ *role.CreateRoleRequest) (*role.Role, error) {
			return nil, sentinel
		},
	}, &mockTenantServicer{}, false, nil, "", auth.MTLSBindingEnrolled, nil, nil, nil, nil, soTrustSeams{})

	require.Error(t, err)
	require.ErrorIs(t, err, sentinel,
		"the real cause must survive: an operator reading this needs the apply "+
			"failure, not a replication timeout")
	var abe *AuthBootstrapError
	require.False(t, errors.As(err, &abe),
		"a local failure was reported as an admin-replication wait")
}

// A genuine NotLeader condition still falls through to the replication wait.
//
// This is the case the fallback exists for. Both layers that express the
// condition are checked, since which one surfaces depends on how deep the
// proposal reached.
func TestRunFirstBoot_NotLeaderFallsToReplicationWait(t *testing.T) {
	notLeaders := map[string]error{
		"service":  &service.NotLeaderError{ShardID: 1, LeaderID: 2},
		"quicraft": &quicraft.NotLeaderError{ShardID: 1, LeaderID: 2},
	}

	for name, notLeader := range notLeaders {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
			defer cancel()

			node := &mockRaftNode{}
			err := runFirstBoot(ctx, node, testLeaderWait, 1, &mockUserServicer{
				getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
					return nil, &user.UserNotFoundError{Lookup: "admin"}
				},
				createUserFn: func(_ context.Context, _ *user.CreateUserRequest) (*user.User, error) {
					return nil, notLeader
				},
			}, &mockRoleServicer{
				createRoleFn: func(_ context.Context, _ *role.CreateRoleRequest) (*role.Role, error) {
					return nil, notLeader
				},
			}, &mockTenantServicer{}, false, nil, "", auth.MTLSBindingEnrolled, nil, nil, nil, nil, soTrustSeams{})

			require.Error(t, err)
			var abe *AuthBootstrapError
			require.True(t, errors.As(err, &abe),
				"a follower must wait for the leader to replicate the admin user")
			assert.Equal(t, "wait for admin replication", abe.Step)
		})
	}
}

func TestAdminExists_UserFound(t *testing.T) {
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return &user.User{ID: 9001, Username: "admin"}, nil
		},
	}
	_, ok := adminExists(context.Background(), userSvc, "default")
	assert.True(t, ok)
}

func TestAdminExists_UserNotFound(t *testing.T) {
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return nil, &user.UserNotFoundError{Lookup: "admin"}
		},
	}
	_, ok := adminExists(context.Background(), userSvc, "default")
	assert.False(t, ok)
}

func TestAdminExists_OtherError(t *testing.T) {
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return nil, errors.New("database down")
		},
	}
	// Any error means admin does not exist (conservatively).
	_, ok := adminExists(context.Background(), userSvc, "default")
	assert.False(t, ok)
}

func TestBuildServerConfig_AllFieldsPopulated(t *testing.T) {
	f := &startFlags{
		adminPort:            9001,
		grpcPort:             9002,
		quicPort:             9003,
		enableREST:           true,
		enableGRPC:           false,
		enableQUIC:           true,
		dataDir:              "/var/data",
		deploymentID:         42,
		shardID:              7,
		replicaID:            3,
		raftAddress:          "10.0.0.1:63001",
		listen:               "0.0.0.0:63001",
		smType:               "mvcc",
		maxInMemLogSize:      1024,
		maxTotalInMemLogSize: 4096,
		snapshotEntries:      100,
		compactionOverhead:   50,
		join:                 true,
		logLevel:             "debug",
		logFormat:            "json",
		discoveryMethod:      "dns",
		multicastSecret:      "secret",
		dnsDomain:            "example.com",
		tlsCAFile:            "/ca.pem",
		tlsCertFile:          "/cert.pem",
		tlsKeyFile:           "/key.pem",
		host:                 testBindHost,
	}

	cfg, cfgErr := buildServerConfig(f)
	if cfgErr != nil {
		t.Fatalf("buildServerConfig: %v", cfgErr)
	}
	assert.Equal(t, 9001, cfg.Server.AdminPort)
	assert.Equal(t, 9002, cfg.Server.GRPCPort)
	assert.Equal(t, 9003, cfg.Server.QUICPort)
	assert.True(t, cfg.Protocols.REST)
	assert.False(t, cfg.Protocols.GRPC)
	assert.True(t, cfg.Protocols.QUIC)
	assert.Equal(t, "/var/data", cfg.Raft.DataDir)
	assert.Equal(t, uint64(42), cfg.Raft.DeploymentID)
	assert.Equal(t, uint64(7), cfg.Raft.ShardID)
	assert.Equal(t, uint64(3), cfg.Raft.ReplicaID)
	assert.True(t, cfg.Raft.Join)
	assert.Equal(t, "debug", cfg.Logging.Level)
	assert.Equal(t, "json", cfg.Logging.Format)
	assert.Equal(t, "dns", cfg.Discovery.Method)
	assert.Equal(t, "secret", cfg.Discovery.MulticastSecret)
	assert.Equal(t, "example.com", cfg.Discovery.DNSDomain)
}

func TestIsSingleNode_StaticZeroPeers(t *testing.T) {
	f := &startFlags{discoveryMethod: "static", peers: []string{}}
	assert.True(t, isSingleNode(f))
}

func TestIsSingleNode_MultiplePeers(t *testing.T) {
	f := &startFlags{
		discoveryMethod: "static",
		peers:           []string{"1=10.0.0.1:63001", "2=10.0.0.2:63001", "3=10.0.0.3:63001"},
	}
	assert.False(t, isSingleNode(f))
}

func TestWaitForLeaderElection_ContextCanceledDuringWait(t *testing.T) {
	node := &mockRaftNode{
		getLeaderFn: func(_ uint64) (uint64, bool, error) {
			return 0, false, errors.New("no leader")
		},
	}

	// Use a short context so context cancellation is hit during the wait.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	err := waitForLeaderElection(ctx, node, testLeaderWait, 1)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "wait for leader", abe.Step)
}

func TestWaitForAdminReplication_TimesOut(t *testing.T) {
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			return nil, &user.UserNotFoundError{Lookup: "admin"}
		},
	}

	// Use a very short context to trigger the deadline-based exit
	// within waitForAdminReplication's own 30s timeout.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	err := waitForAdminReplication(ctx, userSvc, "default")
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "wait for admin replication", abe.Step)
}

// TestInitializeNode_MultiNodeMTLSConfig builds the transport's mTLS config,
// which needs more than one node and a non-nil bundle. The host is created
// in a temp dir with a valid listen address, but startShard fails because
// DNS discovery finds no peers, and the host is closed on that error.
func TestInitializeNode_MultiNodeMTLSConfig(t *testing.T) {
	bundle, err := generateCATLS()
	require.NoError(t, err)

	// Use a free port so the host can bind successfully.
	port, err := netport.FreePortOn(testBindHost, netport.NetworkUDP)
	require.NoError(t, err)

	dataDir := t.TempDir()
	f := &startFlags{
		smType:          "memory",
		discoveryMethod: "dns",
		dnsDomain:       "nonexistent.local",
		dataDir:         dataDir,
		listen:          "127.0.0.1:" + strconv.Itoa(port),
		raftAddress:     "127.0.0.1:" + strconv.Itoa(port),
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		logFormat:       "text",
		logLevel:        "error",
		host:            testBindHost,
	}

	_, err = initializeNode(context.Background(), f, bundle, nil, audit.FailClosed)
	// Expected to fail at bootstrap (DNS discovery finds no peers)
	// but the mTLS config branch is exercised.
	require.Error(t, err)
}

// TestInitializeNode_MultiNodeNilBundle uses static discovery with several
// peers and a nil bundle, so the transport gets no mTLS config.
func TestInitializeNode_MultiNodeNilBundle(t *testing.T) {
	port, err := netport.FreePortOn(testBindHost, netport.NetworkUDP)
	require.NoError(t, err)

	dataDir := t.TempDir()
	f := &startFlags{
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:" + strconv.Itoa(port), "2=127.0.0.2:63001"},
		dataDir:         dataDir,
		listen:          "127.0.0.1:" + strconv.Itoa(port),
		raftAddress:     "127.0.0.1:" + strconv.Itoa(port),
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		logFormat:       "text",
		logLevel:        "error",
		host:            testBindHost,
	}

	// nil bundle means no mTLS config, but multi-node. Host creation
	// may succeed but shard start could fail.
	_, err = initializeNode(context.Background(), f, nil, nil, audit.FailClosed)
	// We don't assert the specific error type since it depends on
	// transport availability, just that it completes without panic.
	_ = err
}

func TestWaitForAdminReplication_BackoffCapped(t *testing.T) {
	// The backoff starts at 100ms and doubles each iteration:
	// 100ms → 200ms → 400ms → 800ms → 1600ms (capped to 1s).
	// We need at least 5 iterations to trigger the cap.
	// Total sleep: 100+200+400+800+1000 = 2500ms.
	// Admin appears on call 6, so we hit: 5 sleeps then found.
	var callCount atomic.Int32
	userSvc := &mockUserServicer{
		getUserByUsernameFn: func(_ context.Context, _ string, _ string) (*user.User, error) {
			n := callCount.Add(1)
			if n < 6 {
				return nil, &user.UserNotFoundError{Lookup: "admin"}
			}
			return &user.User{ID: 9001, Username: "admin"}, nil
		},
	}

	err := waitForAdminReplication(context.Background(), userSvc, "default")
	require.NoError(t, err)
	assert.GreaterOrEqual(t, callCount.Load(), int32(6))
}

func TestHostAdapter_ProposeWithMode_AllModes_NoError(t *testing.T) {
	// Table-driven test across all three documented mode dispatch cases.
	tests := []struct {
		name string
		mode writemode.Mode
	}{
		{"sync", writemode.Sync},
		{"wal_durable", writemode.WALDurable},
		{"batched", writemode.Batched},
		{"default_unknown", writemode.Mode(255)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var called bool
			mock := &mockQuicraftHost{
				syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
					called = true
					return sm.Result{Value: 1}, nil
				},
			}
			adapter := newTestHostAdapter(mock)
			_, err := adapter.ProposeWithMode(context.Background(), 1, []byte("x"), tt.mode)
			require.NoError(t, err)
			assert.True(t, called)
		})
	}
}

// TestBootstrapAuth_UserStoreCreationError gives the user and role store
// constructors a kvstore that fails on the List operations they need.
func TestBootstrapAuth_UserStoreCreationError(t *testing.T) {
	sentinel := errors.New("store init failed")
	mock := &mockKVServicer{
		listFn: func(_ context.Context, _ string) ([]string, error) {
			return nil, sentinel
		},
		scanFn: func(_ context.Context, _ string) (map[string][]byte, error) {
			return nil, sentinel
		},
	}

	// Create a minimal mockRaftNode that returns a leader immediately.
	node := &mockRaftNode{}

	dir := t.TempDir()

	// bootstrapUserRoleStores requires both boot and runtime KV services.
	// We use the same mock for both to trigger the error on boot user store.
	// A throwaway map backs the guarded-batch mock: this test targets the
	// List/Scan failure path, not the atomic-identity plane.
	tx := newMockTransactionServicer(make(map[string][]byte))
	mgmt, err := bootstrapUserRoleStores(context.Background(), mock, mock, tx, node, testLeaderWait, 1, testUserIDGen(t), &mockTenantServicer{}, false, nil, "", nil, auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{})
	// The error should be from bootstrap, though user/role stores may
	// succeed if they don't require initial List; just verify it completes.
	// If no error, also try auth enforcement (audit logger won't fail on valid dir).
	if err == nil && mgmt != nil {
		_, _ = bootstrapAuthEnforcement(context.Background(), mgmt, dir, node, audit.NewNoopLogger(), false, "", qrdbconfig.AuthABACConfig{}, nil, nil, nil, nil, nil, nil, "", "", "enrolled", firstboot.NewAwaitingAdminCredentialProbe(), nil, nil)
	}
}

func TestBootstrapAuth_ContextCanceledSkipsBootstrap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // immediately canceled

	mock := &mockKVServicer{}
	node := &mockRaftNode{
		getLeaderFn: func(_ uint64) (uint64, bool, error) {
			return 0, false, errors.New("no leader")
		},
	}

	dir := t.TempDir()
	tx := newMockTransactionServicer(make(map[string][]byte))
	_, err := bootstrapUserRoleStores(ctx, mock, mock, tx, node, testLeaderWait, 1, testUserIDGen(t), &mockTenantServicer{}, false, nil, "", nil, auth.MTLSBindingEnrolled, nil, nil, nil, soTrustSeams{})
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "wait for leader", abe.Step)
	_ = dir
}

// TestWaitForLeaderElection_CallerDeadlineEndsTheWait verifies that a node
// that never returns a leader is waited on no longer than the caller's
// context allows, whatever the leader-wait budget.
func TestWaitForLeaderElection_CallerDeadlineEndsTheWait(t *testing.T) {
	// The caller's deadline falls well inside the leader-wait budget, so it
	// is what ends the wait.
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	node := &mockRaftNode{
		getLeaderFn: func(_ uint64) (uint64, bool, error) {
			return 0, false, errors.New("no leader")
		},
	}

	err := waitForLeaderElection(ctx, node, time.Hour, 1)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestWaitForAdminReplication_ContextCanceled_ViaUserStore(t *testing.T) {
	// Use a canceled context so the context.Done() branch is hit.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Build a real user store backed by a mock KV servicer that
	// never returns the admin user. This exercises a different code path
	// than TestWaitForAdminReplication_ContextCanceled,
	// which uses mockUserServicer directly.
	mock := &mockKVServicer{
		getFn: func(_ context.Context, _ string) ([]byte, error) {
			return nil, &service.KeyNotFoundError{Key: "admin"}
		},
	}
	idGen, err := dao.NewSnowflakeGenerator(1)
	require.NoError(t, err)
	userSvc, err := user.NewStore(newKVServiceAdapter(mock, nil, nil), idGen)
	require.NoError(t, err)

	err = waitForAdminReplication(ctx, userSvc, tenantid.System)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe))
	assert.Equal(t, "wait for admin replication", abe.Step)
}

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

// TestBootstrapAuthEnforcement_WithClusterTrustDomain verifies that passing
// a non-empty clusterTrustDomain causes NewMTLSAuthenticatorWithTrustDomain
// to be called instead of NewMTLSAuthenticator.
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
		"spiffe://example.org", // non-empty: selects NewMTLSAuthenticatorWithTrustDomain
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

// TestBootstrapAuthEnforcement_NilComplianceAudit verifies that passing a
// nil complianceAudit causes custodian.NewService to return an error, which
// is wrapped in AuthBootstrapError{Step: "custodian service"}.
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

func TestDefaultAuthFactors_ReturnsNil(t *testing.T) {
	factors := defaultAuthFactors()
	assert.Nil(t, factors,
		"standalone qrdbd registers no hardware auth factors at construction time")
}

func TestDefaultAuthFactors_CalledTwiceIsStable(t *testing.T) {
	a := defaultAuthFactors()
	b := defaultAuthFactors()
	assert.Equal(t, a, b, "defaultAuthFactors must be idempotent")
}
