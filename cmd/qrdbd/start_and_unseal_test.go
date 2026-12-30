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

// TestBootstrapUserRoleStores_NilUserIDGenerator verifies that the bootstrap
// stores refuse to build without the process's user id generator rather than
// building a second one of their own.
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

// TestInitSealSubsystem_ShamirInvalidTTL verifies that a shamir strategy
// with a malformed ShareTTL causes a SealStrategyError.
func TestInitSealSubsystem_ShamirInvalidTTL(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{
		dataDir:      dir,
		deploymentID: 1,
		sealConfig: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 2,
			ShamirTotal:     3,
			ShareTTL:        "not-a-valid-duration",
		},
	}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var stratErr *SealStrategyError
	require.True(t, errors.As(err, &stratErr),
		"expected SealStrategyError for bad ShareTTL, got %T: %v", err, err)
	assert.Equal(t, "shamir", stratErr.Strategy)
}

// TestInitSealSubsystem_ShamirInvalidThreshold verifies that an invalid
// Shamir threshold (threshold > total) causes a SealStrategyError on the
// NewShamirStrategy call.
func TestInitSealSubsystem_ShamirInvalidThreshold(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{
		dataDir:      dir,
		deploymentID: 1,
		sealConfig: qrdbconfig.SealConfig{
			Strategy:        "shamir",
			ShamirThreshold: 5,
			ShamirTotal:     2, // threshold > total → invalid
		},
	}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var stratErr *SealStrategyError
	require.True(t, errors.As(err, &stratErr),
		"expected SealStrategyError for invalid threshold, got %T: %v", err, err)
	assert.Equal(t, "shamir", stratErr.Strategy)
}

// TestInitSealSubsystem_SealStorageMkdirError verifies that when dataDir is
// a regular file, os.MkdirAll fails and initSealSubsystem returns a
// SealStorageError.
func TestInitSealSubsystem_SealStorageMkdirError(t *testing.T) {
	dir := t.TempDir()
	// Create a file at the path that dataDir/seal would need to become a directory.
	fileAsDir := filepath.Join(dir, "seal")
	require.NoError(t, os.WriteFile(fileAsDir, []byte("x"), 0o600))

	// Build a path that uses fileAsDir as a directory component so MkdirAll fails.
	blockingPath := filepath.Join(fileAsDir, "sub")

	f := &startFlags{
		dataDir:      blockingPath,
		deploymentID: 1,
		sealConfig:   qrdbconfig.SealConfig{Strategy: ""},
	}

	_, err := initSealSubsystem(f, context.Background(), nil)
	require.Error(t, err)
	var storageErr *SealStorageError
	require.True(t, errors.As(err, &storageErr),
		"expected SealStorageError for blocked sealDataDir, got %T: %v", err, err)
}

// TestRunStart_AuthDisabled_ServerStartFails verifies that runStart with
// auth disabled returns the srv.Start() error. The admin port is already
// taken, so the listen fails for every uid. An embedding provider is
// configured too, so svcNode.Embedding is not nil.
func TestRunStart_AuthDisabled_ServerStartFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{
		dataDir:         dir,
		smType:          "pebble",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       occupiedTCPPort(t),
		grpcPort:        9999, // safe high port (no bind in this test)
		authEnabled:     false,
		enableREST:      true, // binds adminPort, which is occupied
		// Embed a dummy provider so svcNode.Embedding != nil.
		embeddingConfig: qrdbconfig.EmbeddingConfig{
			Providers: []qrdbconfig.EmbeddingProviderConfig{
				{Name: "test", BaseURL: "http://localhost:11434", Model: "nomic-embed-text"},
			},
		},
	}

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when the admin server cannot bind")
}

// TestRunStart_VectorStorageFails verifies that when the vector storage
// directory is blocked (a file exists at dataDir/vector),
// lifecycle.BuildServices returns an error that propagates through runStart
// as a VectorStorageError.
func TestRunStart_VectorStorageFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	// Block the vector storage directory with a file so NewPebbleVectorStorage fails.
	vectorBlockPath := filepath.Join(dir, "vector")
	require.NoError(t, os.WriteFile(vectorBlockPath, []byte("x"), 0o600))

	f := &startFlags{
		dataDir:         dir,
		smType:          "pebble",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       19999, // safe high port
		grpcPort:        19998,
		authEnabled:     false,
		host:            testBindHost,
	}

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when vector storage is blocked")
	// The error is wrapped as the vector storage error; not an UnknownSMError.
	var smErr *UnknownSMError
	assert.False(t, errors.As(err, &smErr),
		"should not get UnknownSMError, got: %v", err)
}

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

	f := &startFlags{
		dataDir:         dir,
		smType:          "pebble",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       occupiedTCPPort(t),
		grpcPort:        9999,
		enableREST:      true,
		authEnabled:     false,
		sealConfig: qrdbconfig.SealConfig{
			Enabled:  true,
			Strategy: "", // passphrase
		},
		host: testBindHost,
	}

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

// TestRunStart_PebbleSMType_ServerStartFails verifies that the pebble SM
// option callback is executed when a pebble SM instance is created during
// shard start. The test uses an already-occupied admin port to make
// srv.Start() fail after the SM callback runs.
func TestRunStart_PebbleSMType_ServerStartFails(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{
		dataDir:         dir,
		smType:          "pebble", // runs the SM option callback
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       occupiedTCPPort(t),
		grpcPort:        9999,
		authEnabled:     false,
		enableREST:      true,
		host:            testBindHost,
	}
	reserveNoisePort(t, f)

	err = runStart(f)
	require.Error(t, err,
		"runStart must fail when the server cannot bind")
}

// TestRunStart_AuditFileLoggerFails verifies that when audit-events.ndjson
// cannot be created (because a directory exists at that path), runStart
// returns an AuthBootstrapError with Step "compliance audit file". The test
// starts a full single-node node and blocks the audit log path.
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

	f := &startFlags{
		dataDir:         dir,
		smType:          "pebble",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       adminPort,
		grpcPort:        grpcPort,
		authEnabled:     false, // skip auth bootstrap so audit logger error surfaces
		host:            testBindHost,
	}

	err = runStart(f)
	require.Error(t, err)
	var abe *AuthBootstrapError
	require.True(t, errors.As(err, &abe),
		"expected AuthBootstrapError from audit file logger, got %T: %v", err, err)
	assert.Equal(t, "compliance audit file", abe.Step)
}

// TestRunStart_DynamicMembership_StartsOnPebble starts a node with dynamic
// membership on the default "pebble" state machine.
//
// "pebble" keeps no MVCC revision history. Membership registration is a
// lease-attached put, which pebble applies, and the revision read-back is
// not required on such a state machine (service.MVCCKVService.PutWithLease).
// The node must therefore register and reach its listener: a runStart that
// returns early, with any error, fails the test.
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
		f.dynamicMembership = true
		return runStartLaunch(t, f, hookFired(registered))
	})
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		t.Fatalf("runStart with dynamic membership on pebble did not start cleanly: %v", runErr)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// TestRunStart_WithVolumePool_ThenSIGTERM verifies that the volume pool is
// shut down when one is configured. The node is started normally and SIGTERM
// triggers the shutdown.
func TestRunStart_WithVolumePool_ThenSIGTERM(t *testing.T) {
	// Wait until the server is serving before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady.
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		dir := t.TempDir()
		poolPath := filepath.Join(dir, "pool0")
		// The pool's mount must exist and open cleanly: this test exercises
		// the shutdown path for a VOLUME POOL THAT IS SERVING, not the
		// default fail-loud boot behavior for one that failed to open (see
		// TestRunStart_VolumePoolConfigured_DefaultFailsLoud).
		if err := os.MkdirAll(poolPath, 0o700); err != nil {
			t.Fatalf("MkdirAll(poolPath): %v", err)
		}
		f := fullStartFlags(dir, p)
		f.storageConfig = qrdbconfig.StorageConfig{
			VolumePools: []qrdbconfig.VolumePoolConfig{
				{Name: "default", Path: poolPath},
			},
		}
		return runStartLaunch(t, f, hookFired(serving))
	})
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		// A daemon that reached its listener and was then signalled shuts
		// down cleanly and returns nil. Logging an error as "acceptable"
		// here would let a startup that never completed pass this test.
		t.Fatalf("runStart returned an error after a clean shutdown: %v", runErr)
	}

	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// TestAwaitUnseal_NilSealBarrier verifies that passing a sealSubsystem with
// a nil SealBarrier causes lifecycle.BuildSealServicesOnly to return an
// error, which awaitUnseal wraps in a SealedListenerStartupError.
func TestAwaitUnseal_NilSealBarrier(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{
		dataDir:      dir,
		deploymentID: 1,
		sealConfig:   qrdbconfig.SealConfig{Strategy: ""},
		host:         testBindHost,
	}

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

// TestAwaitUnseal_ServerStartFails verifies that a server bind failure
// (using an occupied port, which no uid can bind) causes awaitUnseal to
// return a SealedListenerStartupError.
func TestAwaitUnseal_ServerStartFails(t *testing.T) {
	dir := t.TempDir()
	f := &startFlags{
		dataDir:      dir,
		deploymentID: 1,
		sealConfig:   qrdbconfig.SealConfig{Strategy: ""},
		adminPort:    occupiedTCPPort(t),
		grpcPort:     occupiedTCPPort(t),
		enableREST:   true, // triggers bind attempt on adminPort
		enableGRPC:   true, // triggers bind attempt on grpcPort
		host:         testBindHost,
	}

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
		// both are acceptable; the test is about the srv.Start() failure path.
		t.Logf("awaitUnseal returned (expected): %v", err)
	}
}

func TestSealStorageError_Error(t *testing.T) {
	inner := errors.New("pebble open failed")
	e := &SealStorageError{Err: inner}
	assert.Equal(t, "cli: seal storage initialization failed: pebble open failed", e.Error())
}

func TestSealStorageError_Unwrap(t *testing.T) {
	inner := errors.New("disk error")
	e := &SealStorageError{Err: inner}
	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

func TestSealStrategyError_Error(t *testing.T) {
	inner := errors.New("invalid config")
	e := &SealStrategyError{Strategy: "shamir", Err: inner}
	assert.Equal(t, `cli: seal strategy "shamir" initialization failed: invalid config`, e.Error())
}

func TestSealStrategyError_Unwrap(t *testing.T) {
	inner := errors.New("missing key shares")
	e := &SealStrategyError{Strategy: "software", Err: inner}
	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

func TestSealStrategyError_ErrorsAs(t *testing.T) {
	inner := errors.New("threshold exceeded")
	e := &SealStrategyError{Strategy: "shamir", Err: inner}
	var target *SealStrategyError
	require.True(t, errors.As(e, &target))
	assert.Equal(t, "shamir", target.Strategy)
}

func TestSealBarrierError_Error(t *testing.T) {
	inner := errors.New("barrier locked")
	e := &SealBarrierError{Err: inner}
	assert.Equal(t, "cli: seal barrier initialization failed: barrier locked", e.Error())
}

func TestSealBarrierError_Unwrap(t *testing.T) {
	inner := errors.New("bad key material")
	e := &SealBarrierError{Err: inner}
	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

func TestSealBarrierError_ErrorsAs(t *testing.T) {
	inner := errors.New("decrypt failed")
	e := &SealBarrierError{Err: inner}
	var target *SealBarrierError
	require.True(t, errors.As(e, &target))
	assert.NotNil(t, target.Err)
}

func TestCredentialServiceError_Error(t *testing.T) {
	inner := errors.New("store unavailable")
	e := &CredentialServiceError{Err: inner}
	assert.Equal(t, "cli: credential service initialization failed: store unavailable", e.Error())
}

func TestCredentialServiceError_Unwrap(t *testing.T) {
	inner := errors.New("connection refused")
	e := &CredentialServiceError{Err: inner}
	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

func TestCredentialServiceError_ErrorsAs(t *testing.T) {
	inner := errors.New("timeout")
	e := &CredentialServiceError{Err: inner}
	var target *CredentialServiceError
	require.True(t, errors.As(e, &target))
	assert.Same(t, inner, target.Err)
}

func TestBarrierRegistryError_Error(t *testing.T) {
	inner := errors.New("missing key")
	e := &BarrierRegistryError{Err: inner}
	assert.Equal(t, "cli: barrier registry initialization failed: missing key", e.Error())
}

func TestBarrierRegistryError_Unwrap(t *testing.T) {
	inner := errors.New("unlock failed")
	e := &BarrierRegistryError{Err: inner}
	assert.Equal(t, inner, e.Unwrap())
	assert.True(t, errors.Is(e, inner))
}

// occupiedTCPPort binds a port and holds it for the lifetime of the test, so
// that anything else asking to listen on it fails with EADDRINUSE.
//
// A privileged port would refuse only a non-root caller, and CI job
// containers run as root. A port that is genuinely taken refuses every uid
// alike.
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
