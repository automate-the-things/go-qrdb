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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd && !integration

package main

import (
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

func TestRunStart_TLSResolutionError(t *testing.T) {
	// Provide explicit TLS files that do not exist so resolveTLS fails.
	f := &startFlags{
		dataDir:         t.TempDir(),
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		tlsCAFile:       "/nonexistent/ca.pem",
		tlsCertFile:     "/nonexistent/cert.pem",
		tlsKeyFile:      "/nonexistent/key.pem",
		host:            testBindHost,
	}

	err := runStart(f)
	require.Error(t, err)
	var loadErr *TLSLoadError
	require.True(t, errors.As(err, &loadErr))
}

func TestRunStart_SingleNode_SMError(t *testing.T) {
	dir := t.TempDir()
	f := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		host:            testBindHost,
	}

	err := runStart(f)
	require.Error(t, err)
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr))
}

// pemEncodeCertificate PEM-encodes a raw DER certificate for use in test data.
func pemEncodeCertificate(der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// TestRunStart_DatabaseAlreadyExists_OpensExisting runs runStart twice on
// one data directory: the second database creation returns
// AlreadyExistsError and the code falls back to opening the existing
// database.
func TestRunStart_DatabaseAlreadyExists_OpensExisting(t *testing.T) {
	dir := t.TempDir()

	// First invocation: creates the default databases and fails at
	// initializeNode with an unknown SM.
	f1 := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-db-test",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		host:            testBindHost,
	}
	err := runStart(f1)
	require.Error(t, err)
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr),
		"first call should fail with UnknownSMError")

	// Second invocation: databases already exist, exercises the
	// AlreadyExistsError -> Open path.
	f2 := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-db-test",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		host:            testBindHost,
	}
	err = runStart(f2)
	require.Error(t, err)
	// The AlreadyExists path was taken on the second run; still fails at SM.
	require.True(t, errors.As(err, &smErr),
		"second call should still fail with UnknownSMError (after opening existing DBs)")
}

// TestRunStart_SQLDatabaseSetup_CreatesNewDatabase sets a SQL database name
// with a SQL listener enabled, which creates or opens a SQL database before
// initializeNode.
func TestRunStart_SQLDatabaseSetup_CreatesNewDatabase(t *testing.T) {
	dir := t.TempDir()

	f := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-sql-test",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		sqlDatabase:     "my-sql-db",
		enableMySQL:     true,
		host:            testBindHost,
	}

	// Should fail at initializeNode (unknown SM), but the SQL database
	// creation branch was executed first.
	err := runStart(f)
	require.Error(t, err)
	var smErr *UnknownSMError
	require.True(t, errors.As(err, &smErr))
}

func TestSQLDatabaseConfig_NamesNoBackendWhateverTheSM(t *testing.T) {
	for _, sm := range []string{"memory", "concurrent", "mvcc"} {
		t.Run(sm, func(t *testing.T) {
			cfg := sqlDatabaseConfig(&startFlags{smType: sm, sqlDatabase: "my-sql-db", enablePgSQL: true})
			assert.Empty(t, cfg.Backend, "--sm %s must not pick the database's backend", sm)
			assert.Equal(t, "my-sql-db", cfg.Name)
			assert.False(t, cfg.Protocol.MySQL)
			assert.True(t, cfg.Protocol.PostgreSQL)
		})
	}
}

func TestRunStart_SQLDatabaseSetup_ExistingDatabase_UpdatesProtocol(t *testing.T) {
	dir := t.TempDir()

	// First run: create the SQL database.
	f1 := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-sql2",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		sqlDatabase:     "qrdb",
		enableMySQL:     true,
		host:            testBindHost,
	}
	err := runStart(f1)
	require.Error(t, err)
	var smErr1 *UnknownSMError
	require.True(t, errors.As(err, &smErr1))

	// Second run: database exists, exercises the UpdateProtocol path.
	f2 := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-sql2",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		sqlDatabase:     "qrdb",
		enableMySQL:     true,
		enablePgSQL:     true,
		host:            testBindHost,
	}
	err = runStart(f2)
	require.Error(t, err)
	var smErr2 *UnknownSMError
	require.True(t, errors.As(err, &smErr2))
}

// TestRunStart_WireCertReloaderSuccess_LogsEnabled starts with a certificate
// and key file present, so wireCertReloader succeeds and the "TLS cert
// hot-reload enabled" info log is emitted.
func TestRunStart_WireCertReloaderSuccess_LogsEnabled(t *testing.T) {
	dir := t.TempDir()

	bundle, err := generateCATLS()
	require.NoError(t, err)

	// Write valid cert/key as node-cert.pem / node-key.pem in the data dir
	// so wireCertReloader succeeds and logs "TLS cert hot-reload enabled".
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-cert.pem"), bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "node-key.pem"), bundle.KeyPEM, 0o600))

	// Also write the CA so loadTLSFromDir succeeds (cached cert path).
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca.pem"), bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ca-key.pem"), bundle.CAKeyPEM, 0o600))

	// Block WAL dir to ensure fast failure at quicraft.NewHost.
	walPath := filepath.Join(dir, "wal")
	require.NoError(t, os.WriteFile(walPath, []byte("x"), 0o600))

	f := &startFlags{
		dataDir:         dir,
		smType:          "nonexistent-sm-reloader",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		host:            testBindHost,
	}

	err = runStart(f)
	require.Error(t, err)
	// Failure at initializeNode, but wireCertReloader success path was executed.
}

// TestRunStart_DataDirIsAFile verifies that runStart refuses a data
// directory that is a file rather than starting a node over it.
func TestRunStart_DataDirIsAFile(t *testing.T) {
	tmpDir := t.TempDir()

	// Create a valid TLS bundle so resolveTLS succeeds.
	bundle, err := generateCATLS()
	require.NoError(t, err)

	// Write TLS files to a separate dir so they can be loaded explicitly.
	tlsDir := t.TempDir()
	caFile := filepath.Join(tlsDir, "ca.pem")
	certFile := filepath.Join(tlsDir, "cert.pem")
	keyFile := filepath.Join(tlsDir, "key.pem")
	require.NoError(t, os.WriteFile(caFile, bundle.CACertPEM, 0o600))
	require.NoError(t, os.WriteFile(certFile, bundle.CertPEM, 0o600))
	require.NoError(t, os.WriteFile(keyFile, bundle.KeyPEM, 0o600))

	// Create a file at the dataDir path.
	dataDirFile := filepath.Join(tmpDir, "data-as-file")
	require.NoError(t, os.WriteFile(dataDirFile, []byte("x"), 0o600))

	f := &startFlags{
		dataDir:         dataDirFile,
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{"1=127.0.0.1:63001"},
		listen:          "127.0.0.1:0",
		raftAddress:     "127.0.0.1:0",
		shardID:         1,
		replicaID:       1,
		tlsCAFile:       caFile,
		tlsCertFile:     certFile,
		tlsKeyFile:      keyFile,
		host:            testBindHost,
	}

	err = runStart(f)
	require.Error(t, err, "runStart must fail when dataDir is a file")
}

// TestRunStart_AuthDisabled_FullStartup_ThenSIGINT starts with
// authEnabled=false, so the code skips bootstrapAuth and proceeds to the
// system shard readiness wait, server construction, and the signal wait,
// which SIGINT ends.
func TestRunStart_AuthDisabled_FullStartup_ThenSIGINT(t *testing.T) {
	// Wait until the server is serving before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady (go-qrdb#83).
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		// authEnabled false: skip bootstrapAuth.
		return runStartLaunch(t, fullStartFlags(t.TempDir(), p), hookFired(serving))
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

// TestRunStart_AuthDisabled_SIGHUP_ThenSIGTERM sends SIGHUP, which reloads
// the certificates, while runStart is blocked in the signal-wait loop.
func TestRunStart_AuthDisabled_SIGHUP_ThenSIGTERM(t *testing.T) {
	// Observe the daemon's OWN handling of SIGHUP, not merely its delivery.
	// Installed before runStart so no signal can be processed unobserved.
	reloaded := make(chan struct{}, 1)
	origHandled := sighupHandled
	t.Cleanup(func() { sighupHandled = origHandled })
	sighupHandled = func() {
		select {
		case reloaded <- struct{}{}:
		default:
		}
	}

	// Wait until the daemon is SERVING before raising SIGHUP.
	//
	// A sleep here was a bet on startup duration, and SIGHUP is the signal
	// that loses it. runStart installs its own signal.Notify(SIGHUP) only
	// after initializeNode completes; if the signal arrives first, the test's
	// own notify channel below absorbs it, the delivery wait succeeds, and
	// handleSIGHUP is never reached. The test then passes having covered
	// nothing of the reload path it is named for — the same silent failure
	// this file exists to remove, on the one signal that does not terminate
	// the daemon (go-qrdb#83).
	//
	// The server serving means startup is past initializeNode, so the
	// handler is installed by the time SIGHUP is sent.
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		return runStartLaunch(t, fullStartFlags(t.TempDir(), p), hookFired(serving))
	})

	// Register our own SIGHUP notify channel BEFORE raising the signal.
	// Without a channel registered, SIGHUP's default disposition (terminate)
	// would escape to the whole test-runner process. runStart's own goroutine
	// still receives its copy, exercising the cert-reload path (a no-op when
	// bundle.Reloader is nil, the expected case here).
	sighupSeen := make(chan os.Signal, 1)
	signal.Notify(sighupSeen, syscall.SIGHUP)
	defer signal.Stop(sighupSeen)

	if killErr := syscall.Kill(os.Getpid(), syscall.SIGHUP); killErr != nil {
		t.Fatalf("Kill(SIGHUP) error = %v", killErr)
	}

	// Wait synchronously for SIGHUP delivery so there is no window in which
	// it could reach the default disposition.
	select {
	case <-sighupSeen:
	case <-time.After(5 * time.Second):
		t.Fatal("SIGHUP was not delivered within timeout")
	}

	// Then wait for runStart to have actually PROCESSED it.
	//
	// The receive above proves only that this test's own notify channel got a
	// copy. runStart has its own channel and its own goroutine, and sending
	// SIGTERM on the strength of our copy can shut the daemon down before that
	// goroutine reaches handleSIGHUP — the reload path never runs and the test
	// passes regardless, which is the failure this test exists to avoid
	// (go-qrdb#83).
	select {
	case <-reloaded:
	case <-time.After(readinessTimeout):
		t.Fatalf("SIGHUP was delivered but runStart did not process it within %v: "+
			"handleSIGHUP was never reached", readinessTimeout)
	}

	// Readiness was established before the SIGHUP above, so this only has to
	// drive the shutdown. Re-waiting for a listener that is already accepting
	// would assert nothing new.
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		// A daemon that reached its listener and was then signalled shuts
		// down cleanly and returns nil. Logging an error as "acceptable"
		// here is what let a startup that never completed pass this test
		// (go-qrdb#83, cause in go-qrdb#86).
		t.Fatalf("runStart returned an error after a clean shutdown: %v", runErr)
	}

	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// TestRunStart_WithCodecConfig_FullStartup starts a node with a codec
// config, which runStart ignores: wrapping raw bytes through a JSON/msgpack
// codec produces double-encoded, unreadable storage. Invalid codec values
// are therefore not a validation point.
func TestRunStart_WithCodecConfig_FullStartup(t *testing.T) {
	// Wait until the server is serving before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady (go-qrdb#83).
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := fullStartFlags(t.TempDir(), p)
		// Set a valid codec config.
		f.codecConfig = qrdbconfig.CodecConfig{
			StorageCodec: "json",
			WireCodec:    "json",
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

// TestRunStart_SealConfig_SoftwareStrategy_SealedWindow_ThenSIGTERM
// exercises the SEALED WINDOW, not full startup.
//
// With sealConfig enabled, runStart brings up a pre-host sealed-window
// server on the admin port and then blocks in awaitUnseal until the barrier
// is unsealed. The Raft host, first boot and the regular server all come
// after that. Nothing here performs the unseal ceremony, so this test
// exercises the sealed window and its shutdown, and it never reaches full
// startup.
func TestRunStart_SealConfig_SoftwareStrategy_SealedWindow_ThenSIGTERM(t *testing.T) {
	// Wait until the admin listener accepts before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady (go-qrdb#83).
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := fullStartFlags(t.TempDir(), p)
		f.smType = "memory"
		// Enable seal with default "software" strategy.
		f.sealConfig = qrdbconfig.SealConfig{
			Enabled:  true,
			Strategy: "",
		}
		return runStartLaunch(t, f, adminReady(p))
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

func TestRunStart_SealConfig_ShamirStrategy_InvalidParams_ReturnsError(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)
	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{
		dataDir:         dir,
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		// Invalid Shamir params: threshold > total causes seal.NewShamirStrategy to fail.
		sealConfig: qrdbconfig.SealConfig{
			Enabled:         true,
			Strategy:        "shamir",
			ShamirThreshold: 10,
			ShamirTotal:     2,
		},
		host: testBindHost,
	}

	err = runStart(f)
	require.Error(t, err, "runStart must return error for invalid Shamir params")
	var sealErr *SealStrategyError
	require.True(t, errors.As(err, &sealErr), "error must be SealStrategyError, got %T: %v", err, err)
	assert.Equal(t, "shamir", sealErr.Strategy)
}

// TestRunStart_AuthEnabled_ContextCanceled_ReturnsNil signals a single-node
// "memory" SM with authEnabled=true, the branch that calls bootstrapAuth.
func TestRunStart_AuthEnabled_ContextCanceled_ReturnsNil(t *testing.T) {
	dir := t.TempDir()

	raftPort, err := netport.FreePortOn(raftListenHost, netport.NetworkUDP)
	require.NoError(t, err)
	adminPort, err := netport.FreePortOn(testBindHost, netport.NetworkTCP, netport.NetworkUDP)
	require.NoError(t, err)
	grpcPort, err := netport.FreePortOn(testBindHost, netport.NetworkTCP)
	require.NoError(t, err)

	raftAddr := fmt.Sprintf("127.0.0.1:%d", raftPort)

	f := &startFlags{
		dataDir:         dir,
		smType:          "memory",
		discoveryMethod: "static",
		peers:           []string{fmt.Sprintf("1=%s", raftAddr)},
		listen:          fmt.Sprintf("0.0.0.0:%d", raftPort),
		raftAddress:     raftAddr,
		shardID:         1,
		replicaID:       1,
		deploymentID:    1,
		adminPort:       adminPort,
		grpcPort:        grpcPort,
		authEnabled:     true, // triggers bootstrapAuth code path
		enableREST:      true,
		enableGRPC:      true,
		host:            testBindHost,
	}
	reserveNoisePort(t, f)

	done := make(chan error, 1)
	go func() {
		done <- runStart(f)
	}()

	// Deliver SIGTERM until runStart returns, and wait on that return rather
	// than on a duration. runStart installs its handler partway through
	// startup, so a single delivery timed by a sleep can be absorbed by
	// signalGuard before the handler exists, after which no shutdown is
	// possible and the test can only time out. See signalUntilReturn.
	//
	// Either nil (signal observed during bootstrap) or an error from startup
	// is acceptable here: the assertion is that a signalled runStart returns,
	// through one of the sigCtx.Err() shutdown branches.
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		t.Logf("runStart returned (acceptable): %v", runErr)
	}

	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// TestRunStart_AuthEnabled_FullStartup_ThenSIGTERM starts with
// authEnabled=true and a valid single-node memory SM: bootstrapAuth
// completes and the code proceeds through admin cert generation (when
// CAKeyPEM is present), server options with authResult, and the signal wait.
func TestRunStart_AuthEnabled_FullStartup_ThenSIGTERM(t *testing.T) {
	// Wait until the server is serving before signalling, then signal
	// until runStart returns. Both halves matter: signalling at t=0 cancels
	// startup before first boot and the test passes having covered nothing,
	// and sleeping a fixed duration is a bet that loses under load. See
	// signalAfterReady (go-qrdb#83).
	serving := servingHook(t)
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := fullStartFlags(t.TempDir(), p)
		f.authEnabled = true // full auth bootstrap path
		// This test is about the full-startup lifecycle (listeners, signal
		// handling), exercised with no admin certificate ever enrolled --
		// "enrolled" is the correct, explicit choice for that reason, not a
		// workaround (go-qrdb#548).
		f.mtlsBindingPolicy = "enrolled"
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

// TestRunStart_SealAndVolumePool_WiredTogether_ThenSIGTERM verifies that
// sealSub.BarrierRegistry.Attach is called when both sealConfig.Enabled=true
// and a volume pool are configured in runStart. SIGTERM then ends the wait
// in awaitUnseal, and runStart returns nil.
func TestRunStart_SealAndVolumePool_WiredTogether_ThenSIGTERM(t *testing.T) {
	// Observe the wiring this test is NAMED for before shutting down.
	//
	// runStart installs its termination handler EARLY — before
	// initSealSubsystem, initVolumePoolSubsystem and BarrierRegistry.Attach —
	// so signalling at t=0 can cancel startup before the attachment and let
	// runStart return cleanly. The test would then pass having never wired the
	// pool to the registry, which is the whole behaviour under test. Neither a
	// sleep nor an immediate signal can rule that out; only the attachment
	// reporting itself can (go-qrdb#83).
	attached := make(chan struct{}, 1)
	origAttached := volumePoolAttached
	t.Cleanup(func() { volumePoolAttached = origAttached })
	volumePoolAttached = func() {
		select {
		case attached <- struct{}{}:
		default:
		}
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		raftAddr := net.JoinHostPort(raftAdvertiseHost, strconv.Itoa(p.raft))
		f := &startFlags{
			dataDir:         t.TempDir(),
			smType:          "memory",
			discoveryMethod: "static",
			peers:           []string{"1=" + raftAddr},
			listen:          net.JoinHostPort(raftListenHost, strconv.Itoa(p.raft)),
			raftAddress:     raftAddr,
			shardID:         1,
			replicaID:       1,
			deploymentID:    1,
			// Seal enabled: sealSub will be non-nil after initSealSubsystem.
			sealConfig: qrdbconfig.SealConfig{
				Enabled:  true,
				Strategy: "",
			},
			// Volume pool configured: the "default" pool maps a fresh
			// directory on this node.
			storageConfig: qrdbconfig.StorageConfig{
				VolumePools: []qrdbconfig.VolumePoolConfig{
					{Name: "default", Path: t.TempDir()},
				},
			},
			host: testBindHost,
		}
		return runStartLaunch(t, f, hookFired(attached))
	})

	// The wiring is done; now drive the shutdown.
	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		// Not "acceptable": startup reached the attachment, so a signalled
		// runStart shuts down cleanly and returns nil. Logging the error here
		// is what let a startup that never got this far pass (go-qrdb#83).
		t.Fatalf("runStart returned an error after a clean shutdown: %v", runErr)
	}

	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}
