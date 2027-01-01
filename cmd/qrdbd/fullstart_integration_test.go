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

//go:build integration

package main

import (
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// ---------------------------------------------------------------------------
// runStart integration tests: full daemon lifecycle driven by OS signals.
//
// These tests call syscall.Kill(os.Getpid(), ...) to signal the test process
// itself, which is only safe in a dedicated integration run (not mixed with
// the unit suite where the signal can race the test binary's default handler).
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// runStart: first node of multi-node cluster (bootstrapServers path)
//
// Exercises resolveTLS Path 5 (startBootstrapServers) and the corresponding
// bootServers.Stop() at line 1388-1390 of runStart.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// runStart: full startup WITH volume pool configured (exercises lines 890-903,
// 1398-1407 of runStart — volumePool != nil path during shutdown)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// runStart: SIGHUP goroutine body (lines 967-969)
// Sends SIGHUP then SIGTERM to exercise the cert-reload handler goroutine.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// runStart: srv.Start() failure when admin port is in use (line 1338-1341)
//
// Exercises the `srv.Start()` error return by pre-binding the admin port
// before runStart tries to bind it.
// ---------------------------------------------------------------------------

func TestRunStart_ServerStartFails_PortInUse(t *testing.T) {
	adminPort := occupiedTCP(t)
	requireAdminBindFails(t, adminPort, func(p daemonPorts) *startFlags {
		f := fullStartFlags(t.TempDir(), p)
		f.smType = "memory"
		f.adminPort = adminPort // port is already in use
		reserveNoisePort(t, f)
		return f
	})
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// ---------------------------------------------------------------------------
// runStart: pebble SM type factory closure body (lines 931-935)
//
// Exercises the pebble SM closure by running a full single-node startup
// with smType="pebble" and sending SIGTERM after shard start.
// ---------------------------------------------------------------------------

func TestRunStart_SealEnabled_SoftwareStrategy_ThenSIGTERM(t *testing.T) {
	// The seal subsystem boots, the sealed-window listener comes up, then
	// once the barrier is unsealed (or shut down) the daemon proceeds.
	// startDaemon returns once the sealed window completes a TLS handshake
	// against this test's own CA: a TCP connection is accepted before the
	// server behind it exists, and by any process that holds the port.
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		dir := t.TempDir()
		bundle := writeTLSFixtures(t, dir)
		// The pool's directory must exist: a pool that cannot open ends the
		// start before the sealed window.
		poolDir := filepath.Join(dir, "vol1")
		require.NoError(t, os.Mkdir(poolDir, 0o700))

		f := fullStartFlags(dir, p)
		f.smType = "memory"
		f.sealConfig = qrdbconfig.SealConfig{
			Enabled:  true,
			Strategy: "", // default: passphrase/software
		}
		// Include a volume pool so the sealSub+volumePool interaction path
		// is exercised during sealed-window boot.
		f.storageConfig = qrdbconfig.StorageConfig{
			VolumePools: []qrdbconfig.VolumePoolConfig{
				{Name: "default", Path: poolDir},
			},
		}
		return runStartLaunch(t, f, sealedWindowServing(caPool(t, bundle), p.admin))
	})

	// The daemon now waits for the unseal, so SIGTERM makes awaitUnseal return
	// errAwaitUnsealCanceled (clean exit).
	require.NoError(t, signalUntilReturn(t, done, syscall.SIGTERM),
		"a daemon signalled in the sealed window exits cleanly")
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}

// TestRunStart_StandaloneMode_ServesCoordinationFamilies boots the daemon in
// mode "standalone" (no raft, memory backend) and verifies over REST: health
// serves, KV put/get round-trips, capabilities report mode standalone with
// MVCC, watch and lease served (go-qrdb#582), and an MVCC range is served
// rather than refused.
func TestRunStart_StandaloneMode_ServesCoordinationFamilies(t *testing.T) {
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test client against a self-signed test daemon
		},
	}

	// Wait for the admin listener to report healthy.
	var base string
	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		f := &startFlags{
			mode:        "standalone",
			dataDir:     t.TempDir(),
			adminPort:   p.admin,
			authEnabled: false,
			enableREST:  true,
			// storage.backend picks the node store; databases[] never does.
			storageConfig: qrdbconfig.StorageConfig{Backend: "memory"},
			databases: []qrdbconfig.DatabaseConfig{
				{Name: "default", Backend: "memory"},
			},
			host: testBindHost,
		}
		base = fmt.Sprintf("https://%s", net.JoinHostPort(testBindHost, strconv.Itoa(p.admin)))
		return runStartLaunch(t, f, func() bool {
			resp, herr := client.Get(base + "/health")
			if herr != nil {
				return false
			}
			defer func() { _ = resp.Body.Close() }()
			return resp.StatusCode == http.StatusOK
		})
	})

	// Standard KV round-trip (raw-body PUT /kv/{key}).
	putReq, err := http.NewRequest(http.MethodPut, base+"/kv/standalone-smoke", strings.NewReader("v1"))
	require.NoError(t, err)
	putResp, err := client.Do(putReq)
	require.NoError(t, err)
	_ = putResp.Body.Close()
	require.Less(t, putResp.StatusCode, 300, "KV put must succeed in standalone")

	getResp, err := client.Get(base + "/kv/standalone-smoke")
	require.NoError(t, err)
	_ = getResp.Body.Close()
	require.Equal(t, 200, getResp.StatusCode, "KV get must succeed in standalone")

	// Capabilities report the standalone truth.
	capResp, err := client.Get(base + "/capabilities")
	require.NoError(t, err)
	capBytes, _ := io.ReadAll(capResp.Body)
	_ = capResp.Body.Close()
	require.Equal(t, 200, capResp.StatusCode)
	var caps struct {
		Mode  string `json:"mode"`
		MVCC  bool   `json:"mvcc"`
		Watch bool   `json:"watch"`
		Lease bool   `json:"lease"`
		KV    bool   `json:"kv"`
	}
	require.NoError(t, json.Unmarshal(capBytes, &caps))
	require.Equal(t, "standalone", caps.Mode)
	require.True(t, caps.MVCC)
	require.True(t, caps.Watch)
	require.True(t, caps.Lease)
	require.True(t, caps.KV)

	// The MVCC family is served, as in raft mode.
	rangeResp, err := client.Get(base + "/kv/range?start=a")
	require.NoError(t, err)
	rangeBytes, _ := io.ReadAll(rangeResp.Body)
	_ = rangeResp.Body.Close()
	require.Equal(t, 200, rangeResp.StatusCode, "mvcc range must be served in standalone: %s", rangeBytes)

	if runErr := signalUntilReturn(t, done, syscall.SIGTERM); runErr != nil {
		t.Logf("runStart returned (acceptable): %v", runErr)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)
}
