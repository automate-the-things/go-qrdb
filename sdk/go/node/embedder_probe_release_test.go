// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build !integration

package node

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// switchableCallerProbe is an embedder's own sealed-window probe whose
// answer the test flips.
type switchableCallerProbe struct{ sealed atomic.Bool }

func (p *switchableCallerProbe) IsSealed() bool { return p.sealed.Load() }

// restDataNode boots a real seal-disabled standalone node serving REST, with
// the given extra server options, and returns it with a client for it.
func restDataNode(t *testing.T, extra ...server.ServerOption) (*Node, *http.Client) {
	t.Helper()
	tlsCfg, pool := preboundServerTLS(t)
	restLn, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	cfg := sealedStandaloneConfig(t, t.TempDir())
	cfg.Seal.Enabled = false
	cfg.Seal.Strategy = "none"
	cfg.Server.Host = "127.0.0.1"
	cfg.Protocols.REST = true
	cfg.Auth = qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)}
	opts := append([]server.ServerOption{server.WithTLS(tlsCfg), server.WithRESTListener(restLn)}, extra...)
	n, err := NewStandaloneNode(context.Background(), cfg, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}},
	}
	t.Cleanup(client.CloseIdleConnections)
	return n, client
}

// restGet issues a REST data-plane read and returns its status and body.
func restGet(t *testing.T, n *Node, client *http.Client) (int, string) {
	t.Helper()
	resp, err := client.Get("https://" + n.Server().RESTAddr() + "/kv/foo")
	require.NoError(t, err)
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode, string(body)
}

// TestNode_EmbedderProbeComposesWithReleaseGate: an embedder's own
// sealed-window probe never turns the release gate off on the network
// listeners. A node whose release check refused it, or has not yet admitted
// it, refuses a data request exactly as a node without an embedder probe
// does, even while the embedder's probe says open; the embedder's probe
// still refuses when it says sealed; with both open the request is served.
func TestNode_EmbedderProbeComposesWithReleaseGate(t *testing.T) {
	callerProbe := &switchableCallerProbe{}
	n, client := restDataNode(t, server.WithSealedWindowProbe(callerProbe))
	base, baseClient := restDataNode(t)

	refused := errors.New("release check refused this node")
	setState := func(refusal error, pending bool) {
		for _, node := range []*Node{n, base} {
			if refusal != nil {
				node.refusal.Store(&nodeRefusal{err: refusal})
			} else {
				node.refusal.Store(nil)
			}
			node.releasePending.Store(pending)
		}
	}

	t.Run("refused release, embedder open", func(t *testing.T) {
		setState(refused, false)
		wantStatus, wantBody := restGet(t, base, baseClient)
		require.Equal(t, http.StatusServiceUnavailable, wantStatus, "body: %s", wantBody)
		status, body := restGet(t, n, client)
		require.Equal(t, wantStatus, status, "body: %s", body)
		require.Equal(t, wantBody, body, "the embedder's probe must not change the release refusal")
	})

	t.Run("pending release, embedder open", func(t *testing.T) {
		setState(nil, true)
		wantStatus, wantBody := restGet(t, base, baseClient)
		require.Equal(t, http.StatusServiceUnavailable, wantStatus, "body: %s", wantBody)
		status, body := restGet(t, n, client)
		require.Equal(t, wantStatus, status, "body: %s", body)
		require.Equal(t, wantBody, body, "the embedder's probe must not open a node the release check has not admitted")
	})

	t.Run("admitted release, embedder sealed", func(t *testing.T) {
		setState(nil, false)
		callerProbe.sealed.Store(true)
		t.Cleanup(func() { callerProbe.sealed.Store(false) })
		status, body := restGet(t, n, client)
		require.Equal(t, http.StatusServiceUnavailable, status, "body: %s", body)
		require.Contains(t, body, "SEALED", "the embedder's probe must still decide the sealed window")
	})

	t.Run("admitted release, embedder open", func(t *testing.T) {
		setState(nil, false)
		status, body := restGet(t, n, client)
		require.Equal(t, http.StatusNotFound, status, "an admitted, open node must serve the read: %s", body)
		require.Contains(t, body, "key not found", "the KV handler must answer the read")
	})
}

// TestNode_EmbedderProbeComposesWithStorageBarrier pins that an embedder's
// own sealed-window probe adds to the node's storage barrier and never
// replaces it: the probe the node installs on its network listeners
// (node.go, listenerSealProbe) reports sealed while the node's barrier is
// sealed, whatever a caller probe reporting open says.
func TestNode_EmbedderProbeComposesWithStorageBarrier(t *testing.T) {
	barrier, closeBarrier := newTestBarrier(t)
	defer closeBarrier()
	require.True(t, barrier.IsSealed(), "precondition: the node's barrier is sealed")
	n := &Node{}
	n.barrier.Store(barrier)

	caller := &switchableCallerProbe{}
	sealed, unconfirmed := n.listenerSealProbe(barrier, caller).SealState()
	require.True(t, sealed, "a sealed barrier must close the listener while the embedder's probe reports open")
	require.False(t, unconfirmed)

	caller.sealed.Store(true)
	sealed, _ = n.listenerSealProbe(nil, caller).SealState()
	require.True(t, sealed, "the embedder's probe still closes the listener on a seal-disabled node")

	caller.sealed.Store(false)
	sealed, _ = n.listenerSealProbe(nil, caller).SealState()
	require.False(t, sealed, "an open probe on a seal-disabled, admitted node leaves the listener open")
}
