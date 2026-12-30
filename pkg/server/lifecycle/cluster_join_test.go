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

package lifecycle_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"log/slog"
	"math/big"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// joinNode builds a node's services over a local host.
func joinNode(t *testing.T) *lifecycle.Node {
	t.Helper()
	host := newLocalHost()
	t.Cleanup(func() { _ = host.Close() })
	hub := watch.NewHub()
	t.Cleanup(hub.Close)
	n, err := lifecycle.BuildServices(context.Background(), lifecycle.Infra{Host: host, WatchHub: hub, DataDir: t.TempDir()})
	if err != nil {
		t.Fatalf("BuildServices: %v", err)
	}
	t.Cleanup(func() { _ = n.Stop(context.Background()) })
	return n
}

// staticClusterCA is an in-memory cluster CA key provider.
func staticClusterCA(t *testing.T) cakey.Provider {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "cluster-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	p, err := cakey.NewStaticProvider(key, cert)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func joinConfig(t *testing.T, enabled bool) lifecycle.ClusterJoinConfig {
	t.Helper()
	ports, err := netport.Reserve("127.0.0.1", 1)
	if err != nil {
		t.Fatal(err)
	}
	return lifecycle.ClusterJoinConfig{Enabled: enabled, ListenHost: "127.0.0.1", ListenPort: ports[0], AdminPort: 63002,
		TrustDomain: "qrdb.cluster", DataDir: t.TempDir(), Logger: slog.New(slog.DiscardHandler)}
}

// Without a cluster CA key (BYO-TLS) nothing starts, enabled or not, and the
// join-token verb of a raft node (a standalone one refuses it) stays
// unconfigured.
func TestStartClusterJoin_NoClusterCAKeyStartsNothing(t *testing.T) {
	n, _ := raftAdminNode(t, false)
	n.ClusterCAProv = nil
	for _, enabled := range []bool{false, true} {
		j, err := lifecycle.StartClusterJoin(context.Background(), n, joinConfig(t, enabled))
		if err != nil || j.Running() || j.Addr() != "" || j.PublicKey() != nil || j.P256PublicKey() != nil || j.ServerOptions() != nil {
			t.Fatalf("enabled=%v: %+v, %v; want a join that runs nothing", enabled, j, err)
		}
		j.Stop()
	}
	var unconfigured *service.ClusterJoinTokenNotConfiguredError
	if _, _, err := n.Admin.(service.ClusterJoinTokenMinter).MintJoinToken(context.Background(), "n2", time.Minute); !errors.As(err, &unconfigured) {
		t.Fatalf("MintJoinToken = %v; want *service.ClusterJoinTokenNotConfiguredError", err)
	}
}

// With a cluster CA key but join not enabled, no listener starts.
func TestStartClusterJoin_NotEnabledStartsNoListener(t *testing.T) {
	n := joinNode(t)
	n.ClusterCAProv = staticClusterCA(t)
	j, err := lifecycle.StartClusterJoin(context.Background(), n, joinConfig(t, false))
	if err != nil || j.Running() || j.ServerOptions() != nil {
		t.Fatalf("StartClusterJoin = %+v, %v; want no listener", j, err)
	}
}

// Enabled with a cluster CA key, the listener runs, its HTTPS twin route is a
// server option, and the join-token verb of a raft node mints into the
// listener's store.
func TestStartClusterJoin_EnabledRunsAndBindsTheVerb(t *testing.T) {
	n, _ := raftAdminNode(t, false)
	n.ClusterCAProv = staticClusterCA(t)
	j, err := lifecycle.StartClusterJoin(context.Background(), n, joinConfig(t, true))
	if err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	defer j.Stop()
	if !j.Running() || j.Addr() == "" || len(j.P256PublicKey()) != 65 || len(j.ServerOptions()) != 1 {
		t.Fatalf("join = running %v, addr %q, P-256 key %d bytes, %d options; want a running listener", j.Running(), j.Addr(), len(j.P256PublicKey()), len(j.ServerOptions()))
	}
	// The P-256 suite is always served; the Noise suite only where X25519 is
	// approved, so its key is present exactly when NoiseAvailable says so.
	if got := len(j.PublicKey()) != 0; got != clusterenroll.NoiseAvailable() {
		t.Fatalf("Noise public key present = %v, want %v", got, clusterenroll.NoiseAvailable())
	}
	token, _, err := n.Admin.(service.ClusterJoinTokenMinter).MintJoinToken(context.Background(), "n2", time.Minute)
	if err != nil || token == "" {
		t.Fatalf("MintJoinToken = %q, %v; want a token", token, err)
	}
}

// A listener that cannot bind fails the composition with its error.
func TestStartClusterJoin_BindFailure(t *testing.T) {
	n := joinNode(t)
	n.ClusterCAProv = staticClusterCA(t)
	cfg := joinConfig(t, true)
	cfg.ListenHost = ""
	if j, err := lifecycle.StartClusterJoin(context.Background(), n, cfg); err == nil {
		j.Stop()
		t.Fatal("StartClusterJoin with no listen host succeeded")
	}
}
