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
	"net/url"
	"strings"
	"testing"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/backend"
	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/watch"
)

// joinNode builds a node's services over a local host.
func joinNode(t *testing.T) *lifecycle.Node {
	t.Helper()
	return joinNodeOver(t, newLocalHost())
}

// joinNodeOver builds a node's services over host.
func joinNodeOver(t *testing.T, host service.AdminHost) *lifecycle.Node {
	t.Helper()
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
	if _, _, err := n.Admin.(service.ClusterJoinTokenMinter).MintJoinToken(context.Background(), "n2", time.Minute, false); !errors.As(err, &unconfigured) {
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
	token, _, err := n.Admin.(service.ClusterJoinTokenMinter).MintJoinToken(context.Background(), "n2", time.Minute, false)
	if err != nil || token == "" {
		t.Fatalf("MintJoinToken = %q, %v; want a token", token, err)
	}
}

// A listener that cannot bind fails the composition with its error.
// errAddStopped ends an add once clusteredHost has recorded its identity.
var errAddStopped = errors.New("the test stops the add here")

// founderIdentity is the identity clusteredHost has committed for replica 1.
var founderIdentity = "spki:" + strings.Repeat("11", 32)

// clusteredHost is a local host that answers as the only member of a cluster
// with a Raft transport.
type clusteredHost struct {
	*backend.LocalBackend
	added []string
}

func (h *clusteredHost) NodeIdentity() string { return founderIdentity }

func (h *clusteredHost) SyncGetShardMembership(context.Context, uint64) (*quicraft.Membership, error) {
	return &quicraft.Membership{
		Nodes:      map[uint64]string{1: "one.example:1"},
		Identities: map[uint64]string{1: founderIdentity},
	}, nil
}

func (h *clusteredHost) RequestAddNodeWithIdentity(_ context.Context, _, _ uint64, _, identity string, _ uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	h.added = append(h.added, identity)
	return nil, errAddStopped
}

func (h *clusteredHost) RequestAddObserverWithIdentity(_ context.Context, _, _ uint64, _, identity string, _ uint64, _ ...quicraft.ConfigChangeOption) (*quicraft.RequestState, error) {
	h.added = append(h.added, identity)
	return nil, errAddStopped
}

// The key the listener signed for is the identity member add-observer commits, and the
// listener knows the committed members: it refuses a joiner that takes the
// number of one of them.
func TestStartClusterJoin_MemberAddReadsTheSignedKey(t *testing.T) {
	ctx := context.Background()
	host := &clusteredHost{LocalBackend: newLocalHost()}
	n := joinNodeOver(t, host)
	n.ClusterCAProv = staticClusterCA(t)
	j, err := lifecycle.StartClusterJoin(ctx, n, joinConfig(t, true))
	if err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	defer j.Stop()

	join := func(addr string, replicaID uint64) (string, error) {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		uri, err := url.Parse(spiffe.NodeURI("qrdb.cluster", addr))
		if err != nil {
			t.Fatal(err)
		}
		csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{URIs: []*url.URL{uri}}, key)
		if err != nil {
			t.Fatal(err)
		}
		token, _, err := n.Admin.(service.ClusterJoinTokenMinter).MintJoinToken(ctx, addr, time.Minute, false)
		if err != nil {
			t.Fatalf("MintJoinToken: %v", err)
		}
		leaf, err := clusterenroll.JoinCSR(ctx, &clusterenroll.JoinClientOptions{
			ServerAddr: j.Addr(), ServerKey: j.PublicKey(), ServerP256Key: j.P256PublicKey(), Token: token, ReplicaID: replicaID,
		}, csr, uri.String())
		if err != nil {
			return "", err
		}
		return cluster.MemberIdentityFromPEM(leaf)
	}

	identity, err := join("two.example:1", 2)
	if err != nil {
		t.Fatalf("join: %v", err)
	}
	if err := n.Admin.(*service.AdminService).AddObserverMember(ctx, shard.ShardKV, 2, "two.example:1", ""); !errors.Is(err, errAddStopped) {
		t.Fatalf("AddObserverMember without an identity = %v, want the add to reach the proposal", err)
	}
	if len(host.added) != 1 || host.added[0] != identity {
		t.Fatalf("proposed identities %v, want the signed key's %q", host.added, identity)
	}

	var refused *clusterenroll.JoinRefusedError
	if _, err := join("three.example:1", 1); !errors.As(err, &refused) {
		t.Fatalf("join under a committed member's number = %v, want *clusterenroll.JoinRefusedError", err)
	}
}

// Without a cluster CA key the ledger is bound all the same: the identity an
// administrator gave is checked against it.
func TestStartClusterJoin_BindsTheLedgerWithoutACAKey(t *testing.T) {
	ctx := context.Background()
	host := &clusteredHost{LocalBackend: newLocalHost()}
	n := joinNodeOver(t, host)
	n.ClusterCAProv = nil
	if _, err := lifecycle.StartClusterJoin(ctx, n, joinConfig(t, false)); err != nil {
		t.Fatalf("StartClusterJoin: %v", err)
	}
	record := `admitted:{"admitted_at":"2026-01-02T03:04:05Z","not_after":"0001-01-01T00:00:00Z","replica_id":2,"identity":"` + founderIdentity + `","system_node":true}`
	if err := n.KV.Put(ctx, "__sys:cluster_join_identities/"+spiffe.NodeURI("qrdb.cluster", "two.example:1"), []byte(record)); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := n.Admin.AddMember(ctx, shard.ShardKV, 2, "two.example:1", ""); !errors.Is(err, errAddStopped) || len(host.added) != 1 || host.added[0] != founderIdentity {
		t.Fatalf("AddMember = %v with %v, want the recorded identity proposed", err, host.added)
	}
}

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
