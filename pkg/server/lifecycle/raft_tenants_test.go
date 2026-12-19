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

package lifecycle_test

import (
	"crypto"
	"crypto/ecdsa"
	"io"
	"log/slog"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/raftharness"
)

// The node publishes the URL a PEER can reach it on. A loopback literal
// (the pre-#167 behaviour) told every node resolving this one through the
// shared registry to dial 127.0.0.1.
func TestSelfAdminURL(t *testing.T) {
	for name, tc := range map[string]struct {
		raftAddr, advertise string
		want                string
		ok                  bool
	}{
		"the advertise host":                {raftAddr: "10.0.0.2:63001", advertise: "10.0.0.9", want: "https://10.0.0.9:63002", ok: true},
		"the Raft address host":             {raftAddr: "10.0.0.2:63001", want: "https://10.0.0.2:63002", ok: true},
		"no advertisable host":              {raftAddr: "0.0.0.0:63001"},
		"a wildcard advertise host":         {raftAddr: "10.0.0.2:63001", advertise: "0.0.0.0"},
		"an IPv6 Raft address is bracketed": {raftAddr: "[2001:db8::1]:63001", want: "https://[2001:db8::1]:63002", ok: true},
	} {
		got, ok := lifecycle.SelfAdminURL(tc.raftAddr, tc.advertise, 63002)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: SelfAdminURL = %q, %v; want %q, %v", name, got, ok, tc.want, tc.ok)
		}
	}
}

func TestPeerAdminURLMap(t *testing.T) {
	got := lifecycle.PeerAdminURLMap([]qrdbconfig.PeerAdminEntry{
		{RaftAddr: "10.0.0.1:7946", AdminURL: "https://10.0.0.1:8443"},
		{RaftAddr: "", AdminURL: "https://10.0.0.3:8443"},
		{RaftAddr: "10.0.0.4:7946"},
	})
	if len(got) != 1 || got["10.0.0.1:7946"] != "https://10.0.0.1:8443" {
		t.Fatalf("PeerAdminURLMap = %v; want the one complete entry", got)
	}
	if m := lifecycle.PeerAdminURLMap([]qrdbconfig.PeerAdminEntry{{RaftAddr: "x"}}); m != nil {
		t.Fatalf("PeerAdminURLMap(no complete entry) = %v; want nil", m)
	}
}

func TestNewPeerAdminRegistry(t *testing.T) {
	reg := lifecycle.NewPeerAdminRegistry(lifecycle.PeerAdminConfig{
		RaftAddr: "10.0.0.1:63001", AdminPort: 63002,
		Peers: map[string]string{
			"10.0.0.2:63001": "https://10.0.0.2:7000",
			"10.0.0.1:63001": "https://wrong.example.com:1",
		},
		Logger: slog.New(slog.DiscardHandler),
	})
	for raftAddr, want := range map[string]string{
		"10.0.0.1:63001": "https://10.0.0.1:63002", // self, never overridden by a peer entry
		"10.0.0.2:63001": "https://10.0.0.2:7000",  // a configured peer
		"10.0.0.3:63001": "https://10.0.0.3:63002", // derived: its Raft host on the local admin port
	} {
		if got := reg.ResolveAdminURL(raftAddr); got != want {
			t.Errorf("ResolveAdminURL(%s) = %q; want %q", raftAddr, got, want)
		}
	}

	// A node with no advertisable host registers nothing for itself, and
	// still resolves its configured peers.
	wildcard := lifecycle.NewPeerAdminRegistry(lifecycle.PeerAdminConfig{RaftAddr: "0.0.0.0:63001", AdminPort: 63002,
		Peers: map[string]string{"10.0.0.2:63001": "https://10.0.0.2:7000"}})
	if got := wildcard.ResolveAdminURL("10.0.0.2:63001"); got != "https://10.0.0.2:7000" {
		t.Fatalf("ResolveAdminURL(peer) = %q; want its configured URL", got)
	}
}

// deviceSigner stands in for a node key held on a device: it signs and
// nothing else, so an identity built on it carries no key bytes.
type deviceSigner struct{ key *ecdsa.PrivateKey }

var _ crypto.Signer = (*deviceSigner)(nil)

func (d *deviceSigner) Public() crypto.PublicKey { return d.key.Public() }
func (d *deviceSigner) Sign(r io.Reader, digest []byte, opts crypto.SignerOpts) ([]byte, error) {
	return d.key.Sign(r, digest, opts)
}

// TestComposeRaftTenantCluster_NoServicesNoLoggerComposesNothing: Logger is
// optional and a node with no services composes nothing, neither failing the
// boot nor panicking on the first warning.
func TestComposeRaftTenantCluster_NoServicesNoLoggerComposesNothing(t *testing.T) {
	lifecycle.ComposeRaftTenantCluster(lifecycle.RaftTenantClusterConfig{
		Host:     raftharness.NewCluster(t, 1).Hosts[0],
		RaftAddr: "127.0.0.1:63001",
	})
}
