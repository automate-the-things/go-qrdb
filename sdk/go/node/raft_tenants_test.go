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

package node

import (
	"bytes"
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"log/slog"
	"math/big"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cakey"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/server/lifecycle"
)

// A node is BYO-TLS only when it is handed its cluster identity and no
// cluster CA key of its own.
func TestByoTLS(t *testing.T) {
	id := &RaftMTLSConfig{CACert: []byte("ca")}
	for name, tc := range map[string]struct {
		n    *Node
		want bool
	}{
		"a cluster identity and no CA key": {n: &Node{clusterIdentity: id}, want: true},
		"no cluster identity":              {n: &Node{}},
		"a CA key provider":                {n: &Node{clusterIdentity: id, clusterCAKeyProvider: nopCAProvider{}}},
		"CA material to adopt":             {n: &Node{clusterIdentity: id, clusterCACertPEM: []byte("cert")}},
	} {
		if got := tc.n.byoTLS(); got != tc.want {
			t.Errorf("%s: byoTLS = %v, want %v", name, got, tc.want)
		}
	}
}

// nopCAProvider is a cluster CA key provider the test never calls.
type nopCAProvider struct{ cakey.Provider }

// A node composes the raft tenant cluster only when it is clustered: a
// standalone node, one with no Raft host, or no configuration composes
// nothing.
func TestRaftTenantClusterOptions_NothingOffACluster(t *testing.T) {
	n := &Node{logger: slog.New(slog.DiscardHandler)}
	cfg := qrdbconfig.DefaultConfig()
	for name, tc := range map[string]struct {
		cfg        *qrdbconfig.Config
		standalone bool
	}{
		"standalone":       {cfg: cfg, standalone: true},
		"no Raft host":     {cfg: cfg},
		"no configuration": {},
	} {
		if opts := n.raftTenantClusterOptions(&lifecycle.Node{}, tc.cfg, nil, tc.standalone); opts != nil {
			t.Errorf("%s: composed %d server options; want none", name, len(opts))
		}
	}
}

// deviceSigner stands in for a node key held on a device: it signs, counting
// the signatures, and nothing else, so an identity built on it carries no
// key bytes.
type deviceSigner struct {
	key   *ecdsa.PrivateKey
	signs atomic.Int64
}

var _ crypto.Signer = (*deviceSigner)(nil)

func (d *deviceSigner) Public() crypto.PublicKey { return d.key.Public() }
func (d *deviceSigner) Sign(r io.Reader, digest []byte, opts crypto.SignerOpts) ([]byte, error) {
	d.signs.Add(1)
	return d.key.Sign(r, digest, opts)
}

// selfSignedIdentity returns a self-signed P-256 node certificate and its
// key.
func selfSignedIdentity(t *testing.T) ([]byte, *ecdsa.PrivateKey) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "node-1"},
		NotBefore:    time.Now().Add(-time.Minute),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	return der, key
}

// The node's own certificate -- for its member identity and its cluster
// join -- comes from the signer-backed Certificate when there is one, else
// from Cert.
func TestIdentityCertPEM(t *testing.T) {
	der, key := selfSignedIdentity(t)
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	device := &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: &deviceSigner{key: key}}
	for name, tc := range map[string]struct {
		id   *RaftMTLSConfig
		want []byte
	}{
		"no identity":                     {},
		"a PEM certificate":               {id: &RaftMTLSConfig{Cert: []byte("pem")}, want: []byte("pem")},
		"a signer-backed certificate":     {id: &RaftMTLSConfig{Certificate: device}, want: leafPEM},
		"Certificate takes precedence":    {id: &RaftMTLSConfig{Cert: []byte("pem"), Certificate: device}, want: leafPEM},
		"an empty Certificate falls back": {id: &RaftMTLSConfig{Cert: []byte("pem"), Certificate: &tls.Certificate{}}, want: []byte("pem")},
	} {
		if got := identityCertPEM(tc.id); !bytes.Equal(got, tc.want) {
			t.Errorf("%s: identityCertPEM = %q, want %q", name, got, tc.want)
		}
	}
}
