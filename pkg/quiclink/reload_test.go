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

package quiclink

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/certreload"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// reloading is a party that presents the certificate of two files.
type reloading struct {
	*party
	reloader          *certreload.Reloader
	certPath, keyPath string
	// leaf is what the files hold.
	leaf *x509.Certificate
}

// write puts cert into the party's files.
func (r *reloading) write(t *testing.T, cert *tls.Certificate) {
	t.Helper()
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	for path, block := range map[string]*pem.Block{
		r.certPath: {Type: "CERTIFICATE", Bytes: cert.Certificate[0]},
		r.keyPath:  {Type: "PRIVATE KEY", Bytes: key},
	} {
		if err := os.WriteFile(path, pem.EncodeToMemory(block), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	r.leaf = cert.Leaf
}

// replace puts cert into the party's files and waits until the reloader, which
// watches them, serves it.
func (r *reloading) replace(t *testing.T, cert *tls.Certificate) {
	t.Helper()
	r.write(t, cert)
	for deadline := time.Now().Add(waitFor); ; time.Sleep(5 * time.Millisecond) {
		current, err := r.reloader.GetCertificate(nil)
		if err != nil {
			t.Fatal(err)
		}
		if current.Leaf.Equal(cert.Leaf) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("the replaced certificate was not loaded")
		}
	}
}

func newReloading(t *testing.T, ca *testCA, name string) *reloading {
	t.Helper()
	dir := t.TempDir()
	r := &reloading{certPath: filepath.Join(dir, "tls.crt"), keyPath: filepath.Join(dir, "tls.key")}
	r.write(t, ca.leaf(t, name))
	var err error
	if r.reloader, err = certreload.New(r.certPath, r.keyPath, slog.New(slog.DiscardHandler)); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.reloader.Stop() })
	pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
		Server: &tlsconfig.ServerOptions{
			GetCertificate: r.reloader.GetCertificate,
			ClientAuth:     tls.RequireAndVerifyClientCert,
			ClientCAs:      ca.pool,
			NextProtos:     []string{"test"},
		},
		Client: &tlsconfig.ClientOptions{
			RootCAs:              ca.pool,
			ServerName:           "localhost",
			GetClientCertificate: r.reloader.GetClientCertificate,
			NextProtos:           []string{"test"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	r.party = newParty(t, ca, name, nil, func(c *Config) { c.TLS = pair })
	return r
}

// wantLeaf checks that p was last asked about a peer that presented leaf.
func wantLeaf(t *testing.T, p *party, leaf *x509.Certificate) {
	t.Helper()
	if got := p.next(t).chain[0]; !got.Equal(leaf) {
		t.Errorf("the peer presented %q, want %q", got.Subject.CommonName, leaf.Subject.CommonName)
	}
}

func TestEndpoint_CertificateReplacedOnBothNoConnectionLost(t *testing.T) {
	ca := newTestCA(t)
	a, b := newReloading(t, ca, "a, first"), newReloading(t, ca, "b, first")

	near := mustDial(t, a.party, b.party)
	wantLeaf(t, a.party, b.leaf)
	asked := b.next(t)
	far := asked.peer
	if !asked.chain[0].Equal(a.leaf) {
		t.Errorf("the dialler presented %q", asked.chain[0].Subject.CommonName)
	}

	nearStream, err := near.conn.OpenStreamSync(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	var farStream *quicgo.Stream
	// carry sends msg each way on the one stream.
	carry := func(msg string) {
		t.Helper()
		receive := func(at *quicgo.Stream) {
			t.Helper()
			got := make([]byte, len(msg))
			if err := at.SetReadDeadline(time.Now().Add(waitFor)); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(at, got); err != nil || string(got) != msg {
				t.Fatalf("the open stream carried %q, %v, want %q", got, err, msg)
			}
		}
		if _, err := nearStream.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		if farStream == nil {
			if farStream, err = far.conn.AcceptStream(testContext(t)); err != nil {
				t.Fatal(err)
			}
		}
		receive(farStream)
		if _, err := farStream.Write([]byte(msg)); err != nil {
			t.Fatal(err)
		}
		receive(nearStream)
	}
	carry("before")

	a.replace(t, ca.leaf(t, "a, second"))
	b.replace(t, ca.leaf(t, "b, second"))
	carry("after")

	// b has not dialled a before, so this is a new connection between them.
	mustDial(t, b.party, a.party)
	wantLeaf(t, b.party, a.leaf)
	wantLeaf(t, a.party, b.leaf)
	// Each presents the new certificate as the end that accepts and as the
	// end that dials.
	other := newParty(t, ca, "other", nil)
	for _, r := range []*reloading{a, b} {
		mustDial(t, other, r.party)
		wantLeaf(t, other, r.leaf)
		mustDial(t, r.party, other)
		wantLeaf(t, other, r.leaf)
	}

	carry("at the end")
	for end, peer := range map[string]*Peer{"near": near, "far": far} {
		if peer.Context().Err() != nil {
			t.Errorf("the %s end lost its connection", end)
		}
	}
}
