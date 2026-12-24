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

package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// writeTLSDir issues a CA and a SPIFFE node certificate for each peer
// node into a fresh directory, as the rolling-upgrade suite does.
func writeTLSDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Key Delivery Peer Test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("CA certificate: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA certificate: %v", err)
	}
	writePEMFile(t, filepath.Join(dir, "ca.pem"), "CERTIFICATE", caDER)
	for i, node := range []string{leaderNode, followerNode} {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatalf("%s key: %v", node, err)
		}
		spiffeID, err := url.Parse("spiffe://" + trustDomain + "/node/" + node)
		if err != nil {
			t.Fatalf("SPIFFE ID: %v", err)
		}
		der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
			SerialNumber: big.NewInt(int64(i) + 2),
			Subject:      pkix.Name{CommonName: node},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(24 * time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth, x509.ExtKeyUsageServerAuth},
			URIs:         []*url.URL{spiffeID},
			IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		}, caCert, &key.PublicKey, caKey)
		if err != nil {
			t.Fatalf("%s certificate: %v", node, err)
		}
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatalf("%s key DER: %v", node, err)
		}
		writePEMFile(t, filepath.Join(dir, node+".pem"), "CERTIFICATE", der)
		writePEMFile(t, filepath.Join(dir, node+"-key.pem"), "EC PRIVATE KEY", keyDER)
	}
	return dir
}

func writePEMFile(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	writeFile(t, path, pemBytes(blockType, der))
}

func pemBytes(blockType string, der []byte) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der})
}

func writeFile(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

// decodeLast decodes the last JSON line run printed.
func decodeLast(t *testing.T, out string) result {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	var r result
	if err := json.Unmarshal([]byte(lines[len(lines)-1]), &r); err != nil {
		t.Fatalf("decode %q: %v", out, err)
	}
	return r
}

// TestRunDeliversAcrossPeers runs a receiver and a sender in-process
// over real TLS and checks the receiver imports the very barrier the
// sender shipped.
func TestRunDeliversAcrossPeers(t *testing.T) {
	dir := writeTLSDir(t)
	pr, pw := io.Pipe()
	recvCode := make(chan int, 1)
	go func() {
		recvCode <- run([]string{"receive", "--listen", "127.0.0.1:0", "--tls-dir", dir, "--wait", "1m"}, pw, io.Discard)
		_ = pw.Close()
	}()
	sc := bufio.NewScanner(pr)
	if !sc.Scan() {
		t.Fatalf("receiver printed no url line: %v", sc.Err())
	}
	var listening map[string]string
	if err := json.Unmarshal(sc.Bytes(), &listening); err != nil || !strings.HasPrefix(listening["url"], "https://") {
		t.Fatalf("url line %q: %v", sc.Text(), err)
	}

	var sendOut bytes.Buffer
	if code := run([]string{"send", "--to", listening["url"], "--tls-dir", dir}, &sendOut, io.Discard); code != 0 {
		t.Fatalf("send exit %d: %s", code, sendOut.String())
	}
	sent := decodeLast(t, sendOut.String())
	if sent.Mode != "send" || !sent.Imported || sent.Error != "" || sent.Fingerprint == "" || sent.Strategy == "" {
		t.Fatalf("send result %+v", sent)
	}
	if sent.Release != release.Version() {
		t.Fatalf("send release %q, want %q", sent.Release, release.Version())
	}

	if !sc.Scan() {
		t.Fatalf("receiver printed no result line: %v", sc.Err())
	}
	var got result
	if err := json.Unmarshal(sc.Bytes(), &got); err != nil {
		t.Fatalf("receiver result %q: %v", sc.Text(), err)
	}
	if code := <-recvCode; code != 0 {
		t.Fatalf("receive exit %d: %+v", code, got)
	}
	if got.Mode != "receive" || !got.Imported || got.Error != "" || got.Status != 200 {
		t.Fatalf("receive result %+v", got)
	}
	if got.Fingerprint != sent.Fingerprint {
		t.Fatalf("receiver fingerprint %s, sender %s", got.Fingerprint, sent.Fingerprint)
	}
}

func TestRunReceiveTimesOutWithoutDelivery(t *testing.T) {
	var out bytes.Buffer
	code := run([]string{"receive", "--tls-dir", writeTLSDir(t), "--wait", "20ms"}, &out, io.Discard)
	got := decodeLast(t, out.String())
	if code != 0 || got.Mode != "receive" || got.Imported || !strings.Contains(got.Error, "no delivery attempt within 20ms") {
		t.Fatalf("exit %d, result %+v", code, got)
	}
}

func TestRunSendReportsDeliveryFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	var out bytes.Buffer
	code := run([]string{"send", "--to", "https://" + addr, "--tls-dir", writeTLSDir(t)}, &out, io.Discard)
	got := decodeLast(t, out.String())
	if code != 0 || got.Mode != "send" || got.Imported || got.Error == "" || got.Fingerprint == "" {
		t.Fatalf("exit %d, result %+v", code, got)
	}
}

func TestRunFatal(t *testing.T) {
	dir := writeTLSDir(t)
	missing := filepath.Join(t.TempDir(), "missing")
	for name, tc := range map[string]struct {
		args []string
		want string
	}{
		"no mode":        {nil, "usage:"},
		"bad flag":       {[]string{"send", "--bogus"}, "bogus"},
		"no tls dir":     {[]string{"receive"}, "--tls-dir is required"},
		"send no to":     {[]string{"send", "--tls-dir", dir}, "--to is required"},
		"unknown mode":   {[]string{"relay", "--tls-dir", dir}, "unknown mode relay"},
		"receive no dir": {[]string{"receive", "--tls-dir", missing}, "missing"},
		"send no dir":    {[]string{"send", "--to", "https://127.0.0.1:1", "--tls-dir", missing}, "missing"},
		"bad listen":     {[]string{"receive", "--listen", "not-an-address", "--tls-dir", dir}, "listen:"},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			code := run(tc.args, &out, io.Discard)
			got := decodeLast(t, out.String())
			if code != 2 || got.Mode != "fatal" || !strings.Contains(got.Error, tc.want) || got.Release != release.Version() {
				t.Fatalf("exit %d, result %+v, want error containing %q", code, got, tc.want)
			}
		})
	}
}

// TestRunReportsHelperFailure makes the sealtest helpers fail (no usable
// temp directory): the peerTB panic must come back as the fatal result.
func TestRunReportsHelperFailure(t *testing.T) {
	dir := writeTLSDir(t)
	t.Setenv("TMPDIR", filepath.Join(t.TempDir(), "gone"))
	var out bytes.Buffer
	code := run([]string{"send", "--to", "https://127.0.0.1:1", "--tls-dir", dir}, &out, io.Discard)
	got := decodeLast(t, out.String())
	if code != 2 || got.Mode != "fatal" || !strings.Contains(got.Error, "MkdirTemp") {
		t.Fatalf("exit %d, result %+v", code, got)
	}
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, errors.New("stdout closed") }

func TestRunStdoutFailure(t *testing.T) {
	if code := run([]string{"send", "--tls-dir", "x"}, failingWriter{}, io.Discard); code != 2 {
		t.Fatalf("exit %d, want 2", code)
	}
	// The receiver's url line is the first write: it fails before any
	// delivery is awaited.
	if code := run([]string{"receive", "--tls-dir", writeTLSDir(t), "--wait", "1m"}, failingWriter{}, io.Discard); code != 2 {
		t.Fatalf("receive exit %d, want 2", code)
	}
}

func TestLoadTLSErrors(t *testing.T) {
	good := writeTLSDir(t)
	read := func(name string) []byte {
		b, err := os.ReadFile(filepath.Join(good, name))
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		return b
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519 key: %v", err)
	}
	edDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(9),
		Subject:      pkix.Name{CommonName: leaderNode},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}, &x509.Certificate{SerialNumber: big.NewInt(9), Subject: pkix.Name{CommonName: leaderNode}}, edKey.Public(), edKey)
	if err != nil {
		t.Fatalf("ed25519 certificate: %v", err)
	}
	edKeyDER, err := x509.MarshalPKCS8PrivateKey(edKey)
	if err != nil {
		t.Fatalf("ed25519 key DER: %v", err)
	}

	for name, tc := range map[string]struct {
		files map[string][]byte
		want  string
	}{
		"no ca":       {map[string][]byte{}, "ca.pem"},
		"bad ca":      {map[string][]byte{"ca.pem": []byte("junk")}, "no certificate in ca.pem"},
		"no cert":     {map[string][]byte{"ca.pem": read("ca.pem")}, leaderNode + ".pem"},
		"no key":      {map[string][]byte{"ca.pem": read("ca.pem"), leaderNode + ".pem": read(leaderNode + ".pem")}, leaderNode + "-key.pem"},
		"wrong key":   {map[string][]byte{"ca.pem": read("ca.pem"), leaderNode + ".pem": read(leaderNode + ".pem"), leaderNode + "-key.pem": read(followerNode + "-key.pem")}, "X509KeyPair"},
		"not ecdsa":   {map[string][]byte{"ca.pem": read("ca.pem"), leaderNode + ".pem": pemBytes("CERTIFICATE", edDER), leaderNode + "-key.pem": pemBytes("PRIVATE KEY", edKeyDER)}, "not an ECDSA key"},
		"missing dir": {nil, "missing"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			if tc.files == nil {
				dir = filepath.Join(dir, "missing")
			}
			for f, b := range tc.files {
				writeFile(t, filepath.Join(dir, f), b)
			}
			if _, _, _, _, err := loadTLS(dir, leaderNode); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadTLS error %v, want one containing %q", err, tc.want)
			}
		})
	}
	pool, _, certPEM, key, err := loadTLS(good, followerNode)
	if err != nil || pool == nil || len(certPEM) == 0 || key == nil {
		t.Fatalf("loadTLS(good) = %v, %d cert bytes, %v, %v", pool, len(certPEM), key, err)
	}
}

func TestFingerprintOfUninitializedBarrier(t *testing.T) {
	b, err := seal.NewStorageBarrier(slog.New(slog.NewTextHandler(io.Discard, nil)), seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "tenant/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		t.Fatalf("NewStorageBarrier: %v", err)
	}
	if fp, msg := fingerprint(context.Background(), b); fp != "" || !strings.HasPrefix(msg, "ExportSealedBlob: ") {
		t.Fatalf("fingerprint = %q, %q", fp, msg)
	}
}

func TestPeerTB(t *testing.T) {
	p := newPeerTB()
	p.Helper()
	var order []int
	p.Cleanup(func() { order = append(order, 1) })
	p.Cleanup(func() { order = append(order, 2) })
	dir := p.TempDir()
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("TempDir: %v", err)
	}
	p.cleanup()
	if len(order) != 2 || order[0] != 2 || order[1] != 1 {
		t.Fatalf("cleanups ran %v, want [2 1]", order)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("TempDir %s survives cleanup: %v", dir, err)
	}

	defer func() {
		if r, ok := recover().(peerFatal); !ok || string(r) != "boom 7" {
			t.Fatalf("Fatalf panicked with %v", r)
		}
	}()
	p.Fatalf("boom %d", 7)
}

func TestStaticResolverAndPlacement(t *testing.T) {
	r := staticResolver{raftAddr: "a:1", url: "https://a"}
	if got := r.ResolveAdminURL("a:1"); got != "https://a" {
		t.Fatalf("known raft addr resolved to %q", got)
	}
	if got := r.ResolveAdminURL("b:1"); got != "" {
		t.Fatalf("unknown raft addr resolved to %q", got)
	}
	p, err := staticPlacement{p: deliveryPlacement()}.Get(context.Background(), tenantID, database)
	if err != nil || p.TenantID != tenantID || len(p.Replicas) != 2 {
		t.Fatalf("Get = %+v, %v", p, err)
	}
}
