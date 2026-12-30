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

//go:build etcdconformance

package forward

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/peer"

	"github.com/jeremyhahn/go-qrdb/test/etcdconformance/cluster"
)

const adminName = "admin"

// pki is a CA, its admin client certificate as cluster.Config's files, and a
// server certificate for 127.0.0.1.
type pki struct {
	config cluster.Config
	pool   *x509.CertPool
	server tls.Certificate
}

func newPKI(t *testing.T) pki {
	t.Helper()
	dir := t.TempDir()
	issue := func(name string, tmpl, parent *x509.Certificate, signer *ecdsa.PrivateKey) (*x509.Certificate, *ecdsa.PrivateKey) {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl.Subject = pkix.Name{CommonName: name}
		tmpl.NotBefore, tmpl.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
		if parent == nil {
			parent, signer = tmpl, key
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, &key.PublicKey, signer)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return cert, key
	}
	write := func(name, kind string, der []byte) string {
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	ca, caKey := issue("ca", &x509.Certificate{SerialNumber: big.NewInt(1), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil, nil)
	node, nodeKey := issue("node", &x509.Certificate{
		SerialNumber: big.NewInt(2), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}, ca, caKey)
	admin, adminKey := issue(adminName, &x509.Certificate{SerialNumber: big.NewInt(3), ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}, ca, caKey)
	keyDER, err := x509.MarshalPKCS8PrivateKey(adminKey)
	if err != nil {
		t.Fatal(err)
	}
	p := pki{pool: x509.NewCertPool(), server: tls.Certificate{Certificate: [][]byte{node.Raw}, PrivateKey: nodeKey}}
	p.pool.AddCert(ca)
	p.config = cluster.Config{
		CAFile:   write("ca.pem", "CERTIFICATE", ca.Raw),
		CertFile: write("admin.pem", "CERTIFICATE", admin.Raw),
		KeyFile:  write("admin-key.pem", "PRIVATE KEY", keyDER),
	}
	return p
}

// serverTLS is the etcd listener's TLS: a client certificate is required.
func (p pki) serverTLS(protos ...string) *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{p.server}, ClientCAs: p.pool, ClientAuth: tls.RequireAndVerifyClientCert,
		MinVersion: tls.VersionTLS13, NextProtos: protos,
	}
}

// grpcNode serves gRPC health behind mutual TLS, counts the calls that came
// with the admin certificate, and returns its endpoint.
func (p pki) grpcNode(t *testing.T, calls *atomic.Int32) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(p.serverTLS(alpn))),
		grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			pr, _ := peer.FromContext(ctx)
			info, ok := pr.AuthInfo.(credentials.TLSInfo)
			if !ok || info.State.PeerCertificates[0].Subject.CommonName != adminName {
				return nil, fmt.Errorf("called without the admin certificate: %v", pr)
			}
			calls.Add(1)
			return h(ctx, req)
		}))
	healthpb.RegisterHealthServer(srv, health.NewServer())
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return "https://" + ln.Addr().String()
}

// rawNode accepts mutual-TLS connections and hands each to handle.
func (p pki) rawNode(t *testing.T, tc *tls.Config, handle func(*tls.Conn)) string {
	t.Helper()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", tc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer c.Close()
				handle(c.(*tls.Conn))
			}()
		}
	}()
	return "https://" + ln.Addr().String()
}

func startForwarder(t *testing.T, p pki, logf func(string, ...any), endpoints ...string) *Forwarder {
	t.Helper()
	p.config.Endpoints = endpoints
	f, err := Start(context.Background(), "127.0.0.1:0", p.config, logf)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	return f
}

func dialPlain(t *testing.T, addr string) *net.TCPConn {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	if err := c.SetDeadline(time.Now().Add(20 * time.Second)); err != nil {
		t.Fatal(err)
	}
	return c.(*net.TCPConn)
}

// A gRPC client without TLS calls servers that require the admin certificate,
// and each new connection goes to the next node.
func TestForward_PlaintextClientReachesMutualTLSServer(t *testing.T) {
	p := newPKI(t)
	var calls [3]atomic.Int32
	var endpoints []string
	for i := range calls {
		endpoints = append(endpoints, p.grpcNode(t, &calls[i]))
	}
	f := startForwarder(t, p, t.Logf, endpoints...)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	for i := range 2 * len(calls) {
		conn, err := grpc.NewClient("passthrough:///"+f.Addr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatalf("connection %d: %v", i+1, err)
		}
		if got, want := calls[i%len(calls)].Load(), int32(i/len(calls)+1); got != want {
			t.Errorf("connection %d: node %d served %d calls, want %d", i+1, i%len(calls)+1, got, want)
		}
	}
}

// Every address that is not loopback is refused before a socket is opened, a
// name with one such address among its addresses included.
func TestForward_RefusesNonLoopbackListen(t *testing.T) {
	p := newPKI(t)
	p.config.Endpoints = []string{"https://127.0.0.1:1"}
	names := map[string][]netip.Addr{
		"outside.test":  {netip.MustParseAddr("192.0.2.1")},
		"mixed.test":    {netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("192.0.2.1")},
		"nowhere.test":  {},
		"loopback.test": {netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("::1")},
	}
	listened := ""
	n := network{
		lookup: func(ctx context.Context, network, host string) ([]netip.Addr, error) {
			if addrs, ok := names[host]; ok {
				return addrs, nil
			}
			return net.DefaultResolver.LookupNetIP(ctx, network, host)
		},
		listen: func(ctx context.Context, network, address string) (net.Listener, error) {
			listened = address
			return (&net.ListenConfig{}).Listen(ctx, network, "127.0.0.1:0")
		},
	}
	for _, listen := range []string{
		":0", "0.0.0.0:0", "[::]:0", "192.0.2.1:0", "[2001:db8::1]:0", "[::ffff:192.0.2.1]:0",
		"outside.test:0", "mixed.test:0", "nowhere.test:0",
	} {
		listened = ""
		f, err := start(context.Background(), listen, p.config, t.Logf, n)
		if err == nil {
			_ = f.Close()
		}
		if !errors.Is(err, errNotLoopback) {
			t.Errorf("start(%q) = %v, want %v", listen, err, errNotLoopback)
		}
		if listened != "" {
			t.Errorf("start(%q) opened a socket on %s", listen, listened)
		}
	}
	// The name's address is bound, not the name, which could resolve anew.
	for listen, want := range map[string]string{
		"loopback.test:7": "127.0.0.1:7", "127.0.0.2:7": "127.0.0.2:7", "[::1]:7": "[::1]:7", "[::ffff:127.0.0.1]:7": "127.0.0.1:7",
	} {
		f, err := start(context.Background(), listen, p.config, t.Logf, n)
		if err != nil {
			t.Errorf("start(%q) = %v", listen, err)
			continue
		}
		_ = f.Close()
		if listened != want {
			t.Errorf("start(%q) listened on %s, want %s", listen, listened, want)
		}
	}
}

func TestStart_Errors(t *testing.T) {
	p := newPKI(t)
	good := p.config
	good.Endpoints = []string{"https://127.0.0.1:1"}
	noCA := good
	noCA.CAFile = "absent"
	busy, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer busy.Close()
	endpoints := func(e ...string) cluster.Config {
		c := good
		c.Endpoints = e
		return c
	}
	for name, tc := range map[string]struct {
		listen string
		config cluster.Config
	}{
		"no endpoint":        {"127.0.0.1:0", endpoints()},
		"plaintext endpoint": {"127.0.0.1:0", endpoints("http://127.0.0.1:1")},
		"endpoint, no port":  {"127.0.0.1:0", endpoints("https://127.0.0.1")},
		"no CA":              {"127.0.0.1:0", noCA},
		"no listen port":     {"127.0.0.1", good},
		"unknown name":       {"no-such-name.invalid:0", good},
		"port in use":        {busy.Addr().String(), good},
	} {
		if f, err := Start(context.Background(), tc.listen, tc.config, t.Logf); err == nil {
			_ = f.Close()
			t.Errorf("%s: Start succeeded", name)
		}
	}
}

// A node with a certificate of another CA, or without HTTP/2, gets no byte:
// the client's connection is closed and the reason is logged.
func TestForward_RefusesNode(t *testing.T) {
	p, other := newPKI(t), newPKI(t)
	otherCA := p.serverTLS(alpn)
	otherCA.Certificates = []tls.Certificate{other.server}
	for name, tc := range map[string]struct {
		server *tls.Config
		want   string
	}{
		"another CA": {otherCA, "certificate signed by unknown authority"},
		"no HTTP/2":  {p.serverTLS(), "negotiated protocol"},
	} {
		t.Run(name, func(t *testing.T) {
			node := p.rawNode(t, tc.server, func(c *tls.Conn) {
				if got, _ := io.ReadAll(c); len(got) > 0 {
					t.Errorf("the node was sent %q", got)
				}
			})
			logged := make(chan string, 1)
			f := startForwarder(t, p, func(format string, args ...any) { logged <- fmt.Sprintf(format, args...) }, node)
			c := dialPlain(t, f.Addr())
			if got, err := io.ReadAll(c); len(got) > 0 || errors.Is(err, os.ErrDeadlineExceeded) {
				t.Errorf("the client read %q, %v; want its connection closed", got, err)
			}
			if got := <-logged; !strings.Contains(got, tc.want) {
				t.Errorf("logged %q, want %q", got, tc.want)
			}
		})
	}
}

// A client that ends its own side still reads the whole answer, unchanged.
func TestForward_HalfClose(t *testing.T) {
	p := newPKI(t)
	sent := make([]byte, 1<<20)
	if _, err := rand.Read(sent); err != nil {
		t.Fatal(err)
	}
	node := p.rawNode(t, p.serverTLS(alpn), func(c *tls.Conn) {
		got, err := io.ReadAll(c)
		if err != nil {
			t.Errorf("node: %v", err)
		}
		_, _ = c.Write(got)
	})
	f := startForwarder(t, p, t.Logf, node)
	c := dialPlain(t, f.Addr())
	if _, err := c.Write(sent); err != nil {
		t.Fatal(err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(c)
	if err != nil || !bytes.Equal(got, sent) {
		t.Fatalf("read back %d bytes, %v; want the %d sent", len(got), err, len(sent))
	}
}

// A node that dies mid-connection ends the client's connection too.
func TestForward_NodeDies(t *testing.T) {
	p := newPKI(t)
	node := p.rawNode(t, p.serverTLS(alpn), func(c *tls.Conn) {
		_, _ = io.ReadFull(c, make([]byte, 1))
		_ = c.NetConn().Close()
	})
	f := startForwarder(t, p, t.Logf, node)
	c := dialPlain(t, f.Addr())
	if _, err := c.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(c); errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatal("the client's connection outlived the node's")
	}
}

// Close ends the listener, an idle connection and one whose handshake a node
// never answers, and leaves no goroutine.
func TestForward_CloseEndsEverything(t *testing.T) {
	p := newPKI(t)
	open := make(chan struct{})
	node := p.rawNode(t, p.serverTLS(alpn), func(c *tls.Conn) {
		if err := c.Handshake(); err != nil {
			t.Errorf("node: %v", err)
		}
		_, _ = c.Write([]byte("x"))
		_, _ = io.Copy(io.Discard, c)
	})
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer silent.Close()
	go func() {
		c, err := silent.Accept()
		if err != nil {
			return
		}
		close(open)
		_, _ = io.Copy(io.Discard, c)
		_ = c.Close()
	}()
	f := startForwarder(t, p, t.Logf, node, "https://"+silent.Addr().String())
	idle := dialPlain(t, f.Addr())
	if _, err := io.ReadFull(idle, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	stuck := dialPlain(t, f.Addr())
	select {
	case <-open:
	case <-time.After(20 * time.Second):
		t.Fatal("the second connection never reached the second node")
	}

	closed := make(chan error, 1)
	go func() { closed <- f.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
	if err := f.Close(); err != nil {
		t.Errorf("second Close: %v", err)
	}
	for name, c := range map[string]net.Conn{"idle": idle, "stuck": stuck} {
		if _, err := io.ReadAll(c); errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("the %s connection is still open", name)
		}
	}
	if c, err := net.Dial("tcp", f.Addr()); err == nil {
		_ = c.Close()
		t.Error("the listener is still open")
	}
	// A goroutine that has signalled its end may still be on its way out.
	var stacks string
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		buf := make([]byte, 1<<20)
		stacks = string(buf[:runtime.Stack(buf, true)])
		if !strings.Contains(stacks, "forward.(*Forwarder)") {
			return
		}
	}
	t.Errorf("a goroutine of the forwarder is still there:\n%s", stacks)
}

// flakyListener fails its first accept.
type flakyListener struct {
	net.Listener
	failed atomic.Bool
}

func (l *flakyListener) Accept() (net.Conn, error) {
	if !l.failed.Swap(true) {
		return nil, errors.New("out of descriptors")
	}
	return l.Listener.Accept()
}

// A failed accept is logged and the forwarder goes on serving.
func TestForward_AcceptErrorIsNotTheEnd(t *testing.T) {
	p := newPKI(t)
	p.config.Endpoints = []string{p.rawNode(t, p.serverTLS(alpn), func(c *tls.Conn) { _, _ = c.Write([]byte("x")) })}
	logged := make(chan string, 1)
	f, err := start(context.Background(), "127.0.0.1:0", p.config,
		func(format string, args ...any) { logged <- fmt.Sprintf(format, args...) },
		network{lookup: net.DefaultResolver.LookupNetIP, listen: func(ctx context.Context, network, address string) (net.Listener, error) {
			ln, err := (&net.ListenConfig{}).Listen(ctx, network, address)
			return &flakyListener{Listener: ln}, err
		}})
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if got := <-logged; !strings.Contains(got, "out of descriptors") {
		t.Errorf("logged %q", got)
	}
	if got, err := io.ReadAll(dialPlain(t, f.Addr())); err != nil || string(got) != "x" {
		t.Errorf("read %q, %v", got, err)
	}
}
