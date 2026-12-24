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

// Command keydeliverypeer is a test peer for the rolling-upgrade
// integration suite: one half of a real cross-process HPKE tenant-key
// delivery. The suite builds it twice, at two release stamps, and runs a
// receiver from one build against a sender from the other, so the
// envelope's ReleaseVersion, its HPKE info binding and the HTTP exchange
// are all exercised across two binaries that differ only in release.
//
//	keydeliverypeer receive --listen 127.0.0.1:0 --tls-dir <dir>
//	keydeliverypeer send --to <url> --tls-dir <dir>
//
// The receiver runs a real clusterkeys.Receiver behind TLS as node
// follower-node-1, prints {"url":...} once it listens, then serves one
// delivery attempt and prints its outcome as one JSON line. The sender
// initializes a tenant barrier sealed by its owner strategy (not one of
// the own-key-on-every-node strategies DistributeTenantKey skips), ships
// it to the receiver as leader-node-1 and prints its fingerprint and the
// send result as one JSON line. A fingerprint is the SHA-256 of the
// barrier's exported sealed blob: equal fingerprints mean the receiver
// holds exactly the barrier the sender shipped.
//
// The TLS directory holds ca.pem plus <node>.pem and <node>-key.pem for
// each node, issued by the test from its own CA.
package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/seal/sealtest"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
	"github.com/jeremyhahn/go-qrdb/pkg/volume"
)

const (
	trustDomain  = "cluster.local"
	leaderNode   = "leader-node-1"
	followerNode = "follower-node-1"
	tenantID     = "tenant-kd"
	database     = "db-main"
)

// result is the one JSON line each mode prints when it is done.
type result struct {
	Mode        string `json:"mode"`
	Release     string `json:"release"`
	Strategy    string `json:"strategy,omitempty"`
	Fingerprint string `json:"fingerprint,omitempty"`
	Status      int    `json:"status,omitempty"`
	Body        string `json:"body,omitempty"`
	Imported    bool   `json:"imported"`
	Error       string `json:"error,omitempty"`
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }

// run executes one mode and prints its result as the last JSON line on
// stdout. A fatal error prints a result of mode "fatal" and returns 2.
func run(args []string, stdout, stderr io.Writer) int {
	out := json.NewEncoder(stdout)
	code := 0
	res, err := execute(args, out, stderr)
	if err != nil {
		res, code = result{Mode: "fatal", Error: err.Error()}, 2
	}
	res.Release = release.Version()
	if err := out.Encode(res); err != nil {
		return 2
	}
	return code
}

// execute parses args and runs the mode they name. A failure inside the
// sealtest helpers reaches it as a panic from peerTB and is returned.
func execute(args []string, out *json.Encoder, stderr io.Writer) (res result, err error) {
	if len(args) < 1 {
		return res, errors.New("usage: keydeliverypeer receive|send [flags]")
	}
	fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "127.0.0.1:0", "receive: address to listen on")
	to := fs.String("to", "", "send: receiver base URL")
	tlsDir := fs.String("tls-dir", "", "directory holding ca.pem and the node certificates")
	wait := fs.Duration("wait", 2*time.Minute, "receive: how long to wait for a delivery attempt")
	if err := fs.Parse(args[1:]); err != nil {
		return res, err
	}
	if *tlsDir == "" {
		return res, errors.New("--tls-dir is required")
	}
	logger := slog.New(slog.NewTextHandler(stderr, nil))
	tb := newPeerTB()
	defer tb.cleanup()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%v", r)
		}
	}()

	switch args[0] {
	case "receive":
		return receive(tb, logger, out, *listen, *tlsDir, *wait)
	case "send":
		if *to == "" {
			return res, errors.New("--to is required")
		}
		return send(tb, logger, *to, *tlsDir)
	default:
		return res, errors.New("unknown mode " + args[0])
	}
}

func receive(tb *peerTB, logger *slog.Logger, out *json.Encoder, listen, tlsDir string, wait time.Duration) (result, error) {
	res := result{Mode: "receive"}
	ctx := context.Background()
	caPool, node, nodePEM, nodeKey, err := loadTLS(tlsDir, followerNode)
	if err != nil {
		return res, err
	}

	reg, alloc := newRegistry(tb, logger)
	sealtest.ReserveVolumeTenant(tb, alloc, tenantID)

	dec, err := keydelivery.PrivateKeyFor(keydelivery.KEMP256, nodeKey)
	if err != nil {
		return res, fmt.Errorf("keydelivery.PrivateKeyFor: %w", err)
	}
	kd, err := keydelivery.NewReceiver(dec, followerNode)
	if err != nil {
		return res, fmt.Errorf("keydelivery.NewReceiver: %w", err)
	}
	recv, err := clusterkeys.NewReceiver(kd, reg, staticPlacement{p: deliveryPlacement()},
		trustDomain, followerNode, caPool, nil, nil, nodePEM, logger)
	if err != nil {
		return res, fmt.Errorf("clusterkeys.NewReceiver: %w", err)
	}

	done := make(chan result, 1)
	deliver := recv.Handler()
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
	mux.HandleFunc("/v1/cluster/keydelivery", func(w http.ResponseWriter, req *http.Request) {
		rec := &recordingWriter{ResponseWriter: w, status: http.StatusOK}
		deliver(rec, req)
		got := result{Mode: "receive", Status: rec.status, Body: strings.TrimSpace(rec.body.String())}
		if tenant, err := reg.GetTenant(tenantID); err == nil {
			got.Imported = true
			got.Fingerprint, got.Error = fingerprint(ctx, tenant.Barrier())
		}
		select {
		case done <- got:
		default:
		}
	})

	tlsCfg, err := tlsconfig.Server(tlsconfig.ServerOptions{
		Certificates: []tls.Certificate{node},
		ClientAuth:   tls.VerifyClientCertIfGiven,
		ClientCAs:    caPool,
		NextProtos:   append([]string{"http/1.1"}, keydelivery.Protocols...),
	})
	if err != nil {
		return res, fmt.Errorf("listener TLS configuration: %w", err)
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return res, fmt.Errorf("listen: %w", err)
	}
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		TLSConfig:         tlsCfg,
	}
	keydelivery.ServeProtocols(srv)
	go func() { _ = srv.ServeTLS(ln, "", "") }()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()
	if err := out.Encode(map[string]string{"url": "https://" + ln.Addr().String()}); err != nil {
		return res, err
	}

	select {
	case res = <-done:
	case <-time.After(wait):
		res.Error = fmt.Sprintf("no delivery attempt within %s", wait)
	}
	return res, nil
}

func send(tb *peerTB, logger *slog.Logger, to, tlsDir string) (result, error) {
	res := result{Mode: "send"}
	ctx := context.Background()
	caPool, node, _, _, err := loadTLS(tlsDir, leaderNode)
	if err != nil {
		return res, err
	}

	reg, alloc := newRegistry(tb, logger)
	sealtest.ReserveVolumeTenant(tb, alloc, tenantID)
	_, tenant, err := reg.RegisterVolumeTenant(ctx, tenantID, true)
	if err != nil {
		return res, fmt.Errorf("RegisterVolumeTenant: %w", err)
	}
	if err := tenant.Initialize(ctx, seal.Credentials{}); err != nil {
		return res, fmt.Errorf("initialize tenant: %w", err)
	}
	barrier := tenant.Barrier()
	res.Strategy = string(barrier.PersistedStrategy(ctx))
	if res.Fingerprint, res.Error = fingerprint(ctx, barrier); res.Error != "" {
		return res, nil
	}

	tlsCfg, err := tlsconfig.Client(tlsconfig.ClientOptions{
		RootCAs:     caPool,
		Certificate: &node,
		NextProtos:  keydelivery.Protocols,
	})
	if err != nil {
		return res, fmt.Errorf("client TLS configuration: %w", err)
	}
	client := &http.Client{
		Timeout:   30 * time.Second,
		Transport: &http.Transport{TLSClientConfig: tlsCfg},
	}
	sender, err := clusterkeys.NewSender(staticResolver{raftAddr: followerNode + ":9000", url: to},
		client, caPool, trustDomain, nil, nil, logger)
	if err != nil {
		return res, fmt.Errorf("clusterkeys.NewSender: %w", err)
	}
	if err := sender.DistributeTenantKey(ctx, deliveryPlacement(), barrier, leaderNode); err != nil {
		res.Error = err.Error()
		return res, nil
	}
	res.Imported = true
	return res, nil
}

// newRegistry builds a barrier registry over a fresh volume pool with an
// initialized system barrier, as each node has.
func newRegistry(tb *peerTB, logger *slog.Logger) (*seal.BarrierRegistry, volume.Allocator) {
	sys, err := seal.NewStorageBarrier(logger, seal.NewMemoryBackend(),
		seal.BarrierConfig{RootKeyPath: "system/root-key"}, seal.NewNoneStrategy())
	if err != nil {
		tb.Fatalf("NewStorageBarrier(system): %v", err)
	}
	reg, _, alloc := sealtest.PooledRegistry(tb, sys)
	if err := reg.SystemBarrier().Initialize(context.Background(), seal.Credentials{}); err != nil {
		tb.Fatalf("Initialize system barrier: %v", err)
	}
	return reg, alloc
}

// deliveryPlacement is the shard both peers agree on: the sender leads
// replica 1, the receiver holds replica 2.
func deliveryPlacement() *placement.Placement {
	return &placement.Placement{
		TenantID:        tenantID,
		Database:        database,
		ShardID:         1,
		RF:              2,
		LeaderReplicaID: 1,
		Replicas: []placement.Replica{
			{ReplicaID: 1, NodeID: leaderNode, RaftAddr: leaderNode + ":9000"},
			{ReplicaID: 2, NodeID: followerNode, RaftAddr: followerNode + ":9000"},
		},
	}
}

func fingerprint(ctx context.Context, b *seal.StorageBarrier) (string, string) {
	blob, err := b.ExportSealedBlob(ctx)
	if err != nil {
		return "", "ExportSealedBlob: " + err.Error()
	}
	sum := sha256.Sum256(blob)
	return hex.EncodeToString(sum[:]), ""
}

// loadTLS reads the CA pool and nodeID's certificate and P-256 key from
// dir.
func loadTLS(dir, nodeID string) (*x509.CertPool, tls.Certificate, []byte, *ecdsa.PrivateKey, error) {
	var none tls.Certificate
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, none, nil, nil, err
	}
	defer func() { _ = root.Close() }()
	caPEM, err := root.ReadFile("ca.pem")
	if err != nil {
		return nil, none, nil, nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, none, nil, nil, errors.New("no certificate in ca.pem")
	}
	certPEM, err := root.ReadFile(nodeID + ".pem")
	if err != nil {
		return nil, none, nil, nil, err
	}
	keyPEM, err := root.ReadFile(nodeID + "-key.pem")
	if err != nil {
		return nil, none, nil, nil, err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return nil, none, nil, nil, fmt.Errorf("X509KeyPair: %w", err)
	}
	key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
	if !ok {
		return nil, none, nil, nil, fmt.Errorf("%s-key.pem: %T is not an ECDSA key", nodeID, pair.PrivateKey)
	}
	return pool, pair, certPEM, key, nil
}

type staticPlacement struct{ p *placement.Placement }

func (s staticPlacement) Get(context.Context, string, string) (*placement.Placement, error) {
	return s.p, nil
}

type staticResolver struct{ raftAddr, url string }

func (s staticResolver) ResolveAdminURL(raftAddr string) string {
	if raftAddr == s.raftAddr {
		return s.url
	}
	return ""
}

// recordingWriter keeps the status and body the receiver answered.
type recordingWriter struct {
	http.ResponseWriter
	status int
	body   strings.Builder
}

func (r *recordingWriter) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *recordingWriter) Write(p []byte) (int, error) {
	r.body.Write(p)
	return r.ResponseWriter.Write(p)
}

// peerTB satisfies the testing.TB that pkg/seal/sealtest's volume-pool
// helpers take, so this program builds its registries exactly as the
// clusterkeys package tests do. Only the methods sealtest calls are
// implemented; the embedded nil TB makes any other call panic, and
// execute reports that panic, like a Fatalf, as the fatal result.
type peerTB struct {
	testing.TB
	dirs     []string
	cleanups []func()
}

func newPeerTB() *peerTB { return &peerTB{} }

func (p *peerTB) Helper() {}

// peerFatal is the panic value Fatalf raises; execute recovers it and
// reports it as the fatal result.
type peerFatal string

func (p *peerTB) Fatalf(format string, args ...any) { panic(peerFatal(fmt.Sprintf(format, args...))) }

func (p *peerTB) Cleanup(f func()) { p.cleanups = append(p.cleanups, f) }

func (p *peerTB) TempDir() string {
	dir, err := os.MkdirTemp("", "keydeliverypeer-*")
	if err != nil {
		p.Fatalf("MkdirTemp: %v", err)
	}
	p.dirs = append(p.dirs, dir)
	return dir
}

func (p *peerTB) cleanup() {
	for i := len(p.cleanups) - 1; i >= 0; i-- {
		p.cleanups[i]()
	}
	for _, d := range p.dirs {
		_ = os.RemoveAll(d)
	}
}
