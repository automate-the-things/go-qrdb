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

package cluster

import (
	"context"
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	grpcstatus "google.golang.org/grpc/status"
)

// statusServer is an etcd listener that serves only Status, refusing the
// first refusals calls as a node that is not ready does.
type statusServer struct {
	pb.UnimplementedMaintenanceServer
	refusals atomic.Int32
	answered atomic.Int32
}

func (s *statusServer) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	if s.refusals.Add(-1) >= 0 {
		return nil, grpcstatus.Error(codes.FailedPrecondition, "not ready")
	}
	s.answered.Add(1)
	return &pb.StatusResponse{Header: &pb.ResponseHeader{}, Version: "3.6.0"}, nil
}

// serveStatus serves s over mutual TLS on loopback and returns its port. The
// certificate is the one every httptest TLS server presents, so the CA file
// upOptions writes verifies it.
func serveStatus(t *testing.T, s *statusServer) int {
	t.Helper()
	h := httptest.NewTLSServer(http.NotFoundHandler())
	cert := h.TLS.Certificates[0]
	h.Close()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS13,
	})))
	pb.RegisterMaintenanceServer(srv, s)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().(*net.TCPAddr).Port
}

// TestUp_WaitsForStatusOfEveryNode pins the default wait: the upstream client
// presents the admin certificate and asks each node's listener for Status
// until it answers.
func TestUp_WaitsForStatusOfEveryNode(t *testing.T) {
	s := &statusServer{}
	s.refusals.Store(1)
	opts := upOptions(t, &adminServer{createStatus: http.StatusCreated})
	opts.EtcdPort = serveStatus(t, s)
	if _, err := Up(context.Background(), opts); err != nil {
		t.Fatal(err)
	}
	if got := s.answered.Load(); got != int32(len(opts.Nodes)) {
		t.Errorf("%d Status answers, want one for each of %d nodes", got, len(opts.Nodes))
	}
}

// TestUp_TimeoutNamesWhatWasNotReady pins that Up gives up at its timeout and
// says which step never got ready.
func TestUp_TimeoutNamesWhatWasNotReady(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		opts := upOptions(t, &adminServer{refusals: 1 << 20, createStatus: http.StatusCreated})
		opts.Timeout = time.Second
		_, err := Up(context.Background(), opts)
		if err == nil || !strings.Contains(err.Error(), "create database conformance: gave up") {
			t.Fatalf("err = %v, want the create to give up", err)
		}
	})
	t.Run("listener", func(t *testing.T) {
		opts := upOptions(t, &adminServer{createStatus: http.StatusCreated})
		opts.Timeout = time.Second
		opts.serving = func(context.Context, Config, string) error { return os.ErrDeadlineExceeded }
		_, err := Up(context.Background(), opts)
		if err == nil || !strings.Contains(err.Error(), "never answered Status") {
			t.Fatalf("err = %v, want the listener named", err)
		}
	})
}

// TestUp_EnableRefused pins that a refused enable ends Up as its error.
func TestUp_EnableRefused(t *testing.T) {
	opts := upOptions(t, &adminServer{createStatus: http.StatusCreated})
	opts.Database = "other" // the server enables only "conformance"
	_, err := Up(context.Background(), opts)
	if err == nil || !strings.Contains(err.Error(), "enable the etcd listener of other") {
		t.Fatalf("err = %v, want the enable's refusal", err)
	}
}

// TestUp_BadOptions pins that options Up cannot use are refused before any
// request, and that a client is refused for the same files.
func TestUp_BadOptions(t *testing.T) {
	notPEM := filepath.Join(t.TempDir(), "not.pem")
	if err := os.WriteFile(notPEM, []byte("no certificate"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		change func(*Options)
		want   string
	}{
		"no nodes":       {func(o *Options) { o.Nodes = nil }, "all required"},
		"no CA file":     {func(o *Options) { o.CAFile = "absent.pem" }, "absent.pem"},
		"CA not PEM":     {func(o *Options) { o.CAFile = notPEM }, "holds no PEM certificate"},
		"key not PEM":    {func(o *Options) { o.KeyFile = notPEM }, "failed to find any PEM data"},
		"no certificate": {func(o *Options) { o.CertFile = "absent.pem" }, "absent.pem"},
	} {
		t.Run(name, func(t *testing.T) {
			a := &adminServer{createStatus: http.StatusCreated}
			opts := upOptions(t, a)
			tc.change(&opts)
			if _, err := Up(context.Background(), opts); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("err = %v, want one containing %q", err, tc.want)
			}
			if len(a.requests) != 0 {
				t.Errorf("requests = %q, want none", a.requests)
			}
		})
	}
	c := Config{CAFile: notPEM}
	if err := status(context.Background(), c, "https://192.0.2.11:2379"); err == nil || !strings.Contains(err.Error(), "holds no PEM certificate") {
		t.Errorf("status with a bad CA: err = %v", err)
	}
}
