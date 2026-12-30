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
	"errors"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	grpcstatus "google.golang.org/grpc/status"
)

// files is the TLS part of opts as a Config.
func files(opts Options) Config {
	return Config{CAFile: opts.CAFile, CertFile: opts.CertFile, KeyFile: opts.KeyFile}
}

// wantErr fails the test unless err is an error whose text holds want.
func wantErr(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("err = %v, want one holding %q", err, want)
	}
}

func TestFromEnv_NamesEveryMissingSetting(t *testing.T) {
	c, err := FromEnv(func(string) string { return "" })
	for _, name := range []string{EnvEndpoints, EnvCA, EnvCert, EnvKey} {
		wantErr(t, err, name)
	}
	if len(c.Endpoints) != 0 {
		t.Fatalf("FromEnv = %+v beside its error", c)
	}
}

func TestFromEnv_RefusesAnyBadEndpoint(t *testing.T) {
	for _, bad := range []string{"https://", "192.0.2.12:2379", "https://192.0.2.12:port", ""} {
		_, err := FromEnv(func(k string) string {
			if k == EnvEndpoints {
				return "https://192.0.2.11:2379," + bad
			}
			return "file.pem"
		})
		wantErr(t, err, "endpoint "+strconv.Quote(bad)+" is not an https URL")
	}
}

func TestTLS(t *testing.T) {
	good := files(upOptions(t, &adminServer{}))
	otherKey := files(upOptions(t, &adminServer{})).KeyFile
	dir := t.TempDir()
	absent := filepath.Join(dir, "absent.pem")
	garbage := filepath.Join(dir, "garbage.pem")
	if err := os.WriteFile(garbage, []byte("not PEM"), 0o600); err != nil {
		t.Fatal(err)
	}

	tc, err := good.TLS()
	if err != nil {
		t.Fatal(err)
	}
	if tc.RootCAs == nil || len(tc.Certificates) != 1 || tc.MinVersion != tls.VersionTLS13 || tc.InsecureSkipVerify {
		t.Fatal("TLS does not verify the node, present the certificate and require TLS 1.3")
	}

	for name, tt := range map[string]struct {
		edit   func(*Config)
		absent bool
		want   string
	}{
		"CA absent":           {func(c *Config) { c.CAFile = absent }, true, absent},
		"CA not PEM":          {func(c *Config) { c.CAFile = garbage }, false, "holds no PEM certificate"},
		"certificate absent":  {func(c *Config) { c.CertFile = absent }, true, absent},
		"certificate not PEM": {func(c *Config) { c.CertFile = garbage }, false, "certificate"},
		"key absent":          {func(c *Config) { c.KeyFile = absent }, true, absent},
		"key not PEM":         {func(c *Config) { c.KeyFile = garbage }, false, "key"},
		"key of another":      {func(c *Config) { c.KeyFile = otherKey }, false, "private key does not match"},
	} {
		t.Run(name, func(t *testing.T) {
			c := good
			tt.edit(&c)
			tc, err := c.TLS()
			wantErr(t, err, tt.want)
			if tc != nil {
				t.Fatal("a TLS config beside the error")
			}
			if errors.Is(err, fs.ErrNotExist) != tt.absent {
				t.Fatalf("err = %v, want not-exist %v", err, tt.absent)
			}
			// Client and status refuse the same files with the same error.
			if _, cerr := c.Client("https://192.0.2.11:2379"); cerr == nil || cerr.Error() != err.Error() {
				t.Fatalf("Client err = %v, want %v", cerr, err)
			}
			if serr := status(t.Context(), c, "https://192.0.2.11:2379"); serr == nil || serr.Error() != err.Error() {
				t.Fatalf("status err = %v, want %v", serr, err)
			}
		})
	}
}

func TestClient(t *testing.T) {
	c := files(upOptions(t, &adminServer{}))
	if _, err := c.Client(); err == nil {
		t.Fatal("a client of no endpoint")
	}
	cli, err := c.Client("https://192.0.2.11:2379", "https://192.0.2.12:2379")
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	if got := strings.Join(cli.Endpoints(), ","); got != "https://192.0.2.11:2379,https://192.0.2.12:2379" {
		t.Fatalf("endpoints = %s", got)
	}
}

// rawCodec passes message bytes through, so the test's etcd server needs no
// generated etcd type: no bytes are an empty StatusResponse or TxnResponse.
type rawCodec struct{}

func (rawCodec) Name() string                  { return "proto" }
func (rawCodec) Marshal(v any) ([]byte, error) { return *v.(*[]byte), nil }
func (rawCodec) Unmarshal(b []byte, v any) error {
	*v.(*[]byte) = append([]byte(nil), b...)
	return nil
}

// The two methods the test's etcd server has.
const (
	statusMethod = "/etcdserverpb.Maintenance/Status"
	txnMethod    = "/etcdserverpb.KV/Txn"
)

// maintenance starts a gRPC server under mutual TLS whose only method is
// etcd's Maintenance Status, answered by answer, and returns its port.
func maintenance(t *testing.T, answer func(ctx context.Context) error) int {
	t.Helper()
	return etcdServer(t, map[string]func(context.Context) error{statusMethod: answer})
}

// etcdServer starts a gRPC server under mutual TLS that has the methods of
// answers alone, each answered by its func, and returns its port.
func etcdServer(t *testing.T, answers map[string]func(ctx context.Context) error) int {
	t.Helper()
	// Every httptest TLS server has the certificate upOptions writes as the CA.
	certs := httptest.NewTLSServer(http.NotFoundHandler())
	defer certs.Close()
	srv := grpc.NewServer(
		grpc.Creds(credentials.NewTLS(&tls.Config{
			Certificates: certs.TLS.Certificates, ClientAuth: tls.RequireAnyClientCert, MinVersion: tls.VersionTLS13,
		})),
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(func(_ any, s grpc.ServerStream) error {
			m, _ := grpc.MethodFromServerStream(s)
			answer, ok := answers[m]
			if !ok {
				return grpcstatus.Errorf(codes.Unimplemented, "unexpected method %s", m)
			}
			p, _ := peer.FromContext(s.Context())
			info, isTLS := p.AuthInfo.(credentials.TLSInfo)
			if !isTLS || info.State.PeerCertificates[0].Subject.CommonName != "admin" {
				return grpcstatus.Error(codes.Unauthenticated, "not the admin certificate")
			}
			var msg []byte
			if err := s.RecvMsg(&msg); err != nil {
				return err
			}
			if err := answer(s.Context()); err != nil {
				return err
			}
			return s.SendMsg(&[]byte{})
		}),
	)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)
	return l.Addr().(*net.TCPAddr).Port
}

func TestStatus(t *testing.T) {
	c := files(upOptions(t, &adminServer{}))
	endpoint := func(port int) string { return "https://127.0.0.1:" + strconv.Itoa(port) }

	t.Run("answers", func(t *testing.T) {
		if err := status(t.Context(), c, endpoint(maintenance(t, func(context.Context) error { return nil }))); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("fails", func(t *testing.T) {
		port := maintenance(t, func(context.Context) error {
			return grpcstatus.Error(codes.FailedPrecondition, "database is closed")
		})
		wantErr(t, status(t.Context(), c, endpoint(port)), "database is closed")
	})
	t.Run("never answers", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		port := maintenance(t, func(sctx context.Context) error {
			cancel()
			<-sctx.Done()
			return sctx.Err()
		})
		wantErr(t, status(ctx, c, endpoint(port)), context.Canceled.Error())
	})
}

func TestReady(t *testing.T) {
	c := files(upOptions(t, &adminServer{}))
	ok := func(context.Context) error { return nil }
	ask := func(status, txn func(context.Context) error) error {
		port := etcdServer(t, map[string]func(context.Context) error{statusMethod: status, txnMethod: txn})
		return ready(t.Context(), c, "https://127.0.0.1:"+strconv.Itoa(port))
	}

	t.Run("answers both", func(t *testing.T) {
		if err := ask(ok, ok); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("refuses the Txn", func(t *testing.T) {
		err := ask(ok, func(context.Context) error {
			return grpcstatus.Error(codes.Unavailable, "feature is not active yet")
		})
		wantErr(t, err, "feature is not active yet")
	})
	t.Run("refuses Status", func(t *testing.T) {
		err := ask(func(context.Context) error {
			return grpcstatus.Error(codes.FailedPrecondition, "database is closed")
		}, func(context.Context) error {
			t.Error("asked a Txn of a node that refused Status")
			return nil
		})
		wantErr(t, err, "database is closed")
	})
	t.Run("bad files", func(t *testing.T) {
		bad := c
		bad.CAFile = bad.KeyFile
		wantErr(t, ready(t.Context(), bad, "https://192.0.2.11:2379"), "holds no PEM certificate")
	})
}

func TestUp_RefusesIncompleteOptions(t *testing.T) {
	for name, edit := range map[string]func(*Options){
		"no nodes":      func(o *Options) { o.Nodes = nil },
		"no database":   func(o *Options) { o.Database = "" },
		"no admin port": func(o *Options) { o.AdminPort = 0 },
		"no etcd port":  func(o *Options) { o.EtcdPort = -1 },
	} {
		t.Run(name, func(t *testing.T) {
			a := &adminServer{createStatus: http.StatusCreated}
			opts := upOptions(t, a)
			edit(&opts)
			_, err := Up(t.Context(), opts)
			wantErr(t, err, "all required")
			if len(a.requests) != 0 {
				t.Fatalf("requests = %q, want none", a.requests)
			}
		})
	}
}

func TestUp_RefusesBadFilesBeforeAnyRequest(t *testing.T) {
	a := &adminServer{createStatus: http.StatusCreated}
	opts := upOptions(t, a)
	opts.CAFile = opts.KeyFile
	_, err := Up(t.Context(), opts)
	wantErr(t, err, "holds no PEM certificate")
	if len(a.requests) != 0 {
		t.Fatalf("requests = %q, want none", a.requests)
	}
}

func TestUp_CreateNeverReady(t *testing.T) {
	a := &adminServer{refusals: 1 << 30}
	opts := upOptions(t, a)
	opts.Timeout = 100 * time.Millisecond
	_, err := Up(t.Context(), opts)
	wantErr(t, err, "create database conformance: gave up")
}

func TestUp_EnableRefused(t *testing.T) {
	a := &adminServer{createStatus: http.StatusCreated}
	opts := upOptions(t, a)
	opts.Database = "other" // the server knows only the listener of conformance
	opts.serving = func(context.Context, Config, string) error {
		t.Error("waited on a listener never enabled")
		return nil
	}
	_, err := Up(t.Context(), opts)
	wantErr(t, err, "enable the etcd listener of other")
	wantErr(t, err, "status 404")
}

// TestUp_AsksStatusUntilItAnswers runs Up with its own Status and Txn calls:
// the first node's listener fails each once and is asked again.
func TestUp_AsksStatusUntilItAnswers(t *testing.T) {
	var calls, txns atomic.Int32
	opts := upOptions(t, &adminServer{createStatus: http.StatusCreated})
	opts.EtcdPort = etcdServer(t, map[string]func(context.Context) error{
		statusMethod: func(context.Context) error {
			if calls.Add(1) == 1 {
				return grpcstatus.Error(codes.FailedPrecondition, "not serving yet")
			}
			return nil
		},
		txnMethod: func(context.Context) error {
			if txns.Add(1) == 1 {
				return grpcstatus.Error(codes.Unavailable, "feature is not active yet")
			}
			return nil
		},
	})
	if _, err := Up(t.Context(), opts); err != nil {
		t.Fatal(err)
	}
	if got := calls.Load(); got != 5 {
		t.Fatalf("%d Status calls, want one per node and one repeated after each refusal", got)
	}
	if got := txns.Load(); got != 4 {
		t.Fatalf("%d Txn calls, want one per node and one repeated", got)
	}
}

func TestUp_ListenerNeverAnswers(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	opts := upOptions(t, &adminServer{createStatus: http.StatusCreated})
	down := errors.New("listener is down")
	opts.serving = func(context.Context, Config, string) error {
		cancel()
		return down
	}
	c, err := Up(ctx, opts)
	wantErr(t, err, "never answered Status")
	if !errors.Is(err, down) || len(c.Endpoints) != 0 {
		t.Fatalf("Up = %+v, %v, want no cluster and the listener's error", c, err)
	}
}

// roundTrip is an http.RoundTripper without a network, so retry's waits run
// on synctest's clock.
type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func answer(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
}

func TestRetry_MovesToTheNextNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hosts []string
		hc := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			hosts = append(hosts, r.URL.Host)
			if b, err := io.ReadAll(r.Body); err != nil || string(b) != `{"name":"x"}` {
				t.Errorf("body = %q, %v, want it whole on every attempt", b, err)
			}
			switch len(hosts) {
			case 1:
				return nil, errors.New("connection refused")
			case 2:
				return answer(http.StatusServiceUnavailable, "not ready"), nil
			}
			return answer(http.StatusCreated, ""), nil
		})}
		start := time.Now()
		opts := Options{Nodes: []string{"n1", "n2"}, AdminPort: 8443}
		node, err := retry(t.Context(), opts, hc, http.MethodPost, "/p", map[string]string{"name": "x"}, http.StatusCreated)
		if err != nil || node != "n1" {
			t.Fatalf("retry = %q, %v, want n1, the node that answered", node, err)
		}
		if got := strings.Join(hosts, ","); got != "n1:8443,n2:8443,n1:8443" {
			t.Fatalf("asked %s", got)
		}
		if got := time.Since(start); got != 2*retryEvery {
			t.Fatalf("waited %v, want %v", got, 2*retryEvery)
		}
	})
}

func TestRetry_EndsWithTheContext(t *testing.T) {
	for name, tt := range map[string]struct {
		trip roundTrip
		want string
	}{
		"never answers": {func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}, context.DeadlineExceeded.Error()},
		"never ready": {func(*http.Request) (*http.Response, error) {
			return answer(http.StatusServiceUnavailable, "not ready"), nil
		}, "status 503: not ready"},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 5*retryEvery/2)
				defer cancel()
				start := time.Now()
				_, err := retry(ctx, Options{Nodes: []string{"n1"}, AdminPort: 1}, &http.Client{Transport: tt.trip},
					http.MethodPost, "/p", nil, http.StatusOK)
				wantErr(t, err, "gave up")
				wantErr(t, err, tt.want)
				if got := time.Since(start); got != 5*retryEvery/2 {
					t.Fatalf("gave up after %v, want at the deadline", got)
				}
			})
		})
	}
}

func TestRetry_RefusesARequestItCannotBuild(t *testing.T) {
	hc := &http.Client{Transport: roundTrip(func(*http.Request) (*http.Response, error) {
		t.Error("a request was sent")
		return nil, errors.New("unexpected")
	})}
	opts := Options{Nodes: []string{"n1"}, AdminPort: 1}
	_, err := retry(t.Context(), opts, hc, http.MethodPost, "/p", make(chan int), http.StatusOK)
	wantErr(t, err, "unsupported type")
	_, err = retry(t.Context(), opts, hc, "BAD METHOD", "/p", nil, http.StatusOK)
	wantErr(t, err, "invalid method")
}
