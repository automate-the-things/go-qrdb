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

package quic

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/apimodule"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/rbac"
)

// errSeamWrite is the failure of a memStream whose write budget is spent.
var errSeamWrite = errors.New("stream write refused")

// memPeer is a streamPeer with no connection behind it.
type memPeer struct {
	state tls.ConnectionState
	addr  net.Addr
}

func (p memPeer) TLSState() tls.ConnectionState { return p.state }
func (p memPeer) RemoteAddr() net.Addr          { return p.addr }

// memStream is a servedStream in memory: it reads one request frame and the
// client's end of stream, and keeps what the server did to it.
type memStream struct {
	in     *bytes.Reader
	ctx    context.Context
	cancel context.CancelFunc

	mu sync.Mutex
	// writes is how many more writes succeed; negative is no limit.
	writes       int
	out          bytes.Buffer
	closed       bool
	readBounded  bool
	readCancels  []uint64
	writeCancels []uint64
}

// newMemStream returns a stream carrying one request for method.
func newMemStream(t *testing.T, method string, requestID uint64, payload []byte) *memStream {
	t.Helper()
	var frame bytes.Buffer
	if err := wire.WriteRequest(&frame, method, "", requestID, payload); err != nil {
		t.Fatalf("write request: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &memStream{in: bytes.NewReader(frame.Bytes()), ctx: ctx, cancel: cancel, writes: -1}
}

func (m *memStream) Read(p []byte) (int, error) { return m.in.Read(p) }

func (m *memStream) Write(p []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.writes == 0 {
		return 0, errSeamWrite
	}
	m.writes--
	return m.out.Write(p)
}

func (m *memStream) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.cancel()
	return nil
}

func (m *memStream) CancelRead(code uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readCancels = append(m.readCancels, code)
}

func (m *memStream) CancelWrite(code uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.writeCancels = append(m.writeCancels, code)
	m.cancel()
}

func (m *memStream) SetReadDeadline(time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.readBounded = true
	return nil
}

func (m *memStream) SetWriteDeadline(time.Time) error { return nil }

func (m *memStream) Context() context.Context { return m.ctx }

// frames decodes every response frame the server wrote.
func (m *memStream) frames(t *testing.T) []streamFrame {
	t.Helper()
	m.mu.Lock()
	defer m.mu.Unlock()
	r := bytes.NewReader(m.out.Bytes())
	var frames []streamFrame
	for {
		id, st, body, err := wire.ReadResponse(r)
		if errors.Is(err, io.EOF) {
			return frames
		}
		if err != nil {
			t.Fatalf("read frame %d: %v", len(frames), err)
		}
		frames = append(frames, streamFrame{id: id, status: st, payload: body})
	}
}

// serveMem runs handleStream on stream as handleConnection does, returning
// when it has.
func serveMem(srv *Server, peer memPeer, stream *memStream) {
	srv.wg.Add(1)
	srv.streamWG.Add(1)
	srv.handleStream(peer, stream)
}

// TestHandleStream_ServesThroughTheSeam: handleStream serves a request on a
// peer and a stream that are not quic-go's, with the authentication, the SO
// gate and the stream endings a listener's stream gets.
func TestHandleStream_ServesThroughTheSeam(t *testing.T) {
	addr := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 7), Port: 4433}

	t.Run("authentication and the SO gate read the peer", func(t *testing.T) {
		tlsCfg, _ := generateCredentialE2ETLS(t)
		leaf, err := x509.ParseCertificate(tlsCfg.Certificates[0].Certificate[0])
		if err != nil {
			t.Fatalf("parse certificate: %v", err)
		}
		withCert := tls.ConnectionState{HandshakeComplete: true, PeerCertificates: []*x509.Certificate{leaf}}

		for _, tc := range []struct {
			name   string
			state  tls.ConnectionState
			pin    string
			status uint16
			served bool
		}{
			{"certificate and PIN are served", withCert, soTestPIN, wire.StatusOK, true},
			{"no PIN is refused", withCert, "", wire.StatusUnauthenticated, false},
			{"no certificate is refused", tls.ConnectionState{HandshakeComplete: true}, soTestPIN, wire.StatusUnauthenticated, false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				caller := authtest.NewFixedAuthenticator(authtest.SOIdentity(soTestTenant, "officer"))
				roles := authtest.BuiltInRoles(t, soTestTenant)
				srv := newTestServer(&mockKVService{}, &mockAdminService{},
					WithAuthMiddleware(authmw.New(rbac.New(roles), authmw.WithRoleResolver(roles),
						authmw.WithAuthenticator(caller), authmw.WithUserService(caller.Users()))),
					WithSOGate(authmw.NewSOGate(roles, authtest.SOVerifier(t, soTestPIN, soTestTenant),
						audit.NewRingBuffer(64), audit.FailClosed, nil)))
				var served bool
				var gotAddr string
				var gotCerts []*x509.Certificate
				srv.handlers["barrier.RekeyStart"] = func(ctx context.Context, _ []byte) ([]byte, error) {
					served = true
					gotAddr, _ = auth.RemoteAddrFromContext(ctx)
					if state := auth.TLSStateFromContext(ctx); state != nil {
						gotCerts = state.PeerCertificates
					}
					return []byte("answer"), nil
				}
				payload, err := proto.Marshal(&pb.BarrierRekeyStartRequest{Domain: "unseal", Threshold: 2, SoPin: tc.pin})
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				stream := newMemStream(t, "barrier.RekeyStart", 11, payload)
				serveMem(srv, memPeer{state: tc.state, addr: addr}, stream)

				frames := stream.frames(t)
				if len(frames) != 1 || frames[0].id != 11 || frames[0].status != tc.status {
					t.Fatalf("frames = %+v, want one %s frame for request 11", frames, wire.StatusName(tc.status))
				}
				if served != tc.served {
					t.Fatalf("handler ran = %v, want %v", served, tc.served)
				}
				if !stream.closed || !stream.readBounded {
					t.Fatalf("closed = %v, acknowledgement wait bounded = %v, want both", stream.closed, stream.readBounded)
				}
				if !tc.served {
					return
				}
				if string(frames[0].payload) != "answer" {
					t.Fatalf("payload = %q, want the handler's", frames[0].payload)
				}
				if gotAddr != addr.String() {
					t.Fatalf("handler saw remote address %q, want %q", gotAddr, addr)
				}
				if len(gotCerts) != 1 || !gotCerts[0].Equal(leaf) {
					t.Fatal("handler did not see the peer's certificate")
				}
			})
		}
	})

	t.Run("a module stream", func(t *testing.T) {
		moduleServer := func(count int) *Server {
			var called atomic.Bool
			return newTestServer(&mockKVService{}, &mockAdminService{},
				WithServiceModules([]apimodule.ServiceModule{
					&grpcModule{desc: streamingDesc(count, nil, &called), impl: struct{}{}},
				}))
		}

		t.Run("delivers its messages in order", func(t *testing.T) {
			stream := newMemStream(t, moduleWatchMethod, 5, nil)
			serveMem(moduleServer(3), memPeer{addr: addr}, stream)
			frames := stream.frames(t)
			if len(frames) != 3 {
				t.Fatalf("got %d frames, want 3", len(frames))
			}
			for i, f := range frames {
				var resp pb.WatchResponse
				if err := proto.Unmarshal(f.payload, &resp); err != nil {
					t.Fatalf("unmarshal frame %d: %v", i, err)
				}
				if f.id != 5 || f.status != wire.StatusOK || resp.GetRevision() != int64(i+1) {
					t.Fatalf("frame %d = (id %d, %s, message %d)", i, f.id, wire.StatusName(f.status), resp.GetRevision())
				}
			}
			if !stream.closed || len(stream.writeCancels) != 0 {
				t.Fatalf("closed = %v, resets = %v, want a clean end", stream.closed, stream.writeCancels)
			}
		})

		t.Run("is reset when a message cannot be written", func(t *testing.T) {
			stream := newMemStream(t, moduleWatchMethod, 5, nil)
			stream.writes = 0
			serveMem(moduleServer(3), memPeer{addr: addr}, stream)
			want := []uint64{moduleStreamAbortCode}
			if !slices.Equal(stream.writeCancels, want) || !slices.Equal(stream.readCancels, want) {
				t.Fatalf("resets = write %v, read %v, want %v on both halves", stream.writeCancels, stream.readCancels, want)
			}
		})
	})
}
