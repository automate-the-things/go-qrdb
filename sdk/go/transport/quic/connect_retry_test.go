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

package quic

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/testutils/simnet"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// refusedCode is the application error code refusingServer closes a refused
// connection with.
const refusedCode quicgo.ApplicationErrorCode = 0x51

// listenFunc opens the QUIC listener of a test server, closed when the test
// ends.
type listenFunc func(t *testing.T, serverCfg *tls.Config) *quicgo.Listener

// serverQUICConfig is the QUIC configuration of every test server in this file.
func serverQUICConfig() *quicgo.Config {
	return &quicgo.Config{MaxIdleTimeout: 5 * time.Second}
}

// listenUDP is the listenFunc of a random local UDP port.
func listenUDP(t *testing.T, serverCfg *tls.Config) *quicgo.Listener {
	t.Helper()
	ln, err := quicgo.ListenAddr("127.0.0.1:0", serverCfg, serverQUICConfig())
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

// memNet is an in-memory network for a test whose subject is the time Connect
// takes. Such a test runs in a synctest bubble, whose clock stands still while
// any goroutine can run and moves only when all of them wait. A wait on a UDP
// socket would hold that clock for good; a wait on a memNet endpoint does not.
// Client and server are the real ones, and however slow the host is, their
// handshake spends none of the caller's bound.
type memNet struct {
	t      *testing.T
	router simnet.PerfectRouter
	// port is the last port given to an endpoint.
	port atomic.Int32
}

// newMemNet returns an empty network for the bubble t belongs to.
func newMemNet(t *testing.T) *memNet {
	return &memNet{t: t}
}

// endpoint adds an endpoint to the network and returns a QUIC transport on it,
// closed with every connection it carries when the test ends.
func (n *memNet) endpoint() *quicgo.Transport {
	addr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(n.port.Add(1))}
	conn := simnet.NewSimConn(addr, &n.router)
	tr := &quicgo.Transport{Conn: conn}
	n.t.Cleanup(func() {
		_ = tr.Close()
		_ = conn.Close()
	})
	return tr
}

// listen is the listenFunc of a new endpoint.
func (n *memNet) listen(t *testing.T, serverCfg *tls.Config) *quicgo.Listener {
	t.Helper()
	ln, err := n.endpoint().Listen(serverCfg, serverQUICConfig())
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	return ln
}

// dial takes the place of quicgo.DialAddr on a Transport under test: like it,
// it dials each connection from an endpoint of its own.
func (n *memNet) dial(ctx context.Context, addr string, tlsCfg *tls.Config, cfg *quicgo.Config) (*quicgo.Conn, error) {
	server, err := net.ResolveUDPAddr("udp", addr)
	if err != nil {
		return nil, err
	}
	return n.endpoint().Dial(ctx, server, tlsCfg, cfg)
}

// newTransport is newConnectTransport for a server on this network.
func (n *memNet) newTransport(addr string, clientCfg *tls.Config, timeout time.Duration) *Transport {
	n.t.Helper()
	tr := newConnectTransport(n.t, addr, clientCfg, timeout)
	tr.dialQUIC = n.dial
	return tr
}

// refusingServer is a QUIC listener that closes the first refuse connections
// it accepts before reading anything from them -- the shape of a server that
// sheds a connection it cannot serve yet, as pkg/api/connlimit sheds an
// over-cap peer -- and answers admin.Health on every later one.
type refusingServer struct {
	ln     *quicgo.Listener
	refuse int64

	// accepted counts the connections the server completed a handshake on.
	accepted atomic.Int64
	// refused receives one value per refused connection, after the close.
	refused chan struct{}
}

// startRefusingServer starts a refusingServer on a listener of listen and
// returns it with the client TLS config that trusts it.
func startRefusingServer(t *testing.T, listen listenFunc, refuse int64) (*refusingServer, *tls.Config) {
	t.Helper()

	serverCfg, clientCfg := e2eTLS(t)
	ln := listen(t, serverCfg)
	s := &refusingServer{ln: ln, refuse: refuse, refused: make(chan struct{}, 64)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serve()
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return s, clientCfg
}

func (s *refusingServer) serve() {
	for {
		conn, err := s.ln.Accept(context.Background())
		if err != nil {
			return
		}
		if s.accepted.Add(1) <= s.refuse {
			_ = conn.CloseWithError(refusedCode, "refused")
			select {
			case s.refused <- struct{}{}:
			default:
			}
			continue
		}
		go serveHealth(conn)
	}
}

// serveHealth answers every request on conn with a healthy admin.Health
// response until the connection closes.
func serveHealth(conn *quicgo.Conn) {
	for {
		stream, err := conn.AcceptStream(context.Background())
		if err != nil {
			return
		}
		if _, _, requestID, _, err := wire.ReadRequest(stream); err == nil {
			writeHarnessResponse(stream, requestID, wire.StatusOK, mustMarshalHealthOK())
		}
		_ = stream.Close()
	}
}

// stallingServer is a QUIC listener that, on the first stall connections it
// accepts, takes the request stream and reads the request but never answers
// it nor closes it -- the shape of a stream lost or stalled on a busy host --
// and answers admin.Health on every later connection.
type stallingServer struct {
	ln    *quicgo.Listener
	stall int64

	// accepted counts the connections the server completed a handshake on.
	accepted atomic.Int64
	// stalled receives one value per stalled request, after it is read.
	stalled chan struct{}
}

// startStallingServer starts a stallingServer on a listener of listen and
// returns it with the client TLS config that trusts it.
func startStallingServer(t *testing.T, listen listenFunc, stall int64) (*stallingServer, *tls.Config) {
	t.Helper()

	serverCfg, clientCfg := e2eTLS(t)
	ln := listen(t, serverCfg)
	s := &stallingServer{ln: ln, stall: stall, stalled: make(chan struct{}, 64)}
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.serve()
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-done
	})
	return s, clientCfg
}

func (s *stallingServer) serve() {
	for {
		conn, err := s.ln.Accept(context.Background())
		if err != nil {
			return
		}
		if s.accepted.Add(1) <= s.stall {
			go s.stallConn(conn)
			continue
		}
		go serveHealth(conn)
	}
}

// stallConn reads each request on conn and leaves its stream open and
// unanswered until the connection closes.
func (s *stallingServer) stallConn(conn *quicgo.Conn) {
	for {
		stream, err := conn.AcceptStream(context.Background())
		if err != nil {
			return
		}
		if _, _, _, _, err := wire.ReadRequest(stream); err == nil {
			select {
			case s.stalled <- struct{}{}:
			default:
			}
		}
	}
}

// TestTransport_Connect_RetriesStalledHealthProbeWithinCallerBound pins that
// a health probe the server never answers does not hold the only attempt for
// the caller's whole bound: the probe is bounded per attempt and Connect
// retries on a fresh connection, well inside the bound.
func TestTransport_Connect_RetriesStalledHealthProbeWithinCallerBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 3 * time.Second
		mem := newMemNet(t)
		srv, clientCfg := startStallingServer(t, mem.listen, 1)
		tr := mem.newTransport(srv.ln.Addr().String(), clientCfg, bound)

		start := time.Now()
		if err := tr.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v; want success on the attempt after the stalled probe", err)
		}
		elapsed := time.Since(start)
		if got := srv.accepted.Load(); got != 2 {
			t.Errorf("server accepted %d connections, want 2 (one stalled, one healthy)", got)
		}
		if got := len(srv.stalled); got != 1 {
			t.Errorf("server stalled %d probes, want 1", got)
		}
		if elapsed >= bound {
			t.Errorf("Connect took %v, want well inside the %v bound", elapsed, bound)
		}
	})
}

// TestTransport_Connect_StalledProbesSpendBoundAcrossAttempts pins that a
// server that never answers the probe is tried on more than one connection
// before the caller's bound ends, and that the bound error names the
// health-check failure of the last attempt.
func TestTransport_Connect_StalledProbesSpendBoundAcrossAttempts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem := newMemNet(t)
		srv, clientCfg := startStallingServer(t, mem.listen, 1<<30)
		tr := mem.newTransport(srv.ln.Addr().String(), clientCfg, 1500*time.Millisecond)

		err := tr.Connect(context.Background())
		var connErr *transport.ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("Connect: %v (%T); want *transport.ConnectionError", err, err)
		}
		var bound *connectBoundError
		if !errors.As(connErr, &bound) {
			t.Fatalf("Connect: %v; want a *transport.ConnectionError wrapping a *connectBoundError", err)
		}
		if bound.Attempts < 2 {
			t.Errorf("Attempts = %d, want >= 2", bound.Attempts)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("errors.Is(err, context.DeadlineExceeded) = false for %v", err)
		}
		var health *healthCheckError
		if !errors.As(bound.Last, &health) {
			t.Errorf("Last = %v; want the health-check failure", bound.Last)
		}
	})
}

// TestProbeBound pins the per-attempt probe bound: connectProbeTimeout or a
// third of the time left, whichever is shorter. A context with no deadline is
// never passed to probeBound: connectOnce then probes under the caller's
// context unchanged.
func TestProbeBound(t *testing.T) {
	for _, tc := range []struct {
		name string
		left time.Duration
		want time.Duration
	}{
		{"30 s left", 30 * time.Second, connectProbeTimeout},
		{"3 s left", 3 * time.Second, time.Second},
		{"none left", 0, 0},
		{"past the deadline", -3 * time.Second, -time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), tc.left)
				defer cancel()
				if got := probeBound(ctx); got != tc.want {
					t.Errorf("probeBound = %v, want %v", got, tc.want)
				}
			})
		})
	}
}

// newConnectTransport builds a transport for addr with the given configured
// timeout, closed when the test ends.
func newConnectTransport(t *testing.T, addr string, clientCfg *tls.Config, timeout time.Duration) *Transport {
	t.Helper()
	tr, err := New(
		transport.WithAddress(addr),
		transport.WithTLSConfig(clientCfg),
		transport.WithTimeout(timeout),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

// TestTransport_Connect_RetriesRefusedAttemptWithinCallerBound pins that a
// connect whose first attempt fails is not the end of Connect: the next
// attempt, inside the caller's bound, reaches the server and passes the
// health check.
func TestTransport_Connect_RetriesRefusedAttemptWithinCallerBound(t *testing.T) {
	srv, clientCfg := startRefusingServer(t, listenUDP, 1)
	tr := newConnectTransport(t, srv.ln.Addr().String(), clientCfg, time.Minute)

	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v; want success on the attempt after the refused one", err)
	}
	if got := srv.accepted.Load(); got != 2 {
		t.Errorf("server accepted %d connections, want 2 (one refused, one healthy)", got)
	}
	if !tr.Healthy(context.Background()) {
		t.Error("Healthy after Connect = false, want true")
	}
}

// TestTransport_Connect_RetriesUntilRefusalsStop pins that Connect keeps
// retrying, with backoff, for as long as the caller's bound allows.
func TestTransport_Connect_RetriesUntilRefusalsStop(t *testing.T) {
	srv, clientCfg := startRefusingServer(t, listenUDP, 3)
	tr := newConnectTransport(t, srv.ln.Addr().String(), clientCfg, time.Minute)

	if err := tr.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v; want success after three refused attempts", err)
	}
	if got := srv.accepted.Load(); got != 4 {
		t.Errorf("server accepted %d connections, want 4", got)
	}
}

// TestTransport_Connect_GivesUpWhenCallerBoundIsSpent pins that the bound on
// Connect is the caller's configured timeout: with every attempt refused,
// Connect fails with a typed connection error carrying the deadline once that
// timeout is spent, having retried meanwhile.
func TestTransport_Connect_GivesUpWhenCallerBoundIsSpent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 500 * time.Millisecond
		mem := newMemNet(t)
		srv, clientCfg := startRefusingServer(t, mem.listen, 1<<30)
		tr := mem.newTransport(srv.ln.Addr().String(), clientCfg, bound)

		start := time.Now()
		err := tr.Connect(context.Background())
		elapsed := time.Since(start)

		var connErr *transport.ConnectionError
		if !errors.As(err, &connErr) {
			t.Fatalf("Connect error = %T (%v), want *transport.ConnectionError", err, err)
		}
		// connErr and not err: the last attempt's failure, which err carries
		// too, is a ConnectionError of its own, without the deadline.
		if !errors.Is(connErr, context.DeadlineExceeded) {
			t.Errorf("Connect error = %v, want it to wrap context.DeadlineExceeded", err)
		}
		var appErr *quicgo.ApplicationError
		if !errors.As(err, &appErr) || appErr.ErrorCode != refusedCode {
			t.Errorf("Connect error = %v, want it to carry the last attempt's refusal", err)
		}
		if elapsed != bound {
			t.Errorf("Connect returned after %v, want the caller's %v bound", elapsed, bound)
		}
		if got := srv.accepted.Load(); got < 2 {
			t.Errorf("server accepted %d connections, want at least 2 (Connect retries)", got)
		}
	})
}

// TestTransport_Connect_HonoursCallerContextDeadline pins that an SDK caller's
// context deadline bounds Connect when it is shorter than the configured
// timeout.
func TestTransport_Connect_HonoursCallerContextDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const bound = 300 * time.Millisecond
		mem := newMemNet(t)
		srv, clientCfg := startRefusingServer(t, mem.listen, 1<<30)
		tr := mem.newTransport(srv.ln.Addr().String(), clientCfg, time.Hour)

		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), bound)
		defer cancel()
		err := tr.Connect(ctx)
		elapsed := time.Since(start)

		var connErr *transport.ConnectionError
		if !errors.As(err, &connErr) || !errors.Is(connErr, context.DeadlineExceeded) {
			t.Fatalf("Connect error = %v, want a *transport.ConnectionError wrapping context.DeadlineExceeded", err)
		}
		if elapsed != bound {
			t.Errorf("Connect returned after %v, want the caller's %v deadline", elapsed, bound)
		}
	})
}

// TestTransport_Connect_StopsOnCancellation pins that cancelling the caller's
// context ends the retry loop with the cancellation, not the deadline.
func TestTransport_Connect_StopsOnCancellation(t *testing.T) {
	srv, clientCfg := startRefusingServer(t, listenUDP, 1<<30)
	tr := newConnectTransport(t, srv.ln.Addr().String(), clientCfg, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		<-srv.refused
		cancel()
	}()

	err := tr.Connect(ctx)
	var connErr *transport.ConnectionError
	if !errors.As(err, &connErr) || !errors.Is(err, context.Canceled) {
		t.Fatalf("Connect error = %v, want a *transport.ConnectionError wrapping context.Canceled", err)
	}
}

// TestTransport_Connect_SingleAttemptWithoutBound pins that Connect never
// loops unbounded: with no configured timeout and no caller deadline there
// is no bound to retry within, so one failed attempt is the answer.
func TestTransport_Connect_SingleAttemptWithoutBound(t *testing.T) {
	srv, clientCfg := startRefusingServer(t, listenUDP, 1<<30)
	tr := newConnectTransport(t, srv.ln.Addr().String(), clientCfg, 0)

	err := tr.Connect(context.Background())
	var connErr *transport.ConnectionError
	if !errors.As(err, &connErr) {
		t.Fatalf("Connect error = %T (%v), want *transport.ConnectionError", err, err)
	}
	if got := srv.accepted.Load(); got != 1 {
		t.Errorf("server accepted %d connections, want 1 (no retry without a bound)", got)
	}
}

// TestTransport_Connect_UntrustedServerIsNotRetried pins that a failure no
// retry can cure -- the server's certificate does not verify -- ends Connect
// at once instead of spending the caller's bound.
func TestTransport_Connect_UntrustedServerIsNotRetried(t *testing.T) {
	srv, clientCfg := startRefusingServer(t, listenUDP, 0)
	untrusting := clientCfg.Clone()
	untrusting.RootCAs = x509.NewCertPool()
	tr := newConnectTransport(t, srv.ln.Addr().String(), untrusting, time.Hour)

	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	err := tr.Connect(ctx)

	var verifyErr *tls.CertificateVerificationError
	if !errors.As(err, &verifyErr) {
		t.Fatalf("Connect error = %v, want it to carry *tls.CertificateVerificationError", err)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Connect error = %v, want no deadline: verification failure is not retried", err)
	}
}

// unfiredDeadlineContext is a context whose deadline has passed but whose
// timer has not fired yet: Err is still nil, the state a stream deadline set
// from the same instant can leave the caller's bound in.
type unfiredDeadlineContext struct {
	context.Context
	deadline time.Time
}

// Deadline returns the passed deadline.
func (c unfiredDeadlineContext) Deadline() (time.Time, bool) {
	return c.deadline, true
}

// TestBoundSpent_DeadlinePassedBeforeTimerFires pins that an attempt ending
// at the bound's deadline counts as cut short by it even before the context's
// own timer fires, so Connect keeps the earlier attempt's failure.
func TestBoundSpent_DeadlinePassedBeforeTimerFires(t *testing.T) {
	ctx := unfiredDeadlineContext{Context: context.Background(), deadline: time.Now()}
	if ctx.Err() != nil {
		t.Fatalf("ctx.Err() = %v, want nil (timer not fired)", ctx.Err())
	}
	if !boundSpent(ctx) {
		t.Error("boundSpent = false for a passed deadline, want true")
	}
}

// TestBoundSpent_DoneContext pins that a canceled or expired bound is spent.
func TestBoundSpent_DoneContext(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()

	for name, ctx := range map[string]context.Context{"canceled": canceled, "expired": expired} {
		if !boundSpent(ctx) {
			t.Errorf("%s: boundSpent = false, want true", name)
		}
	}
}

// TestBoundSpent_LiveBound pins that a bound with time left, or no bound at
// all, is not spent: Connect records such an attempt's failure as the last.
func TestBoundSpent_LiveBound(t *testing.T) {
	live, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()

	for name, ctx := range map[string]context.Context{"live": live, "unbounded": context.Background()} {
		if boundSpent(ctx) {
			t.Errorf("%s: boundSpent = true, want false", name)
		}
	}
}
