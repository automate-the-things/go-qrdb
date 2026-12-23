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

package rest

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/qlogwriter"
	"github.com/quic-go/quic-go/quicvarint"
	"github.com/quic-go/quic-go/testutils/simnet"

	"github.com/jeremyhahn/go-qrdb/internal/webtransport"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// The WebTransport library contract (row webtransport-upstream, #1688):
// each behaviour a patch in internal/webtransport adds, driven through a
// started REST server by the raw peer of webtransport_rawpeer_test.go, so
// the tests run unchanged against the in-tree copy and against an upstream
// release. internal/webtransport/README.md names the patch each test holds.

// wtContractTimeout bounds every wait: a regression fails, it never hangs.
const wtContractTimeout = 10 * time.Second

// wtAcceptErrHandler is a session handler that calls AcceptStream once and
// reports the error it returns: the way a handler learns the session ended.
func wtAcceptErrHandler() (WebTransportHandler, <-chan error) {
	errs := make(chan error, 4)
	return func(sess *WebTransportSession, _ *auth.Identity, _ string) {
		ctx, cancel := context.WithTimeout(sess.Context(), wtContractTimeout)
		defer cancel()
		str, err := sess.AcceptStream(ctx)
		if err == nil {
			str.CancelRead(0)
			str.CancelWrite(0)
			err = errors.New("AcceptStream returned a stream")
		}
		errs <- err
	}, errs
}

// wantSessionError fails t unless err is the session error a remote close
// with code and msg gives.
func wantSessionError(t *testing.T, err error, code WebTransportSessionErrorCode, msg string) {
	t.Helper()
	sessErr, ok := errors.AsType[*WebTransportSessionError](err)
	if !ok || !sessErr.Remote || sessErr.ErrorCode != code || sessErr.Message != msg {
		t.Fatalf("the handler's session ended with %v; want a remote WebTransportSessionError code %d message of %d bytes", err, code, len(msg))
	}
}

func recvErr(t *testing.T, errs <-chan error) error {
	t.Helper()
	select {
	case err := <-errs:
		return err
	case <-time.After(wtContractTimeout):
		t.Fatal("the handler never returned")
		return nil
	}
}

// Patch 2: a stream for a session that is not established is buffered
// until a deadline the first such stream sets, and later ones do not move
// it; a stream for a session that just closed is reset at once.
func TestWebTransportLibrary_BufferingDeadlineNotExtended(t *testing.T) {
	t.Run("deadline set by the first stream", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			const settle = 10 * time.Millisecond
			const streams = 4

			n := &simnet.Simnet{Router: &simnet.PerfectRouter{}}
			link := simnet.NodeBiDiLinkSettings{Latency: time.Millisecond}
			clientPC := n.NewEndpoint(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9011}, link)
			serverPC := n.NewEndpoint(&net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9012}, link)
			defer func() {
				_ = clientPC.Close()
				_ = serverPC.Close()
				_ = n.Close()
			}()

			tlsCfg, pool := generateTestTLSConfig(t)
			ln, err := quic.ListenEarly(serverPC, http3.ConfigureTLSConfig(tlsCfg), http3QUICConfig(true))
			if err != nil {
				t.Fatalf("ListenEarly: %v", err)
			}
			wt := newWebTransportServer(&http3.Server{Handler: http.NotFoundHandler(), QUICConfig: http3QUICConfig(true)})
			go func() { _ = wt.serveListener(ln) }()
			defer func() {
				_ = wt.close()
				_ = ln.Close()
			}()

			trace := &stopSendingTrace{codes: map[quic.StreamID]quic.StreamErrorCode{}}
			ctx := t.Context()
			conn, err := quic.Dial(ctx, clientPC, serverPC.LocalAddr(), wtClientTLS(pool), &quic.Config{
				EnableDatagrams:                  true,
				EnableStreamResetPartialDelivery: true,
				Tracer: func(context.Context, bool, quic.ConnectionID) qlogwriter.Trace {
					return trace
				},
			})
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer func() { _ = conn.CloseWithError(0, "") }()

			// A unidirectional stream for session 4, never CONNECTed, with
			// one unread byte so a rejection is a STOP_SENDING.
			data := append(quicvarint.Append(quicvarint.Append(nil, wtUniStreamType), 4), 0)
			start := time.Now()
			for i := range streams {
				time.Sleep(time.Until(start.Add(time.Duration(i) * time.Second)))
				str, err := conn.OpenUniStreamSync(ctx)
				if err != nil {
					t.Fatalf("OpenUniStreamSync: %v", err)
				}
				if _, err := str.Write(data); err != nil {
					t.Fatalf("write: %v", err)
				}
			}

			time.Sleep(time.Until(start.Add(webTransportHandshakeTimeout - settle)))
			synctest.Wait()
			if got := trace.rejected(t); got != 0 {
				t.Fatalf("%d streams rejected before the first stream's deadline, want 0", got)
			}
			time.Sleep(2 * settle)
			synctest.Wait()
			if got := trace.rejected(t); got != streams {
				t.Fatalf("%d streams rejected %v after the first was sent, want all %d: a later stream extended the deadline",
					got, webTransportHandshakeTimeout+settle, streams)
			}
		})
	})

	t.Run("session that just closed", func(t *testing.T) {
		h, errs := wtAcceptErrHandler()
		srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, h))
		p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
		p.finConnect()
		if fin, code := p.readConnectEnd(wtContractTimeout); !fin {
			t.Fatalf("the server reset the CONNECT stream with %#x, want a FIN", code)
		}
		_ = recvErr(t, errs)

		str := p.openStream(t.Context(), true, p.sessionID())
		// Well inside the buffering deadline: the closed session's stream
		// must not wait for it.
		code, ok := stopSendingCode(str, webTransportHandshakeTimeout/2)
		if !ok || code != wtBufferedStreamRejected {
			t.Fatalf("stream for the closed session: STOP_SENDING %#x (%v); want WT_BUFFERED_STREAM_REJECTED at once", code, ok)
		}
	})
}

// Patch 3: without flow control at most webTransportMaxPendingStreams
// streams wait to be accepted, the next is reset with
// WT_BUFFERED_STREAM_REJECTED, and the session stays up.
//
// The streams are bidirectional: the HTTP/3 listener's QUIC limit of 100
// unidirectional streams, one of them the peer's control stream, stops a
// peer before it reaches the 101st unidirectional one.
func TestWebTransportLibrary_AcceptQueueBounded(t *testing.T) {
	handler := func(sess *WebTransportSession, _ *auth.Identity, _ string) {
		// Never accepts a stream; echoes datagrams.
		for {
			b, err := sess.ReceiveDatagram(sess.Context())
			if err != nil {
				return
			}
			_ = sess.SendDatagram(b)
		}
	}
	srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, handler))
	p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), wtContractTimeout)
	defer cancel()

	// The server reads stream headers concurrently, so whichever of the
	// webTransportMaxPendingStreams+1 streams is added last is the one
	// refused: exactly one, with WT_BUFFERED_STREAM_REJECTED.
	streams := make([]quicSendStream, 0, webTransportMaxPendingStreams+1)
	for range webTransportMaxPendingStreams + 1 {
		streams = append(streams, p.openStream(ctx, false, p.sessionID()))
	}
	var stopped []quicSendStream
	for len(stopped) == 0 {
		select {
		case <-ctx.Done():
			t.Fatalf("none of %d streams was stopped; want the one past the bound", len(streams))
		case <-time.After(10 * time.Millisecond):
		}
		for _, str := range streams {
			if str.Context().Err() != nil {
				stopped = append(stopped, str)
			}
		}
	}
	if code, ok := stopSendingCode(stopped[0], wtContractTimeout); !ok || code != wtBufferedStreamRejected {
		t.Fatalf("STOP_SENDING %#x (%v); want WT_BUFFERED_STREAM_REJECTED", code, ok)
	}

	// The session is still up: a datagram round-trips.
	ping := []byte("datagram")
	got := make(chan []byte, 1)
	go func() {
		b, err := p.connect.ReceiveDatagram(ctx)
		if err == nil {
			got <- b
		}
	}()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		if err := p.connect.SendDatagram(ping); err != nil {
			t.Fatalf("SendDatagram: %v", err)
		}
		select {
		case b := <-got:
			if !bytes.Equal(b, ping) {
				t.Fatalf("datagram echo %q, want %q", b, ping)
			}
			n := 0
			for _, str := range streams {
				if str.Context().Err() != nil {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("%d streams stopped, want only the one past the bound of %d", n, webTransportMaxPendingStreams)
			}
			return
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal("no datagram came back: the session did not stay up")
		}
	}
}

// Patch 3: with flow control negotiated, a stream past the session's
// WT_MAX_STREAMS limit closes the session with WT_FLOW_CONTROL_ERROR.
func TestWebTransportLibrary_StreamLimitExceededClosesSession(t *testing.T) {
	causes := make(chan error, 1)
	handler := func(sess *WebTransportSession, _ *auth.Identity, _ string) {
		<-sess.Context().Done()
		// A closed session refuses OpenStream with its close error.
		_, err := sess.OpenStream()
		causes <- err
	}
	srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, handler))
	p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{flowControl: true, initialMaxStreamsBidi: 1})
	ctx, cancel := context.WithTimeout(t.Context(), wtContractTimeout)
	defer cancel()
	for range webTransportMaxPendingStreams + 1 {
		p.openStream(ctx, false, p.sessionID())
	}
	fin, code := p.readConnectEnd(wtContractTimeout)
	if fin {
		t.Fatal("CONNECT stream ended with a FIN; want the session closed with a reset")
	}
	select {
	case cause := <-causes:
		var h3Err *http3.Error
		if !errors.As(cause, &h3Err) || h3Err.ErrorCode != http3.ErrCode(wtFlowControlError) {
			t.Fatalf("session closed with %v; want WT_FLOW_CONTROL_ERROR", cause)
		}
	case <-time.After(wtContractTimeout):
		t.Fatal("the handler's session never closed")
	}
	// The peer reads the session's own code on the CONNECT stream reset,
	// never WT_SESSION_GONE: the copy's close race (docs/plans/1688.md,
	// "Found in slice 1") is fixed by patch 9's close order.
	if code != wtFlowControlError {
		t.Fatalf("CONNECT stream reset with %#x; want WT_FLOW_CONTROL_ERROR (%#x)", code, wtFlowControlError)
	}
}

// Patch 7: two handler goroutines blocked in AcceptStream are each woken
// when the peer opens two streams.
// Patch 9: a clean FIN on the CONNECT stream is a remote close with code 0
// and an empty message, answered with a FIN.
func TestWebTransportLibrary_ConnectFINIsCleanClose(t *testing.T) {
	h, errs := wtAcceptErrHandler()
	srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, h))
	p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
	p.finConnect()
	if fin, code := p.readConnectEnd(wtContractTimeout); !fin {
		t.Fatalf("the server reset the CONNECT stream with %#x, want a FIN", code)
	}
	wantSessionError(t, recvErr(t, errs), 0, "")
}

// Patch 9: a FIN inside a capsule, and a known capsule whose body ends
// before its field, each end the session with H3_DATAGRAM_ERROR.
func TestWebTransportLibrary_FINInsideCapsuleIsAnError(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bytes []byte
		fin   bool
	}{
		// An unknown capsule type declaring 8 body bytes; 2 sent, then FIN.
		{"FIN inside a capsule", append(quicvarint.Append(quicvarint.Append(nil, 0x29), 8), 1, 2), true},
		// WT_CLOSE_SESSION whose 2-byte body ends inside its 4-byte code.
		{"capsule shorter than its field", append(quicvarint.Append(quicvarint.Append(nil, wtCloseSessionCapsule), 2), 0, 0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each subtest has its own server, so a handler error is its own.
			h, errs := wtAcceptErrHandler()
			srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, h))
			p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
			p.writeConnect(tc.bytes)
			if tc.fin {
				p.finConnect()
			}
			if fin, code := p.readConnectEnd(wtContractTimeout); fin || code != uint64(http3.ErrCodeDatagramError) {
				t.Fatalf("CONNECT stream ended with FIN %v, reset %#x; want a reset with H3_DATAGRAM_ERROR", fin, code)
			}
			_ = recvErr(t, errs)
		})
	}
}

// Patch 10: a WT_CLOSE_SESSION message over 1024 bytes or not UTF-8 ends the
// session with H3_MESSAGE_ERROR; a 1024-byte one closes it with that
// message.
func TestWebTransportLibrary_CloseSessionMessageValidated(t *testing.T) {
	for _, tc := range []struct {
		name string
		msg  []byte
	}{
		{"1025 bytes", bytes.Repeat([]byte("a"), 1025)},
		{"not UTF-8", []byte{0xff, 0xfe}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each subtest has its own server, so a handler error is its own.
			h, errs := wtAcceptErrHandler()
			srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, h))
			p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
			// No FIN: the server refuses on the capsule alone, and may stop
			// the CONNECT stream before a FIN could be sent.
			p.writeCapsule(wtCloseSessionCapsule, closeSessionCapsuleBody(7, tc.msg))
			if fin, code := p.readConnectEnd(wtContractTimeout); fin || code != uint64(http3.ErrCodeMessageError) {
				t.Fatalf("CONNECT stream ended with FIN %v, reset %#x; want a reset with H3_MESSAGE_ERROR", fin, code)
			}
			_ = recvErr(t, errs)
		})
	}
	t.Run("1024 bytes", func(t *testing.T) {
		h, errs := wtAcceptErrHandler()
		srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, h))
		msg := string(bytes.Repeat([]byte("a"), 1024))
		p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
		p.writeCapsule(wtCloseSessionCapsule, closeSessionCapsuleBody(7, []byte(msg)))
		p.finConnect()
		wantSessionError(t, recvErr(t, errs), 7, msg)
	})
}

// TestWebTransportLibrary_StreamCreditReturned guards the QUIC stream credit
// of a listener with a handler: on one connection, more plain HTTP/3
// requests and, in one session, more WebTransport streams than the
// listener's MaxIncomingStreams (1000) each complete one after another. A
// stream whose credit is never returned to the peer stalls the test at its
// deadline.
func TestWebTransportLibrary_StreamCreditReturned(t *testing.T) {
	const n = 1100
	handler := func(sess *WebTransportSession, _ *auth.Identity, _ string) {
		for {
			str, err := sess.AcceptStream(sess.Context())
			if err != nil {
				return
			}
			_, _ = io.Copy(str, str)
			_ = str.Close()
		}
	}
	srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, handler))
	p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
	ctx, cancel := context.WithTimeout(t.Context(), 6*wtContractTimeout)
	defer cancel()

	for i := range n {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+srv.Addr()+"/health", nil)
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Authorization", "Bearer good")
		rsp, err := p.cc.RoundTrip(req)
		if err != nil {
			t.Fatalf("request %d of %d on one connection: %v", i+1, n, err)
		}
		_, _ = io.Copy(io.Discard, rsp.Body)
		_ = rsp.Body.Close()
	}

	payload := []byte("credit")
	for i := range n {
		str := p.openStream(ctx, false, p.sessionID())
		bidi, ok := str.(*quic.Stream)
		if !ok {
			t.Fatalf("stream %d: a bidirectional stream is %T", i+1, str)
		}
		if _, err := bidi.Write(payload); err != nil {
			t.Fatalf("stream %d of %d: write: %v", i+1, n, err)
		}
		if err := bidi.Close(); err != nil {
			t.Fatalf("stream %d of %d: close: %v", i+1, n, err)
		}
		got, err := io.ReadAll(bidi)
		if err != nil {
			t.Fatalf("stream %d of %d in one session: read the echo: %v", i+1, n, err)
		}
		// openStream sends one zero byte after the stream header.
		if want := append([]byte{0}, payload...); !bytes.Equal(got, want) {
			t.Fatalf("stream %d: echo %q, want %q", i+1, got, want)
		}
	}
}

// wtStreamLimitReached reports whether err is the library's "peer's stream
// limit reached" error, returned as a value or as a pointer.
func wtStreamLimitReached(err error) bool {
	if _, ok := errors.AsType[webtransport.StreamLimitReachedError](err); ok {
		return true
	}
	_, ok := errors.AsType[*webtransport.StreamLimitReachedError](err)
	return ok
}

// wtStillBlocked fails t if done fires within a short settle: the call it
// tracks must be blocked before the test acts on it.
func wtStillBlocked[T any](t *testing.T, done <-chan T, what string) {
	t.Helper()
	select {
	case v := <-done:
		t.Fatalf("%s returned %v before the test released it", what, v)
	case <-time.After(200 * time.Millisecond):
	}
}

// wantLocalStreamError fails t unless err is the local stream error code
// gives.
func wantLocalStreamError(t *testing.T, err error, code WebTransportStreamErrorCode, what string) {
	t.Helper()
	strErr, ok := errors.AsType[*WebTransportStreamError](err)
	if !ok || strErr.Remote || strErr.ErrorCode != code {
		t.Fatalf("%s returned %v; want the local WebTransportStreamError code %d", what, err, code)
	}
}

// Patch 4: at the peer's stream limit OpenStream queues WT_STREAMS_BLOCKED
// without holding the lock a session close needs. The peer raises its
// limit one stream at a time and reads nothing on the CONNECT stream, so
// every OpenStream at the new limit queues one more capsule until the
// queue is full; that OpenStream closes the session with H3_EXCESSIVE_LOAD
// instead of deadlocking on its own lock, and CloseWithError returns.
func TestWebTransportLibrary_OpenStreamAtPeerLimitDoesNotDeadlock(t *testing.T) {
	const maxCapsules = 4096 // the copy's maxQueuedOutgoingCapsules
	ended := make(chan error, 1)
	closed := make(chan struct{})
	handler := func(sess *WebTransportSession, _ *auth.Identity, _ string) {
		var err error
		for {
			var str *webtransportStream
			if str, err = sess.OpenStream(); err == nil {
				str.CancelWrite(0)
				str.CancelRead(0)
				continue
			}
			if !wtStreamLimitReached(err) {
				break
			}
			if sess.Context().Err() != nil {
				break
			}
			time.Sleep(50 * time.Microsecond)
		}
		ended <- err
		_ = sess.CloseWithError(0, "")
		close(closed)
	}
	srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, handler))
	// No WebTransport stream credit to start with, a one-byte stream window
	// so the server's capsule writer stalls on the unread CONNECT stream,
	// and room for every stream the handler opens.
	p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{
		flowControl: true, initialMaxStreamsBidi: 0, streamWindow: 1, maxIncomingStreams: 2 * maxCapsules,
	})
	// Raise the limit one stream at a time; each new stream shows the
	// handler reached the limit before, so a WT_STREAMS_BLOCKED was queued.
	// Each step has its own wtContractTimeout: a step that sees neither a
	// stream nor the handler's end is the deadlock, while a slow run (the
	// race detector on a loaded runner) that keeps making progress is not.
	step := time.NewTimer(wtContractTimeout)
	defer step.Stop()
	for limit := uint64(1); limit <= 2*maxCapsules; limit++ {
		// The OpenStream that fills the queue runs right after the one
		// that opened the last stream taken below, so the session's close
		// (STOP_SENDING H3_EXCESSIVE_LOAD on the CONNECT stream) can reach
		// the peer before this write. That close is the end under test:
		// the checks after the loop still require OpenStream to return the
		// close, CloseWithError to return and the CONNECT stream to be
		// reset with H3_EXCESSIVE_LOAD. Any other write error fails here.
		if err := p.tryWriteCapsule(0x190b4d3f, quicvarint.Append(nil, limit)); err != nil { // WT_MAX_STREAMS (bidi)
			if code, ok := wtResetCode(err); !ok || code != uint64(http3.ErrCodeExcessiveLoad) {
				t.Fatalf("write on the CONNECT stream at limit %d: %v; want it to succeed or meet the session's H3_EXCESSIVE_LOAD close", limit, err)
			}
			break
		}
		step.Reset(wtContractTimeout)
		select {
		case str := <-p.bidi:
			str.CancelRead(0)
			str.CancelWrite(0)
			continue
		case err := <-ended:
			ended <- err
		case <-step.C:
			t.Fatalf("at limit %d no stream came and OpenStream never returned: the session is deadlocked", limit)
		}
		break
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*wtContractTimeout)
	defer cancel()
	select {
	case err := <-ended:
		if wtStreamLimitReached(err) || err == nil {
			t.Fatalf("OpenStream ended with %v; want the session closed by the full capsule queue", err)
		}
	case <-ctx.Done():
		t.Fatal("OpenStream at the peer's stream limit never returned the session's close: the session is deadlocked")
	}
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal("CloseWithError did not return after the capsule queue closed the session")
	}
	if fin, code := p.readConnectEnd(wtContractTimeout); fin || code != uint64(http3.ErrCodeExcessiveLoad) {
		t.Fatalf("CONNECT stream ended with FIN %v, reset %#x; want a reset with H3_EXCESSIVE_LOAD", fin, code)
	}
}

// Patch 5: a stream the peer reset or stopped with WT_SESSION_GONE waits for
// the session to end; a local CancelRead or CancelWrite ends that wait with
// the local error.
func TestWebTransportLibrary_LocalCancelEndsSessionGoneWait(t *testing.T) {
	type step struct {
		name string
		// block starts the call that waits; cancel ends it locally.
		block  func(*webtransportStream) error
		cancel func(*webtransportStream, WebTransportStreamErrorCode)
		// peer ends its side of the stream with WT_SESSION_GONE.
		peer func(*quic.Stream)
	}
	for _, tc := range []step{
		{
			name:   "Read after the peer's reset",
			block:  func(s *webtransportStream) error { _, err := s.Read(make([]byte, 1)); return err },
			cancel: func(s *webtransportStream, c WebTransportStreamErrorCode) { s.CancelRead(c) },
			peer:   func(s *quic.Stream) { s.CancelWrite(wtSessionGone) },
		},
		{
			name:   "Write after the peer's STOP_SENDING",
			block:  func(s *webtransportStream) error { _, err := s.Write([]byte("x")); return err },
			cancel: func(s *webtransportStream, c WebTransportStreamErrorCode) { s.CancelWrite(c) },
			peer:   func(s *quic.Stream) { s.CancelRead(wtSessionGone) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const code WebTransportStreamErrorCode = 5
			accepted := make(chan *webtransportStream, 1)
			release := make(chan struct{})
			handler := func(sess *WebTransportSession, _ *auth.Identity, _ string) {
				ctx, cancel := context.WithTimeout(sess.Context(), wtContractTimeout)
				defer cancel()
				str, err := sess.AcceptStream(ctx)
				if err != nil {
					return
				}
				// The peer's one payload byte: the stream is established.
				if _, err := str.Read(make([]byte, 1)); err != nil {
					return
				}
				accepted <- str
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			srv, pool := startWTServer(t, WithWebTransportHandler(wtTestPath, handler))
			p := dialWTRawPeer(t, srv, pool, wtRawPeerOptions{})
			defer close(release)
			peerStr := p.openStream(t.Context(), false, p.sessionID()).(*quic.Stream)
			var str *webtransportStream
			select {
			case str = <-accepted:
			case <-time.After(wtContractTimeout):
				t.Fatal("the handler never accepted the stream")
			}
			tc.peer(peerStr)
			// Let the peer's frame arrive before the call starts.
			time.Sleep(200 * time.Millisecond)
			done := make(chan error, 1)
			go func() { done <- tc.block(str) }()
			wtStillBlocked(t, done, "the call on a stream the peer ended with WT_SESSION_GONE")
			tc.cancel(str, code)
			select {
			case err := <-done:
				wantLocalStreamError(t, err, code, "the call")
			case <-time.After(wtContractTimeout):
				t.Fatal("a local cancel did not end the WT_SESSION_GONE wait")
			}
		})
	}
}
