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
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
)

// TestServer_AcceptsOnlyProtocolV3 pins that the listener speaks one
// protocol: a client that does not offer wire.ProtocolV3 -- one offering only
// the retired "qrdb-quic" or "qrdb-quic/2", one offering only a protocol from a TLS config the
// listener might share with REST, or one offering nothing -- fails the
// handshake instead of connecting and being served under another label, and
// a client that offers ProtocolV3 among others gets ProtocolV3.
func TestServer_AcceptsOnlyProtocolV3(t *testing.T) {
	env := startIntegrationServer(t, &mockKVService{}, &mockAdminService{})

	dial := func(protos []string) (*quicgo.Conn, error) {
		cfg := env.clientCfg.Clone()
		cfg.NextProtos = protos
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return quicgo.DialAddr(ctx, env.srv.Addr(), cfg, &quicgo.Config{MaxIdleTimeout: 5 * time.Second})
	}

	refused := []struct {
		name   string
		protos []string
	}{
		{name: "the retired qrdb-quic", protos: []string{"qrdb-quic"}},
		{name: "the retired qrdb-quic/2", protos: []string{"qrdb-quic/2"}},
		{name: "a protocol a shared REST config carries", protos: []string{"h3"}},
		{name: "no ALPN at all", protos: nil},
	}
	for _, tt := range refused {
		t.Run(tt.name, func(t *testing.T) {
			conn, err := dial(tt.protos)
			if err == nil {
				_ = conn.CloseWithError(0, "test done")
				t.Fatalf("handshake offering %v succeeded, negotiated %q; want it refused", tt.protos, conn.ConnectionState().TLS.NegotiatedProtocol)
			}
		})
	}

	t.Run("ProtocolV3 among others", func(t *testing.T) {
		conn, err := dial([]string{"h3", "qrdb-quic", wire.ProtocolV3})
		if err != nil {
			t.Fatalf("dial offering ProtocolV3: %v", err)
		}
		defer func() { _ = conn.CloseWithError(0, "test done") }()
		if got := conn.ConnectionState().TLS.NegotiatedProtocol; got != wire.ProtocolV3 {
			t.Fatalf("negotiated %q, want %q", got, wire.ProtocolV3)
		}
	})
}

// requestWithoutClosing writes one request and reads its response while
// keeping the client's write side OPEN, returning the stream so the caller
// decides when (or whether) to acknowledge.
func requestWithoutClosing(t *testing.T, conn *quicgo.Conn, method string) *quicgo.Stream {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := wire.WriteRequest(stream, method, "", 1, nil); err != nil {
		t.Fatalf("write request: %v", err)
	}
	_, status, _, err := wire.ReadResponse(stream)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if status != wire.StatusOK {
		t.Fatalf("status = %s, want OK", wire.StatusName(status))
	}
	return stream
}

// assertResponseEndsPromptly asserts the server's side of stream has already
// ended after its response frame, so a client that reads to end-of-stream is
// not held for the acknowledgement wait.
func assertResponseEndsPromptly(t *testing.T, stream *quicgo.Stream) {
	t.Helper()

	_ = stream.SetReadDeadline(time.Now().Add(time.Second))
	var buf [1]byte
	if _, err := stream.Read(buf[:]); !errors.Is(err, io.EOF) {
		t.Fatalf("read past the response = %v, want io.EOF (the server's FIN travels with its response)", err)
	}
}

// stopAsync runs Stop in the background and returns a channel closed when it
// returns.
func stopAsync(srv *Server) <-chan struct{} {
	done := make(chan struct{})
	go func() {
		srv.Stop()
		close(done)
	}()
	return done
}

const ackTestMethod = "test.ack"

// startAckTestServer starts a server whose dispatch table carries
// ackTestMethod, a handler that answers at once.
func startAckTestServer(t *testing.T) *integrationEnv {
	t.Helper()
	return startIntegrationServerWithHandlers(t, &mockKVService{}, &mockAdminService{}, map[string]methodHandler{
		ackTestMethod: func(context.Context, []byte) ([]byte, error) {
			return []byte("answered"), nil
		},
	})
}

// TestServer_ProtocolV3_HoldsTheRequestUntilTheClientAcknowledges pins the
// delivery confirmation go-qrdb#550 needs: a handler that has written its response still counts as in
// flight -- so Stop does not yet close the connection carrying that response
// -- until the client closes its side, and the client closing it (not the
// bounded timeout) is what releases it.
func TestServer_ProtocolV3_HoldsTheRequestUntilTheClientAcknowledges(t *testing.T) {
	env := startAckTestServer(t)

	conn := env.dialServer(t)
	stream := requestWithoutClosing(t, conn, ackTestMethod)
	assertResponseEndsPromptly(t, stream)

	stopDone := stopAsync(env.srv)
	select {
	case <-stopDone:
		t.Fatal("Stop returned before the client acknowledged the response")
	case <-time.After(250 * time.Millisecond):
	}

	acked := time.Now()
	if err := stream.Close(); err != nil {
		t.Fatalf("close (acknowledge): %v", err)
	}

	// Well inside quicResponseAckTimeout: the acknowledgement, not the bound,
	// ended the wait.
	limit := quicResponseAckTimeout / 2
	select {
	case <-stopDone:
		if waited := time.Since(acked); waited > limit {
			t.Fatalf("Stop took %v after the acknowledgement, want under %v", waited, limit)
		}
	case <-time.After(limit):
		t.Fatalf("Stop did not return within %v of the client's acknowledgement", limit)
	}
}

// lateReadDelay is how late a client of
// TestServer_Stop_LeavesAnAnswerToAClientThatReadsItLate reads its answer.
const lateReadDelay = 3 * time.Second

// TestServer_Stop_LeavesAnAnswerToAClientThatReadsItLate pins that Stop leaves
// a finished answer to a client slow to read it: closing the connection
// takes an answer the client has not read yet with it, and a request that
// takes effect once -- the init that ends a sealed window -- has no second
// answer to give. The client reads later than its request ran, and well
// inside quicStopGracePeriod.
func TestServer_Stop_LeavesAnAnswerToAClientThatReadsItLate(t *testing.T) {
	t.Parallel()
	env := startAckTestServer(t)
	conn := env.dialServer(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stream, err := conn.OpenStreamSync(ctx)
	if err != nil {
		t.Fatalf("open stream: %v", err)
	}
	if err := wire.WriteRequest(stream, ackTestMethod, "", 1, nil); err != nil {
		t.Fatalf("write request: %v", err)
	}
	// The first byte read shows the handler has answered; the rest waits.
	first := make([]byte, 1)
	if _, err := io.ReadFull(stream, first); err != nil {
		t.Fatalf("read the first byte of the answer: %v", err)
	}
	stopDone := stopAsync(env.srv)

	timer := time.NewTimer(lateReadDelay)
	defer timer.Stop()
	select {
	case <-stopDone:
		t.Error("Stop returned with the answer still unread")
	case <-timer.C:
	}
	_, status, payload, err := wire.ReadResponse(io.MultiReader(bytes.NewReader(first), stream))
	if err != nil {
		t.Fatalf("the answer was lost to Stop: %v", err)
	}
	if status != wire.StatusOK || string(payload) != "answered" {
		t.Fatalf("answer = %s %q, want OK %q", wire.StatusName(status), payload, "answered")
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("close (acknowledge): %v", err)
	}
	select {
	case <-stopDone:
	case <-time.After(quicStopGracePeriod):
		t.Fatal("Stop did not return after the client acknowledged")
	}
}

// TestServer_Stop_IsBoundedByAClientThatNeverAcknowledges pins the other end
// of that wait: a client that never closes its side holds Stop for
// quicStopGracePeriod at the most.
func TestServer_Stop_IsBoundedByAClientThatNeverAcknowledges(t *testing.T) {
	t.Parallel()
	env := startAckTestServer(t)
	requestWithoutClosing(t, env.dialServer(t), ackTestMethod)

	select {
	case <-stopAsync(env.srv):
	case <-time.After(quicStopGracePeriod + 3*time.Second):
		t.Fatalf("Stop outlasted its %v grace period on a client that never acknowledged", quicStopGracePeriod)
	}
}
