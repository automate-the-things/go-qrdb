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
	"context"
	"crypto/x509"
	"errors"
	"io"
	"math"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

// mustHandle registers h on the party.
func mustHandle(t *testing.T, p *party, protocol string, h StreamHandler) {
	t.Helper()
	if err := p.Handle(protocol, h); err != nil {
		t.Fatal(err)
	}
}

// answerAs returns a handler that reads the stream to its end and answers with
// name, the far end's certificate name and what it read.
func answerAs(name string) StreamHandler {
	return func(peer *Peer, s *Stream) {
		request, err := io.ReadAll(s)
		if err != nil {
			s.CancelWrite(1)
			return
		}
		from := peer.TLS().PeerCertificates[0].Subject.CommonName
		_, _ = s.Write([]byte(name + " to " + from + ": " + string(request)))
	}
}

func mustOpen(t *testing.T, peer *Peer, protocol string) *Stream {
	t.Helper()
	s, err := peer.OpenStream(testContext(t), protocol)
	if err != nil {
		t.Fatal(err)
	}
	bound(t, s)
	return s
}

func mustOpenPlain(t *testing.T, peer *Peer) *Stream {
	t.Helper()
	s, err := peer.OpenPlainStream(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	bound(t, s)
	return s
}

// bound lets no read or write of s hang the test.
func bound(t *testing.T, s *Stream) {
	t.Helper()
	deadline := time.Now().Add(waitFor)
	if err := errors.Join(s.SetReadDeadline(deadline), s.SetWriteDeadline(deadline)); err != nil {
		t.Fatal(err)
	}
}

func mustWrite(t *testing.T, s *Stream, data string) {
	t.Helper()
	if _, err := s.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
}

// ask sends request on s and returns the whole answer.
func ask(t *testing.T, s *Stream, request string) string {
	t.Helper()
	mustWrite(t, s, request)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	answer, err := io.ReadAll(s)
	if err != nil {
		t.Fatal(err)
	}
	return string(answer)
}

// wantAnswer asks on a new stream of peer and checks the answer.
func wantAnswer(t *testing.T, peer *Peer, protocol, request, want string) {
	t.Helper()
	if got := ask(t, mustOpen(t, peer, protocol), request); got != want {
		t.Errorf("the stream %q was answered %q, want %q", protocol, got, want)
	}
}

// receive returns the next value of c.
func receive[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(waitFor):
		t.Fatalf("no %s", what)
		return *new(T)
	}
}

// readError reads s to its end, which must be an error.
func readError(t *testing.T, s *Stream) error {
	t.Helper()
	got, err := io.ReadAll(s)
	if err == nil {
		t.Fatalf("the stream ended cleanly after %q", got)
	}
	return err
}

// wantReset checks that err is the far end's reset with code.
func wantReset(t *testing.T, err error, code quicgo.StreamErrorCode) {
	t.Helper()
	var reset *quicgo.StreamError
	if !errors.As(err, &reset) || !reset.Remote || reset.ErrorCode != code {
		t.Errorf("got %T %v, want the far end's reset with %#x", err, err, uint64(code))
	}
}

func wantUnknown(t *testing.T, err error, protocol string) {
	t.Helper()
	var unknown *UnknownProtocolError
	if !errors.As(err, &unknown) || unknown.Protocol != protocol {
		t.Errorf("got %T %v, want an *UnknownProtocolError for %q", err, err, protocol)
	}
}

func TestStreams_EitherSideOpens(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	longest := strings.Repeat("n", maxNameLen)
	for _, p := range []*party{dialler, acceptor} {
		name := map[*party]string{dialler: "dialler", acceptor: "acceptor"}[p]
		mustHandle(t, p, "echo", answerAs(name))
		mustHandle(t, p, "other", answerAs("other "+name))
		mustHandle(t, p, longest, answerAs("longest "+name))
	}
	near := mustDial(t, dialler, acceptor)
	far := acceptor.next(t).peer

	// Both have a stream open before either is answered.
	fromNear, fromFar := mustOpen(t, near, "echo"), mustOpen(t, far, "echo")
	if got, want := ask(t, fromNear, "1"), "acceptor to dialler: 1"; got != want {
		t.Errorf("the dialler was answered %q, want %q", got, want)
	}
	if got, want := ask(t, fromFar, "2"), "dialler to acceptor: 2"; got != want {
		t.Errorf("the acceptor was answered %q, want %q", got, want)
	}
	// The name picks the handler.
	wantAnswer(t, near, "other", "3", "other acceptor to dialler: 3")
	wantAnswer(t, far, longest, "4", "longest dialler to acceptor: 4")
	// More than one packet and one flow control window go through.
	large := strings.Repeat("x", 2<<20)
	if got := ask(t, mustOpen(t, near, "echo"), large); got != "acceptor to dialler: "+large {
		t.Errorf("a large request came back as %d bytes", len(got))
	}
}

func TestStreams_DialOnlyPartyBehindTranslationIsReached(t *testing.T) {
	ca := newTestCA(t)
	nat := newTranslator(t)
	inner := newParty(t, ca, "inner", nil, func(c *Config) {
		c.PacketConn = nat
		c.Accept = false
	})
	outer, stranger := newParty(t, ca, "outer", nil), newParty(t, ca, "stranger", nil)
	mustHandle(t, inner, "echo", answerAs("inner"))

	near := mustDial(t, inner, outer)
	far := outer.next(t).peer
	if far.RemoteAddr().String() == inner.Addr().String() {
		t.Fatal("the outer end sees the inner address: nothing is translated")
	}
	wantAnswer(t, far, "echo", "hello", "inner to outer: hello")

	// Nobody the inner party did not send to reaches it, at either address.
	for _, addr := range []string{far.RemoteAddr().String(), inner.Addr().String()} {
		seen := nat.dropped.Load()
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		var unreachable *PeerUnreachableError
		if _, err := stranger.Dial(ctx, addr); !errors.As(err, &unreachable) {
			t.Errorf("a stranger's dial got %T %v, want a *PeerUnreachableError", err, err)
		}
		cancel()
		nat.waitDropped(t, seen)
	}
	if err := near.Context().Err(); err != nil {
		t.Errorf("the connection through the translator ended: %v", err)
	}
	wantAnswer(t, far, "echo", "again", "inner to outer: again")
}

func TestStreams_UnknownProtocolIsRefusedTyped(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	mustHandle(t, acceptor, "echo", answerAs("acceptor"))
	near := mustDial(t, dialler, acceptor)
	far := acceptor.next(t).peer
	open := mustOpen(t, near, "echo")

	for name, peer := range map[string]*Peer{"nobody": near, "echo": far} {
		s := mustOpen(t, peer, name)
		wantUnknown(t, readError(t, s), name)
		// The refusal of the other direction may be a moment later.
		<-s.Context().Done()
		_, err := s.Write([]byte("x"))
		wantUnknown(t, err, name)
		if err := s.Close(); err == nil {
			t.Error("a refused stream closed as if all had arrived")
		}
	}
	if got, want := (&UnknownProtocolError{Protocol: "a\n"}).Error(), `quiclink: the peer serves no protocol "a\n"`; got != want {
		t.Errorf("got %q, want %q", got, want)
	}

	// What is no preface ends its own stream only.
	for name, preface := range map[string]string{
		"nothing":        "",
		"an empty name":  "\x00echo",
		"no name":        "\x04",
		"half a name":    "\x04ec",
		"an unknown one": "\x05echo!",
	} {
		t.Run(name, func(t *testing.T) {
			s := mustOpenPlain(t, near)
			if preface != "" {
				mustWrite(t, s, preface)
			}
			// The far end may refuse the stream before it is closed.
			_ = s.Close()
			wantReset(t, readError(t, s), unknownProtocolCode)
		})
	}
	if got, want := ask(t, open, "still here"), "acceptor to dialler: still here"; got != want {
		t.Errorf("a stream beside the refused ones was answered %q, want %q", got, want)
	}
	wantAnswer(t, near, "echo", "and a new one", "acceptor to dialler: and a new one")
}

func TestStreams_PlainStreamCarriesNoPreface(t *testing.T) {
	ca := newTestCA(t)
	server := ca.tls(t, ca.leaf(t, "server"))
	listener, err := quicgo.Listen(newSocket(t), server.Server, server.Transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	type result struct {
		data string
		err  error
	}
	read := make(chan result, 1)
	ctx := testContext(t)
	go func() {
		conn, err := listener.Accept(ctx)
		if err != nil {
			read <- result{err: err}
			return
		}
		s, err := conn.AcceptStream(ctx)
		if err != nil {
			read <- result{err: err}
			return
		}
		data, err := io.ReadAll(s)
		read <- result{data: string(data), err: err}
		_, _ = s.Write([]byte("answer"))
		_ = s.Close()
	}()

	peer, err := newParty(t, ca, "dialler", nil).Dial(testContext(t), listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	if got := ask(t, mustOpenPlain(t, peer), "exactly this"); got != "answer" {
		t.Errorf("the plain stream was answered %q", got)
	}
	if got := receive(t, read, "request"); got.err != nil || got.data != "exactly this" {
		t.Errorf("the listener read %q, %v", got.data, got.err)
	}
}

// holder is a handler that holds each stream until the test releases it.
type holder struct {
	entered chan *Stream
	release chan struct{}
	running atomic.Int32
}

func newHolder(t *testing.T) *holder {
	h := &holder{entered: make(chan *Stream, 64), release: make(chan struct{}, 64)}
	t.Cleanup(func() { close(h.release) })
	return h
}

func (h *holder) handle(_ *Peer, s *Stream) {
	h.running.Add(1)
	defer h.running.Add(-1)
	h.entered <- s
	<-h.release
	_, _ = s.Write([]byte("served"))
}

// wantWaiting checks that peer gets no further stream for now.
func wantWaiting(t *testing.T, peer *Peer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if _, err := peer.OpenStream(ctx, "hold"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("a stream past the bound got %v, want the end of the context", err)
	}
}

func TestStreams_PerPeerBoundHolds(t *testing.T) {
	const limit = 2
	ca := newTestCA(t)
	newBounded := func(t *testing.T) (*party, *holder) {
		acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) { c.MaxIncomingStreams = limit })
		held := newHolder(t)
		mustHandle(t, acceptor, "hold", held.handle)
		mustHandle(t, acceptor, "echo", answerAs("acceptor"))
		return acceptor, held
	}

	t.Run("one more waits until one ends", func(t *testing.T) {
		acceptor, held := newBounded(t)
		near := mustDial(t, newParty(t, ca, "dialler", nil), acceptor)
		for range limit {
			mustOpen(t, near, "hold")
			receive(t, held.entered, "held stream")
		}
		wantWaiting(t, near)

		// Another peer has a bound of its own.
		other := mustDial(t, newParty(t, ca, "other", nil), acceptor)
		wantAnswer(t, other, "echo", "1", "acceptor to other: 1")

		opened := make(chan error, 1)
		var waiting *Stream
		go func() {
			var err error
			waiting, err = near.OpenStream(testContext(t), "echo")
			opened <- err
		}()
		select {
		case err := <-opened:
			t.Fatalf("a stream past the bound was opened: %v", err)
		case <-time.After(200 * time.Millisecond):
		}
		held.release <- struct{}{}
		if err := receive(t, opened, "stream after one ended"); err != nil {
			t.Fatal(err)
		}
		bound(t, waiting)
		if got, want := ask(t, waiting, "2"), "acceptor to dialler: 2"; got != want {
			t.Errorf("the stream that waited was answered %q, want %q", got, want)
		}
	})
	t.Run("a stream the opener reset counts while its handler runs", func(t *testing.T) {
		acceptor, held := newBounded(t)
		near := mustDial(t, newParty(t, ca, "dialler", nil), acceptor)
		// Resetting both directions gives the opener its place back in QUIC's
		// own count, once the far end has let go of the stream too.
		reset := func(s *Stream) {
			s.CancelWrite(1)
			s.CancelRead(1)
		}
		for range limit {
			s := mustOpen(t, near, "hold")
			inbound := receive(t, held.entered, "held stream")
			reset(s)
			wantReset(t, readError(t, inbound), 1)
			<-inbound.Context().Done()
			_ = inbound.Close()
		}
		s := mustOpen(t, near, "hold")
		select {
		case <-held.entered:
			t.Errorf("%d handlers run for one peer, want at most %d", held.running.Load(), limit)
		case <-time.After(200 * time.Millisecond):
		}
		held.release <- struct{}{}
		receive(t, held.entered, "served stream after a handler returned")
		held.release <- struct{}{}
		held.release <- struct{}{}
		if got, err := io.ReadAll(s); err != nil || string(got) != "served" {
			t.Errorf("the stream that waited got %q, %v", got, err)
		}
	})
	t.Run("the dialling end has the bound too", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil, func(c *Config) { c.MaxIncomingStreams = 1 })
		held := newHolder(t)
		mustHandle(t, dialler, "hold", held.handle)
		acceptor := newParty(t, ca, "acceptor", nil)
		mustDial(t, dialler, acceptor)
		far := acceptor.next(t).peer
		mustOpen(t, far, "hold")
		receive(t, held.entered, "held stream")
		wantWaiting(t, far)
	})
}

func TestStreams_BoundComesFromTheConfiguration(t *testing.T) {
	ca := newTestCA(t)
	for name, tc := range map[string]struct {
		config    int
		transport int64
		want      int64
	}{
		"none set":              {want: defaultMaxIncomingStreams},
		"the configuration's":   {config: 7, transport: 9, want: 7},
		"the TLS pair's":        {transport: 9, want: 9},
		"none let in, TLS pair": {transport: -1, want: -1},
	} {
		t.Run(name, func(t *testing.T) {
			p := newParty(t, ca, "x", nil, func(c *Config) {
				c.MaxIncomingStreams = tc.config
				c.TLS.Transport.MaxIncomingStreams = tc.transport
			})
			if got := p.quic.MaxIncomingStreams; got != tc.want {
				t.Errorf("the bound is %d, want %d", got, tc.want)
			}
			near := mustDial(t, newParty(t, ca, "dialler", nil), p)
			if tc.want < 0 {
				wantWaiting(t, near)
				return
			}
			wantUnknown(t, readError(t, mustOpen(t, near, "nobody")), "nobody")
		})
	}
	_, err := New(Config{
		PacketConn:         newSocket(t),
		TLS:                ca.tls(t, ca.leaf(t, "x")),
		Authorize:          func(context.Context, *Peer, []*x509.Certificate) error { return nil },
		MaxIncomingStreams: -1,
	})
	var refused *ConfigError
	if !errors.As(err, &refused) || refused.Field != "MaxIncomingStreams" {
		t.Errorf("a negative bound got %v, want a *ConfigError", err)
	}
}

func TestStreams_ASilentOpenerHoldsNobodyUp(t *testing.T) {
	ca := newTestCA(t)
	acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) { c.MaxIncomingStreams = 3 })
	mustHandle(t, acceptor, "echo", answerAs("acceptor"))
	near := mustDial(t, newParty(t, ca, "dialler", nil), acceptor)
	other := mustDial(t, newParty(t, ca, "other", nil), acceptor)

	// One announces a name and sends none of it, one sends its name slowly.
	silent, slow := mustOpenPlain(t, near), mustOpenPlain(t, near)
	mustWrite(t, silent, "\x04")
	mustWrite(t, slow, "\x04ec")
	for range 5 {
		wantAnswer(t, near, "echo", "1", "acceptor to dialler: 1")
		wantAnswer(t, other, "echo", "2", "acceptor to other: 2")
	}
	mustWrite(t, slow, "ho")
	if got, want := ask(t, slow, "3"), "acceptor to dialler: 3"; got != want {
		t.Errorf("the slow opener was answered %q, want %q", got, want)
	}
}

func TestStreams_NoneIsDeliveredBeforeAuthorizeAccepted(t *testing.T) {
	ca := newTestCA(t)
	for name, answer := range map[string]error{"accepted": nil, "refused": errors.New("no standing")} {
		t.Run(name, func(t *testing.T) {
			decide := make(chan struct{})
			served := make(chan struct{}, 1)
			acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) {
				c.Authorize = func(ctx context.Context, _ *Peer, _ []*x509.Certificate) error {
					select {
					case <-decide:
						return answer
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			})
			mustHandle(t, acceptor, "echo", func(peer *Peer, s *Stream) {
				served <- struct{}{}
				answerAs("acceptor")(peer, s)
			})
			near := mustDial(t, newParty(t, ca, "dialler", nil), acceptor)
			s := mustOpen(t, near, "echo")
			mustWrite(t, s, "early")
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			select {
			case <-served:
				t.Fatal("a stream was delivered before Authorize answered")
			case <-time.After(200 * time.Millisecond):
			}
			close(decide)
			got, err := io.ReadAll(s)
			if answer == nil {
				if err != nil || string(got) != "acceptor to dialler: early" {
					t.Errorf("the accepted peer got %q, %v", got, err)
				}
				return
			}
			wantRefused(t, err, acceptor.Addr(), true)
			wantRefused(t, ended(t, near), acceptor.Addr(), true)
			select {
			case <-served:
				t.Error("a stream of a refused peer was delivered")
			default:
			}
		})
	}
}

// A peer that is being closed may still have its connection for a moment.
func TestStreams_NoneIsDeliveredOnceThePeerIsClosed(t *testing.T) {
	ca := newTestCA(t)
	acceptor := newParty(t, ca, "acceptor", nil)
	mustHandle(t, acceptor, "echo", func(*Peer, *Stream) { t.Error("a stream of a closed peer was delivered") })
	conn, accepted := rawPair(t, ca)
	closing := newPeer(accepted, nil, nil)
	closing.end(&PeerRefusedError{Addr: closing.addr()})

	s, err := conn.OpenStreamSync(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write([]byte("\x04echo")); err != nil {
		t.Fatal(err)
	}
	quic, err := accepted.AcceptStream(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	acceptor.serveStream(closing, quic)

	_, err = closing.OpenStream(testContext(t), "echo")
	wantRefused(t, err, closing.RemoteAddr(), false)
}

// rawPair returns the two ends of a connection no endpoint serves.
func rawPair(t *testing.T, ca *testCA) (dialled, accepted *quicgo.Conn) {
	t.Helper()
	pair := ca.tls(t, ca.leaf(t, "raw"))
	listener, err := quicgo.Listen(newSocket(t), pair.Server, pair.Transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	dialled, err = quicgo.DialAddr(testContext(t), listener.Addr().String(), pair.Client, pair.Transport)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dialled.CloseWithError(0, "") })
	accepted, err = listener.Accept(testContext(t))
	if err != nil {
		t.Fatal(err)
	}
	return dialled, accepted
}

func TestStreams_EndWithTheConnectionTyped(t *testing.T) {
	ca := newTestCA(t)
	// open returns both ends of one open stream.
	open := func(t *testing.T) (dialler, acceptor *party, near, far *Stream) {
		t.Helper()
		dialler, acceptor = newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
		held := newHolder(t)
		mustHandle(t, acceptor, "hold", held.handle)
		near = mustOpen(t, mustDial(t, dialler, acceptor), "hold")
		return dialler, acceptor, near, receive(t, held.entered, "stream")
	}
	wantClosed := func(t *testing.T, err error) {
		t.Helper()
		var closed *EndpointClosedError
		if !errors.As(err, &closed) {
			t.Errorf("got %T %v, want an *EndpointClosedError", err, err)
		}
	}

	t.Run("the peer is closed", func(t *testing.T) {
		dialler, acceptor, near, far := open(t)
		if err := near.peer.Close(); err != nil {
			t.Fatal(err)
		}
		for _, end := range []struct {
			s      *Stream
			other  *party
			remote bool
		}{{near, acceptor, false}, {far, dialler, true}} {
			wantRefused(t, readError(t, end.s), end.other.Addr(), end.remote)
			_, err := end.s.Write([]byte("x"))
			wantRefused(t, err, end.other.Addr(), end.remote)
			ended(t, end.s.peer)
			_, err = end.s.peer.OpenStream(testContext(t), "hold")
			wantRefused(t, err, end.other.Addr(), end.remote)
			_, err = end.s.peer.OpenPlainStream(testContext(t))
			wantRefused(t, err, end.other.Addr(), end.remote)
		}
	})
	t.Run("the endpoint is closed", func(t *testing.T) {
		dialler, _, near, far := open(t)
		if err := dialler.Close(); err != nil {
			t.Fatal(err)
		}
		wantClosed(t, readError(t, near))
		_, err := near.peer.OpenStream(testContext(t), "hold")
		wantClosed(t, err)
		// The far end learns that the connection ended, and refused nobody.
		var app *quicgo.ApplicationError
		if err := readError(t, far); !errors.As(err, &app) || app.ErrorCode != closedCode || !app.Remote {
			t.Errorf("the far end's stream ended with %T %v", err, err)
		}
	})
	t.Run("while an open waits at the bound", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil)
		acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) { c.MaxIncomingStreams = 1 })
		held := newHolder(t)
		mustHandle(t, acceptor, "hold", held.handle)
		near := mustDial(t, dialler, acceptor)
		mustOpen(t, near, "hold")
		receive(t, held.entered, "stream")
		opened := make(chan error, 1)
		go func() {
			_, err := near.OpenStream(testContext(t), "hold")
			opened <- err
		}()
		time.Sleep(50 * time.Millisecond)
		if err := acceptor.next(t).peer.Close(); err != nil {
			t.Fatal(err)
		}
		wantRefused(t, receive(t, opened, "answer"), acceptor.Addr(), true)
	})
}

func TestStream_CancelsAndDeadlines(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	held := newHolder(t)
	mustHandle(t, acceptor, "hold", held.handle)
	near := mustDial(t, dialler, acceptor)

	t.Run("the codes reach the far end", func(t *testing.T) {
		s := mustOpen(t, near, "hold")
		far := receive(t, held.entered, "stream")
		s.CancelWrite(5)
		wantReset(t, readError(t, far), 5)
		s.CancelRead(math.MaxUint64)
		<-far.Context().Done()
		_, err := far.Write([]byte("x"))
		wantReset(t, err, maxStreamCode)
		held.release <- struct{}{}
	})
	t.Run("a deadline ends a wait", func(t *testing.T) {
		s := mustOpen(t, near, "hold")
		receive(t, held.entered, "stream")
		if err := s.SetReadDeadline(time.Now().Add(20 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Read(make([]byte, 1)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("a read past its deadline got %v", err)
		}
		// The far end reads nothing, so its window fills up.
		if err := s.SetWriteDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Write(make([]byte, 32<<20)); !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Errorf("a write past its deadline got %v", err)
		}
		// Neither ended the stream. What the handler did not read is dropped
		// when it returns, and what it wrote arrives.
		bound(t, s)
		held.release <- struct{}{}
		if got, err := io.ReadAll(s); err != nil || string(got) != "served" {
			t.Errorf("the stream got %q, %v", got, err)
		}
		<-s.Context().Done()
		_, err := s.Write([]byte("x"))
		wantReset(t, err, 0)
	})
}

func TestEndpoint_HandleRefusesWhatNoStreamCanName(t *testing.T) {
	ca := newTestCA(t)
	p, far := newParty(t, ca, "x", nil), newParty(t, ca, "far", nil)
	nop := func(*Peer, *Stream) {}
	mustHandle(t, p, "one", nop)
	for name, tc := range map[string]struct {
		protocol string
		handler  StreamHandler
	}{
		"no name":     {"", nop},
		"a long name": {strings.Repeat("n", maxNameLen+1), nop},
		"no handler":  {"two", nil},
		"a second":    {"one", nop},
	} {
		if err := p.Handle(tc.protocol, tc.handler); err == nil {
			t.Errorf("%s: registered", name)
		}
	}
	peer := mustDial(t, p, far)
	for _, protocol := range []string{"", strings.Repeat("n", maxNameLen+1)} {
		if s, err := peer.OpenStream(testContext(t), protocol); err == nil || s != nil {
			t.Errorf("a stream with a name of %d bytes was opened: %v", len(protocol), err)
		}
	}
}
