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
	"bytes"
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

// received is one call of a DatagramHandler.
type received struct {
	peer *Peer
	data []byte
}

// collect registers a handler on p that passes on what it is given.
func (p *party) collect() <-chan received {
	got := make(chan received, 1024)
	p.HandleDatagrams(func(peer *Peer, data []byte) { got <- received{peer: peer, data: data} })
	return got
}

// arrives sends data from peer until got has it, as a datagram may be lost,
// and returns the peer the receiving end was given it with.
func arrives(t *testing.T, peer *Peer, data []byte, got <-chan received) *Peer {
	t.Helper()
	deadline := time.After(waitFor)
	for {
		if err := peer.SendDatagram(data); err != nil {
			t.Fatal(err)
		}
		again := time.After(200 * time.Millisecond)
		for waiting := true; waiting; {
			select {
			case r := <-got:
				if bytes.Equal(r.data, data) {
					return r.peer
				}
			case <-again:
				waiting = false
			case <-deadline:
				t.Fatalf("a datagram of %d bytes did not arrive", len(data))
			}
		}
	}
}

// connect dials to and returns the peer each end has of the other.
func connect(t *testing.T, from, to *party) (near, far *Peer) {
	t.Helper()
	near = mustDial(t, from, to)
	from.next(t)
	return near, to.next(t).peer
}

// echoStream opens a stream from near to a handler of to that returns what it
// reads, and returns a round trip over it.
func echoStream(t *testing.T, near *Peer, to *party) func(data []byte) {
	t.Helper()
	if err := to.Handle("echo", func(_ *Peer, s *Stream) { _, _ = io.Copy(s, s) }); err != nil {
		t.Fatal(err)
	}
	s, err := near.OpenStream(testContext(t), "echo")
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * waitFor)
	if err := errors.Join(s.SetReadDeadline(deadline), s.SetWriteDeadline(deadline)); err != nil {
		t.Fatal(err)
	}
	return func(data []byte) {
		t.Helper()
		wrote := make(chan error, 1)
		go func() {
			_, err := s.Write(data)
			wrote <- err
		}()
		answer := make([]byte, len(data))
		if _, err := io.ReadFull(s, answer); err != nil {
			t.Fatalf("the stream stopped: %v", err)
		}
		if err := <-wrote; err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(answer, data) {
			t.Fatal("the stream returned other bytes")
		}
	}
}

func TestDatagrams_BothDirectionsBesideStreams(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	atDialler, atAcceptor := dialler.collect(), acceptor.collect()
	near, far := connect(t, dialler, acceptor)
	roundTrip := echoStream(t, near, acceptor)

	for i := range 8 {
		roundTrip(bytes.Repeat([]byte{byte(i)}, 64<<10))
		if got := arrives(t, near, fmt.Appendf(nil, "out %d", i), atAcceptor); got != far {
			t.Errorf("the acceptor was given the datagram with peer %s", got.addr())
		}
		if got := arrives(t, far, fmt.Appendf(nil, "back %d", i), atDialler); got != near {
			t.Errorf("the dialler was given the datagram with peer %s", got.addr())
		}
	}
	roundTrip([]byte("done"))
	arrives(t, near, nil, atAcceptor)
}

func TestDatagrams_OversizeIsTypedAtTheSender(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	got := acceptor.collect()
	near, _ := connect(t, dialler, acceptor)

	err := near.SendDatagram(make([]byte, 100_000))
	var large *DatagramTooLargeError
	if !errors.As(err, &large) {
		t.Fatalf("got %T %v, want a *DatagramTooLargeError", err, err)
	}
	if large.Size != 100_000 || large.Max < 1000 || large.Max >= large.Size {
		t.Errorf("got %+v", large)
	}
	if want := fmt.Sprintf("quiclink: datagram of 100000 bytes, the connection carries %d", large.Max); err.Error() != want {
		t.Errorf("got %q, want %q", err, want)
	}
	// What the error names does go through, in one piece, and is the first
	// thing to arrive: nothing of the refused one was sent.
	fits := bytes.Repeat([]byte("x"), large.Max)
	if err := near.SendDatagram(fits); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		if !bytes.Equal(r.data, fits) {
			t.Errorf("a datagram of %d bytes arrived, want %d", len(r.data), len(fits))
		}
	case <-time.After(waitFor):
		t.Error("a datagram of the size the error names did not arrive")
	}
}

func TestDatagrams_WithoutAHandlerAreDropped(t *testing.T) {
	ca := newTestCA(t)
	var log lockedBuffer
	dialler := newParty(t, ca, "dialler", nil)
	acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) {
		c.Logger = slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	})
	near, _ := connect(t, dialler, acceptor)

	drop := func(size int) {
		t.Helper()
		if err := near.SendDatagram(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		log.waitFor(t, fmt.Sprintf("size=%d\n", size))
	}
	drop(101)
	echoStream(t, near, acceptor)([]byte("the stream goes on"))

	// A handler gets what comes in from now on, not what was dropped.
	got := make(chan received, 1024)
	acceptor.HandleDatagrams(func(peer *Peer, data []byte) {
		if string(data) != "first" {
			t.Errorf("a dropped datagram of %d bytes was delivered", len(data))
		}
		got <- received{peer: peer, data: data}
	})
	arrives(t, near, []byte("first"), got)
	acceptor.HandleDatagrams(nil)
	drop(102)
}

func TestDatagrams_ASlowHandlerDoesNotStopTheStreams(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	entered, release := make(chan struct{}, 1024), make(chan struct{})
	acceptor.HandleDatagrams(func(*Peer, []byte) {
		entered <- struct{}{}
		<-release
	})
	near, _ := connect(t, dialler, acceptor)
	roundTrip := echoStream(t, near, acceptor)

	// More than any queue on the way holds.
	const sent = 1000
	for range sent {
		if err := near.SendDatagram(make([]byte, 1000)); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case <-entered:
	case <-time.After(waitFor):
		t.Fatal("no datagram arrived")
	}
	roundTrip(bytes.Repeat([]byte("stream"), 200_000))
	if len(entered) != 0 {
		t.Error("the handler was called for a second datagram while it held the first")
	}

	// It is served again once it returns.
	close(release)
	got := acceptor.collect()
	arrives(t, near, []byte("after"), got)
}

func TestDatagrams_NoneBeforeAuthorizeAccepts(t *testing.T) {
	reason := errors.New("no standing")
	for name, tc := range map[string]struct {
		asksOnDial bool
		answer     error
	}{
		"the acceptor accepts": {},
		"the acceptor refuses": {answer: reason},
		"the dialler accepts":  {asksOnDial: true},
		"the dialler refuses":  {asksOnDial: true, answer: reason},
	} {
		t.Run(name, func(t *testing.T) {
			ca := newTestCA(t)
			var answered atomic.Bool
			decided := make(chan *Peer, 1)
			asking := newParty(t, ca, "asking", nil, func(c *Config) {
				c.Authorize = func(ctx context.Context, peer *Peer, _ []*x509.Certificate) error {
					// Answer once the peer's datagrams are here: its stream
					// carries what it sent after them.
					s, err := peer.conn.AcceptStream(ctx)
					if err != nil {
						return err
					}
					if _, err := io.ReadFull(s, make([]byte, 1)); err != nil {
						return err
					}
					answered.Store(true)
					decided <- peer
					return tc.answer
				}
			})
			got := make(chan received, 1024)
			asking.HandleDatagrams(func(peer *Peer, data []byte) {
				if !answered.Load() {
					t.Error("a datagram was delivered before Authorize answered")
				}
				got <- received{peer: peer, data: data}
			})
			sender := newParty(t, ca, "sender", nil)

			dialled := make(chan error, 1)
			if tc.asksOnDial {
				ctx := testContext(t)
				go func() {
					_, err := asking.Dial(ctx, sender.Addr().String())
					dialled <- err
				}()
			} else {
				mustDial(t, sender, asking)
				dialled <- nil
			}
			peer := sender.next(t).peer
			for range 4 {
				if err := peer.SendDatagram([]byte("early")); err != nil {
					t.Fatal(err)
				}
			}
			s, err := peer.conn.OpenStreamSync(testContext(t))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Write([]byte("x")); err != nil {
				t.Fatal(err)
			}

			asked := <-decided
			// An acceptor may refuse after Dial returned.
			if err := <-dialled; tc.asksOnDial && !errors.Is(err, tc.answer) {
				t.Errorf("Dial got %v, want %v", err, tc.answer)
			}
			if tc.answer == nil {
				if r := <-got; r.peer != asked || string(r.data) != "early" {
					t.Errorf("got %q of peer %s", r.data, r.peer.addr())
				}
				return
			}
			_ = ended(t, asked)
			_ = ended(t, peer)
			if len(got) != 0 {
				t.Error("a refused peer's datagram was delivered")
			}
		})
	}
}

func TestDatagrams_TheirBytesBelongToTheCaller(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	got := acceptor.collect()
	near, _ := connect(t, dialler, acceptor)

	buf := make([]byte, 512)
	for i := range 64 {
		for j := range buf {
			buf[j] = byte(i)
		}
		if err := near.SendDatagram(buf); err != nil {
			t.Fatal(err)
		}
	}
	clear(buf)
	// Hold every one until the last came in, then look at them. The last is
	// sent again until it does; any other may be lost.
	var held [][]byte
	for deadline, done := time.After(waitFor), false; !done; {
		if err := near.SendDatagram([]byte("last")); err != nil {
			t.Fatal(err)
		}
		again := time.After(200 * time.Millisecond)
		for waiting := true; waiting && !done; {
			select {
			case r := <-got:
				if done = string(r.data) == "last"; !done {
					held = append(held, r.data)
				}
			case <-again:
				waiting = false
			case <-deadline:
				t.Fatal("the last datagram did not arrive")
			}
		}
	}
	if len(held) == 0 {
		t.Fatal("only the last datagram arrived")
	}
	last := -1
	for _, data := range held {
		if len(data) != len(buf) || !bytes.Equal(data, bytes.Repeat(data[:1], len(buf))) || int(data[0]) <= last {
			t.Fatalf("a datagram of %d bytes arrived changed or out of order", len(data))
		}
		last = int(data[0])
	}
}

func TestDatagrams_AfterTheConnectionEnded(t *testing.T) {
	ca := newTestCA(t)

	t.Run("a peer cut off", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
		entered, release := make(chan struct{}, 1024), make(chan struct{})
		acceptor.HandleDatagrams(func(*Peer, []byte) {
			entered <- struct{}{}
			<-release
		})
		near, far := connect(t, dialler, acceptor)
		for range 8 {
			if err := near.SendDatagram([]byte("queued")); err != nil {
				t.Fatal(err)
			}
		}
		<-entered
		echoStream(t, near, acceptor)([]byte("all came in"))
		if err := far.Close(); err != nil {
			t.Fatal(err)
		}
		close(release)

		_ = ended(t, near)
		wantRefused(t, near.SendDatagram([]byte("late")), acceptor.Addr(), true)
		wantRefused(t, far.SendDatagram([]byte("late")), dialler.Addr(), false)
		time.Sleep(50 * time.Millisecond)
		if len(entered) != 0 {
			t.Error("a datagram of a peer that was cut off was delivered")
		}
	})
	t.Run("an endpoint closed", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
		near, _ := connect(t, dialler, acceptor)
		_ = dialler.Close()
		var closed *EndpointClosedError
		if err := near.SendDatagram([]byte("late")); !errors.As(err, &closed) {
			t.Errorf("got %T %v, want an *EndpointClosedError", err, err)
		}
	})
	t.Run("while a datagram waits", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
		near, _ := connect(t, dialler, acceptor)
		// Nothing is acknowledged any more, so the datagrams queue up.
		_ = acceptor.cfg.PacketConn.Close()
		var sent atomic.Int64
		result := make(chan error, 1)
		go func() {
			for {
				if err := near.SendDatagram(make([]byte, 1000)); err != nil {
					result <- err
					return
				}
				sent.Add(1)
			}
		}()
		for before := int64(-1); before != sent.Load(); time.Sleep(200 * time.Millisecond) {
			before = sent.Load()
		}
		_ = near.Close()
		select {
		case err := <-result:
			wantRefused(t, err, acceptor.Addr(), false)
		case <-time.After(waitFor):
			t.Fatal("SendDatagram still waits on a closed connection")
		}
	})
}

func TestDatagrams_AFarEndThatTakesNone(t *testing.T) {
	ca := newTestCA(t)
	pair := ca.tls(t, ca.leaf(t, "plain"))
	plain, err := quicgo.Listen(newSocket(t), pair.Server, &quicgo.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plain.Close() })

	peer, err := newParty(t, ca, "dialler", nil).Dial(testContext(t), plain.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	err = peer.SendDatagram([]byte("datagram"))
	var large *DatagramTooLargeError
	if err == nil || errors.As(err, &large) {
		t.Errorf("got %T %v, want an error that is not about the size", err, err)
	}
}
