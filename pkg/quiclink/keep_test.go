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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// dialled is what one call of Dial returned.
type dialled struct {
	peer *Peer
	err  error
}

// goDial calls Dial on its own goroutine.
func goDial(ctx context.Context, from *party, addr string) <-chan dialled {
	got := make(chan dialled, 1)
	go func() {
		peer, err := from.Dial(ctx, addr)
		got <- dialled{peer, err}
	}()
	return got
}

// result waits for a call of Dial.
func result(t *testing.T, got <-chan dialled) dialled {
	t.Helper()
	select {
	case d := <-got:
		return d
	case <-time.After(waitFor):
		t.Fatal("Dial did not return")
		return dialled{}
	}
}

func wantUnreachable(t *testing.T, err error, addr string) {
	t.Helper()
	var unreachable *PeerUnreachableError
	if !errors.As(err, &unreachable) || unreachable.Addr != addr {
		t.Errorf("got %T %v, want a *PeerUnreachableError for %s", err, err, addr)
	}
}

// eventually polls until ok reports true.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(waitFor); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("never happened: %s", what)
		}
	}
}

// waiting returns how many calls of Dial wait for addr, and how many
// addresses the endpoint keeps.
func (p *party) waiting(addr string) (calls, addrs int) {
	p.keep.mu.Lock()
	defer p.keep.mu.Unlock()
	if k := p.keep.byAddr[addr]; k != nil {
		calls = k.waiting
	}
	return calls, len(p.keep.byAddr)
}

// gated makes the party's Authorize wait for the returned channel, whatever
// happens to its context.
func gated() (gate chan struct{}, edit func(*Config)) {
	gate = make(chan struct{})
	return gate, func(c *Config) {
		ask := c.Authorize
		c.Authorize = func(ctx context.Context, peer *Peer, chain []*x509.Certificate) error {
			err := ask(ctx, peer, chain)
			<-gate
			return err
		}
	}
}

func TestDial_ReusesTheKeptConnection(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	addr := acceptor.Addr().String()

	first := mustDial(t, dialler, acceptor)
	if second := mustDial(t, dialler, acceptor); second != first {
		t.Error("the second dial returned another connection")
	}
	far := acceptor.next(t).peer
	acceptor.notAsked(t)
	// This end decides for each call.
	dialler.next(t)
	dialler.next(t)
	dialler.notAsked(t)

	// Whichever end closed it, a connection that ended is not returned.
	for _, farCloses := range []bool{false, true} {
		end := first
		if farCloses {
			end = far
		}
		if err := end.Close(); err != nil {
			t.Fatal(err)
		}
		_ = ended(t, first)
		next := mustDial(t, dialler, acceptor)
		if next == first {
			t.Fatal("Dial returned a connection that ended")
		}
		first, far = next, acceptor.next(t).peer
		dialler.next(t)
	}

	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, "an ended connection is forgotten", func() bool {
		_, addrs := dialler.waiting(addr)
		return addrs == 0
	})
}

func TestDial_CallersShareOneHandshake(t *testing.T) {
	ca := newTestCA(t)
	gate, edit := gated()
	dialler, acceptor := newParty(t, ca, "dialler", nil, edit), newParty(t, ca, "acceptor", nil)
	addr := acceptor.Addr().String()

	// The one that dialled first gives up; the others are not affected.
	ctx, giveUp := context.WithCancel(testContext(t))
	first := goDial(ctx, dialler, addr)
	dialler.next(t)
	second, third := goDial(testContext(t), dialler, addr), goDial(testContext(t), dialler, addr)
	eventually(t, "three calls wait", func() bool { calls, _ := dialler.waiting(addr); return calls == 3 })
	giveUp()
	got := result(t, first)
	wantUnreachable(t, got.err, addr)
	if got.peer != nil || !errors.Is(got.err, context.Canceled) {
		t.Errorf("the caller that gave up got %v, %v", got.peer, got.err)
	}

	close(gate)
	a, b := result(t, second), result(t, third)
	if a.err != nil || b.err != nil || a.peer != b.peer {
		t.Fatalf("got %+v and %+v, want one connection", a, b)
	}
	if err := a.peer.Context().Err(); err != nil {
		t.Errorf("the shared connection ended: %v", err)
	}
	acceptor.next(t)
	acceptor.notAsked(t)
	dialler.next(t)
	dialler.next(t)
	dialler.notAsked(t)
}

// standing is the context key of what a caller of Dial may do.
type standing struct{}

var errNoStanding = errors.New("no standing")

// withStanding returns a context whose caller Authorize accepts.
func withStanding(t *testing.T) context.Context {
	t.Helper()
	return context.WithValue(testContext(t), standing{}, true)
}

// needsStanding makes Authorize refuse a call whose context has no standing.
func needsStanding(c *Config) {
	ask := c.Authorize
	c.Authorize = func(ctx context.Context, peer *Peer, chain []*x509.Certificate) error {
		if err := ask(ctx, peer, chain); err != nil {
			return err
		}
		if ctx.Value(standing{}) == nil {
			// It says what another connection met: that is no reason to dial again.
			return &PeerUnreachableError{Addr: "directory", Err: errNoStanding}
		}
		return nil
	}
}

func TestDial_EachCallerHasItsOwnDecision(t *testing.T) {
	ca := newTestCA(t)
	wantNoStanding := func(t *testing.T, got dialled, far *party) {
		t.Helper()
		if got.peer != nil {
			t.Error("a refused caller got the peer")
		}
		if refused := wantRefused(t, got.err, far.Addr(), false); !errors.Is(refused, errNoStanding) {
			t.Errorf("the reason is lost: %v", refused)
		}
	}
	wantOpen := func(t *testing.T, peers ...*Peer) {
		t.Helper()
		for _, peer := range peers {
			if err := context.Cause(peer.Context()); err != nil {
				t.Errorf("the connection ended: %v", err)
			}
		}
	}

	t.Run("on a kept connection", func(t *testing.T) {
		dialler, acceptor := newParty(t, ca, "dialler", nil, needsStanding), newParty(t, ca, "acceptor", nil)
		addr := acceptor.Addr().String()
		first := result(t, goDial(withStanding(t), dialler, addr))
		if first.err != nil {
			t.Fatal(first.err)
		}
		far := acceptor.next(t).peer
		wantNoStanding(t, result(t, goDial(testContext(t), dialler, addr)), acceptor)
		wantOpen(t, first.peer, far)
		if again := result(t, goDial(withStanding(t), dialler, addr)); again != first {
			t.Errorf("got %+v, want the kept connection", again)
		}
		for range 3 {
			if got := dialler.next(t); got.peer != first.peer || len(got.chain) != 2 {
				t.Errorf("Authorize got another peer or a chain of %d", len(got.chain))
			}
		}
		dialler.notAsked(t)
		acceptor.notAsked(t)
	})
	for name, beganHasStanding := range map[string]bool{
		"on a shared dial, the later one refused": true,
		"on a shared dial, the first one refused": false,
	} {
		t.Run(name, func(t *testing.T) {
			gate, edit := gated()
			dialler, acceptor := newParty(t, ca, "dialler", nil, needsStanding, edit), newParty(t, ca, "acceptor", nil)
			addr := acceptor.Addr().String()
			one, other := withStanding(t), testContext(t)
			if !beganHasStanding {
				one, other = other, one
			}
			began := goDial(one, dialler, addr)
			dialler.next(t)
			later := goDial(other, dialler, addr)
			eventually(t, "two calls wait", func() bool { calls, _ := dialler.waiting(addr); return calls == 2 })
			close(gate)

			accepted, refused := result(t, began), result(t, later)
			if !beganHasStanding {
				accepted, refused = refused, accepted
			}
			wantNoStanding(t, refused, acceptor)
			if accepted.err != nil {
				t.Fatalf("the other caller's refusal counted: %v", accepted.err)
			}
			wantOpen(t, accepted.peer)
		})
	}
	t.Run("a caller leaves while it is decided", func(t *testing.T) {
		var calls atomic.Int32
		asked := make(chan struct{})
		dialler := newParty(t, ca, "dialler", nil, func(c *Config) {
			c.Authorize = func(ctx context.Context, _ *Peer, _ []*x509.Certificate) error {
				if calls.Add(1) == 1 {
					return nil
				}
				close(asked)
				<-ctx.Done()
				return ctx.Err()
			}
		})
		acceptor := newParty(t, ca, "acceptor", nil)
		first := mustDial(t, dialler, acceptor)
		ctx, giveUp := context.WithCancel(testContext(t))
		got := goDial(ctx, dialler, acceptor.Addr().String())
		receive(t, asked, "call of Authorize")
		giveUp()
		left := result(t, got)
		wantUnreachable(t, left.err, acceptor.Addr().String())
		if left.peer != nil || !errors.Is(left.err, context.Canceled) {
			t.Errorf("the caller that left got %+v", left)
		}
		wantOpen(t, first, acceptor.next(t).peer)
	})
	// far ends the connection while the second caller is decided.
	for name, code := range map[string]quicgo.ApplicationErrorCode{"is lost": closedCode, "is refused": refusedCode} {
		t.Run("the kept connection "+name+" while a caller is decided", func(t *testing.T) {
			acceptor := newParty(t, ca, "acceptor", nil)
			var calls atomic.Int32
			dialler := newParty(t, ca, "dialler", nil, func(c *Config) {
				c.Authorize = func(ctx context.Context, _ *Peer, _ []*x509.Certificate) error {
					if calls.Add(1) == 2 {
						far := <-acceptor.asked
						_ = far.peer.conn.CloseWithError(code, "")
						<-ctx.Done()
					}
					return nil
				}
			})
			first := mustDial(t, dialler, acceptor)
			got := result(t, goDial(testContext(t), dialler, acceptor.Addr().String()))
			if code == refusedCode {
				wantRefused(t, got.err, acceptor.Addr(), true)
				return
			}
			if got.err != nil || got.peer == first {
				t.Fatalf("got %+v, want another connection", got)
			}
			wantOpen(t, got.peer)
		})
	}
}

// A dial nobody waits for any more leaves no connection behind, and the next
// call does not get its result.
func TestDial_GivenUpByEveryCaller(t *testing.T) {
	ca := newTestCA(t)
	gate, edit := gated()
	dialler, acceptor := newParty(t, ca, "dialler", nil, edit), newParty(t, ca, "acceptor", nil)
	addr := acceptor.Addr().String()

	ctx, giveUp := context.WithCancel(testContext(t))
	only := goDial(ctx, dialler, addr)
	given, far := dialler.next(t).peer, acceptor.next(t).peer
	giveUp()
	wantUnreachable(t, result(t, only).err, addr)
	if _, addrs := dialler.waiting(addr); addrs != 0 {
		t.Errorf("the endpoint keeps %d addresses", addrs)
	}
	// Authorize still runs: the connection does not wait for it, and what it
	// answers later is no refusal.
	if err := ended(t, given); !errors.Is(err, context.Canceled) {
		t.Errorf("the connection ended with %v", err)
	}
	var refused *PeerRefusedError
	if err := ended(t, far); errors.As(err, &refused) {
		t.Errorf("the far end was told of a refusal: %v", err)
	}
	close(gate)

	if peer := mustDial(t, dialler, acceptor); peer == given || peer.Context().Err() != nil {
		t.Error("the next dial got the connection that was given up")
	}
}

// A hook that ends because this end stopped waiting has not refused the peer,
// and the far end is not told that it did.
func TestDial_GivingUpIsNoRefusal(t *testing.T) {
	ca := newTestCA(t)
	for name, tc := range map[string]struct {
		stop func(dialler *party, giveUp context.CancelFunc)
		want func(error) bool
	}{
		"the caller gives up": {
			stop: func(_ *party, giveUp context.CancelFunc) { giveUp() },
			want: func(err error) bool { return errors.Is(err, context.Canceled) },
		},
		"the endpoint closes": {
			stop: func(dialler *party, _ context.CancelFunc) { _ = dialler.Close() },
			want: func(err error) bool { var closed *EndpointClosedError; return errors.As(err, &closed) },
		},
	} {
		t.Run(name, func(t *testing.T) {
			acceptor := newParty(t, ca, "acceptor", nil)
			dialler := newParty(t, ca, "dialler", nil, func(c *Config) {
				ask := c.Authorize
				c.Authorize = func(ctx context.Context, peer *Peer, chain []*x509.Certificate) error {
					_ = ask(ctx, peer, chain)
					<-ctx.Done()
					return fmt.Errorf("ask: %w", ctx.Err())
				}
			})
			ctx, giveUp := context.WithCancel(testContext(t))
			defer giveUp()
			got := goDial(ctx, dialler, acceptor.Addr().String())
			near, far := dialler.next(t).peer, acceptor.next(t).peer
			tc.stop(dialler, giveUp)

			var refused *PeerRefusedError
			for end, err := range map[string]error{"Dial": result(t, got).err, "the near end": ended(t, near)} {
				if !tc.want(err) || errors.As(err, &refused) {
					t.Errorf("%s got %T %v", end, err, err)
				}
			}
			if err := ended(t, far); errors.As(err, &refused) {
				t.Errorf("the far end was told of a refusal: %v", err)
			}
		})
	}
}

func TestDial_RedialsUntilThePeerAnswers(t *testing.T) {
	const internalError = cryptoErrorBase + 80 // the alert of a server that fails
	ca := newTestCA(t)
	// refusing opens an acceptor that refuses the first n handshakes.
	refusing := func(t *testing.T, n int32) (*party, *atomic.Int32) {
		t.Helper()
		var seen atomic.Int32
		return newParty(t, ca, "acceptor", nil, func(c *Config) {
			c.TLS.Server.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) {
				if seen.Add(1) <= n {
					return nil, errors.New("not yet")
				}
				return nil, nil
			}
		}), &seen
	}

	t.Run("two handshakes are refused", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil)
		acceptor, seen := refusing(t, 2)
		mustDial(t, dialler, acceptor)
		if n := seen.Load(); n != 3 {
			t.Errorf("the peer saw %d handshakes, want 3", n)
		}
		acceptor.next(t)
		acceptor.notAsked(t)
		dialler.next(t)
		dialler.notAsked(t)
	})
	t.Run("every handshake is refused", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil)
		acceptor, seen := refusing(t, 1<<30)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err := dialler.Dial(ctx, acceptor.Addr().String())
		wantUnreachable(t, err, acceptor.Addr().String())
		var last *quicgo.TransportError
		if !errors.Is(err, context.DeadlineExceeded) || !errors.As(err, &last) || last.ErrorCode != internalError {
			t.Errorf("got %v, want the deadline and the last attempt's error", err)
		}
		// The waits grow: at the shortest they allow seven attempts.
		if n := seen.Load(); n < 2 || n > 7 {
			t.Errorf("the peer saw %d handshakes in 3 seconds", n)
		}
	})
	// A hook that ends with its context has not refused the peer.
	for name, hookError := range map[string]func(context.Context) error{
		"accepts":                     func(context.Context) error { return nil },
		"returns its context's error": func(ctx context.Context) error { return fmt.Errorf("ask: %w", ctx.Err()) },
		"returns its context's cause": func(ctx context.Context) error { return fmt.Errorf("ask: %w", context.Cause(ctx)) },
	} {
		t.Run("the connection is lost while Authorize runs, which "+name, func(t *testing.T) {
			acceptor := newParty(t, ca, "acceptor", nil)
			var calls atomic.Int32
			dialler := newParty(t, ca, "dialler", nil, func(c *Config) {
				c.Authorize = func(ctx context.Context, _ *Peer, _ []*x509.Certificate) error {
					if calls.Add(1) > 1 {
						return nil
					}
					far := <-acceptor.asked
					_ = far.peer.conn.CloseWithError(closedCode, "")
					<-ctx.Done()
					return hookError(ctx)
				}
			})
			if err := mustDial(t, dialler, acceptor).Context().Err(); err != nil {
				t.Errorf("Dial returned a connection that ended: %v", err)
			}
			if n := calls.Load(); n != 2 {
				t.Errorf("Authorize was asked %d times, want 2", n)
			}
		})
	}
}

// What another attempt would only meet again is returned at once.
func TestDial_WhatIsFinalIsNotDialledAgain(t *testing.T) {
	ca := newTestCA(t)

	t.Run("this end refuses", func(t *testing.T) {
		reason := errors.New("no standing")
		dialler, acceptor := newParty(t, ca, "dialler", reason), newParty(t, ca, "acceptor", nil)
		_, err := dialler.Dial(testContext(t), acceptor.Addr().String())
		if refused := wantRefused(t, err, acceptor.Addr(), false); !errors.Is(refused, reason) {
			t.Errorf("the reason is lost: %v", refused)
		}
		dialler.next(t)
		dialler.notAsked(t)
	})
	t.Run("no protocol in common", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil)
		acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) {
			pair, err := tlsconfig.QUIC(tlsconfig.QUICOptions{Server: &tlsconfig.ServerOptions{
				Certificates: []tls.Certificate{*ca.leaf(t, "acceptor")},
				ClientAuth:   tls.RequireAndVerifyClientCert,
				ClientCAs:    ca.pool,
				NextProtos:   []string{"other"},
			}})
			if err != nil {
				t.Fatal(err)
			}
			c.TLS = pair
		})
		_, err := dialler.Dial(testContext(t), acceptor.Addr().String())
		wantUnreachable(t, err, acceptor.Addr().String())
		var alert *quicgo.TransportError
		if !errors.As(err, &alert) || alert.ErrorCode != noProtocol || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want the peer's alert at once", err)
		}
	})
	// What the peer presents does not pass this end's check.
	stranger, key := newTestCA(t).leaf(t, "stranger"), ca.leaf(t, "other").PrivateKey
	p384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	for name, tc := range map[string]struct {
		present tls.Certificate
		refused bool
		alert   quicgo.TransportErrorCode
	}{
		"a certificate of another CA":        {*stranger, true, cryptoErrorBase + 42},
		"a certificate without its key":      {tls.Certificate{Certificate: ca.leaf(t, "x").Certificate, PrivateKey: key}, true, cryptoErrorBase + 51},
		"a certificate for another key type": {tls.Certificate{Certificate: ca.leaf(t, "x").Certificate, PrivateKey: p384}, false, illegalParameter},
		"a certificate that is none":         {tls.Certificate{Certificate: [][]byte{[]byte("none")}, PrivateKey: key}, false, decodeError},
	} {
		t.Run(name, func(t *testing.T) {
			var seen atomic.Int32
			dialler := newParty(t, ca, "dialler", nil)
			acceptor := newParty(t, ca, "acceptor", nil, func(c *Config) {
				c.TLS.Server.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) {
					seen.Add(1)
					return &tc.present, nil
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := dialler.Dial(ctx, acceptor.Addr().String())
			if tc.refused {
				wantRefused(t, err, acceptor.Addr(), false)
			} else {
				wantUnreachable(t, err, acceptor.Addr().String())
			}
			var alert *quicgo.TransportError
			if !errors.As(err, &alert) || alert.ErrorCode != tc.alert || errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("got %v, want alert %v at once", err, tc.alert)
			}
			if n := seen.Load(); n != 1 {
				t.Errorf("the peer saw %d handshakes, want 1", n)
			}
			dialler.notAsked(t)
		})
	}
	t.Run("the socket is gone", func(t *testing.T) {
		dialler := newParty(t, ca, "dialler", nil)
		_ = dialler.cfg.PacketConn.Close()
		_, err := dialler.Dial(testContext(t), "127.0.0.1:1")
		wantUnreachable(t, err, "127.0.0.1:1")
		if errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("got %v, want the error of the socket at once", err)
		}
	})
}

// The far end is told of a refusal once it completed the handshake. The caller
// does not wait for that.
func TestDial_ARefusalDoesNotWaitForTheFarEnd(t *testing.T) {
	ca := newTestCA(t)
	dialler, acceptor := newParty(t, ca, "dialler", nil), newParty(t, ca, "acceptor", nil)
	peer := newPeer(mustDial(t, dialler, acceptor).conn, make(chan struct{}), nil)
	reason := errors.New("no standing")

	start := time.Now()
	err := peer.decide(testContext(t), func(context.Context, *Peer, []*x509.Certificate) error { return reason })
	if took := time.Since(start); took >= confirmLimit {
		t.Errorf("the refusal took %v", took)
	}
	if refused := wantRefused(t, err, acceptor.Addr(), false); !errors.Is(refused, reason) {
		t.Errorf("the reason is lost: %v", refused)
	}
	wantRefused(t, ended(t, acceptor.next(t).peer), dialler.Addr(), true)
}

func TestPeer_SilentPeerIsDroppedAtTheIdleBound(t *testing.T) {
	const keepAlive, idle = 200 * time.Millisecond, time.Second
	ca := newTestCA(t)
	dialler := newParty(t, ca, "dialler", nil, func(c *Config) { c.KeepAlive, c.IdleTimeout = keepAlive, idle })
	acceptor := newParty(t, ca, "acceptor", nil)
	peer := mustDial(t, dialler, acceptor)

	// Nobody sends anything, and the keep-alive holds the connection.
	select {
	case <-peer.Context().Done():
		t.Fatalf("the idle connection ended: %v", context.Cause(peer.Context()))
	case <-time.After(2 * idle):
	}

	_ = acceptor.cfg.PacketConn.Close()
	start := time.Now()
	var silent *quicgo.IdleTimeoutError
	if err := ended(t, peer); !errors.As(err, &silent) {
		t.Errorf("the connection ended with %v", err)
	}
	// The rest is for a slow machine; the default bound is 30 seconds.
	if took := time.Since(start); took > keepAlive+idle+3*time.Second {
		t.Errorf("the silent peer was dropped after %v", took)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := dialler.Dial(ctx, acceptor.Addr().String())
	wantUnreachable(t, err, acceptor.Addr().String())
}

func TestEndpoint_CloseEndsWhatIsKeptAndLeavesNoGoroutine(t *testing.T) {
	ca := newTestCA(t)
	e := newParty(t, ca, "closing", nil)
	far := []*party{newParty(t, ca, "one", nil), newParty(t, ca, "two", nil)}
	kept := []*Peer{mustDial(t, e, far[0]), mustDial(t, e, far[1])}

	// Two calls wait for a peer that never answers, one between two attempts.
	silent := newSocket(t).LocalAddr().String()
	waiting := []<-chan dialled{
		goDial(testContext(t), e, silent), goDial(testContext(t), e, silent),
		goDial(testContext(t), e, "host.invalid:1"),
	}
	eventually(t, "the calls wait", func() bool {
		shared, _ := e.waiting(silent)
		alone, _ := e.waiting("host.invalid:1")
		return shared == 2 && alone == 1
	})

	if err := e.Close(); err != nil {
		t.Fatal(err)
	}
	var closed *EndpointClosedError
	for _, peer := range kept {
		if err := ended(t, peer); !errors.As(err, &closed) {
			t.Errorf("a kept connection ended with %v", err)
		}
	}
	for _, got := range waiting {
		if d := result(t, got); d.peer != nil || !errors.As(d.err, &closed) {
			t.Errorf("a waiting dial got %v, %v", d.peer, d.err)
		}
	}

	for _, p := range far {
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	var left string
	defer func() {
		if t.Failed() {
			t.Log(left)
		}
	}()
	eventually(t, "every goroutine of the closed endpoints ends", func() bool {
		buf := make([]byte, 1<<20)
		left = string(buf[:runtime.Stack(buf, true)])
		return !strings.Contains(left, "quiclink.(*") && !strings.Contains(left, "quic-go.(*")
	})
	if _, addrs := e.waiting(silent); addrs != 0 {
		t.Errorf("the closed endpoint keeps %d addresses", addrs)
	}
}

// A call that ends with the endpoint is no longer counted, though the dial it
// waited for still runs.
func TestDial_LeavesWhenTheEndpointCloses(t *testing.T) {
	ca := newTestCA(t)
	gate, edit := gated()
	defer close(gate)
	dialler, acceptor := newParty(t, ca, "dialler", nil, edit), newParty(t, ca, "acceptor", nil)
	addr := acceptor.Addr().String()
	got := []<-chan dialled{goDial(testContext(t), dialler, addr), goDial(testContext(t), dialler, addr)}
	eventually(t, "two calls wait", func() bool { calls, _ := dialler.waiting(addr); return calls == 2 })
	dialler.next(t)
	dialler.keep.mu.Lock()
	k := dialler.keep.byAddr[addr]
	dialler.keep.mu.Unlock()

	if err := dialler.Close(); err != nil {
		t.Fatal(err)
	}
	var closed *EndpointClosedError
	for _, call := range got {
		if d := result(t, call); d.peer != nil || !errors.As(d.err, &closed) {
			t.Errorf("got %+v, want an *EndpointClosedError", d)
		}
	}
	dialler.keep.mu.Lock()
	defer dialler.keep.mu.Unlock()
	if k.waiting != 0 {
		t.Errorf("%d calls are counted after every one returned", k.waiting)
	}
}

func TestConfig_KeepOpen(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg             Config
		transport       quicgo.Config
		keepAlive, idle time.Duration
		refused         string
	}{
		"defaults":                     {keepAlive: 10 * time.Second, idle: 30 * time.Second},
		"a long bound":                 {cfg: Config{IdleTimeout: time.Hour}, keepAlive: 10 * time.Second, idle: time.Hour},
		"a short bound":                {cfg: Config{IdleTimeout: 3 * time.Second}, keepAlive: time.Second, idle: 3 * time.Second},
		"both":                         {cfg: Config{KeepAlive: time.Second, IdleTimeout: 5 * time.Second}, keepAlive: time.Second, idle: 5 * time.Second},
		"the transport's":              {transport: quicgo.Config{KeepAlivePeriod: 2 * time.Second, MaxIdleTimeout: 9 * time.Second}, keepAlive: 2 * time.Second, idle: 9 * time.Second},
		"Config before the transport":  {cfg: Config{KeepAlive: time.Second, IdleTimeout: 5 * time.Second}, transport: quicgo.Config{KeepAlivePeriod: 2 * time.Second, MaxIdleTimeout: 9 * time.Second}, keepAlive: time.Second, idle: 5 * time.Second},
		"a negative keep-alive":        {cfg: Config{KeepAlive: -1}, refused: "KeepAlive"},
		"a negative bound":             {cfg: Config{IdleTimeout: -1}, refused: "IdleTimeout"},
		"a keep-alive past the middle": {cfg: Config{KeepAlive: 3 * time.Second, IdleTimeout: 5 * time.Second}, refused: "KeepAlive"},
	} {
		t.Run(name, func(t *testing.T) {
			err := tc.cfg.keepOpen(&tc.transport)
			if tc.refused != "" {
				var refused *ConfigError
				if !errors.As(err, &refused) || refused.Field != tc.refused {
					t.Errorf("got %v, want a *ConfigError for %s", err, tc.refused)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.transport.KeepAlivePeriod != tc.keepAlive || tc.transport.MaxIdleTimeout != tc.idle {
				t.Errorf("got keep-alive %v and bound %v, want %v and %v",
					tc.transport.KeepAlivePeriod, tc.transport.MaxIdleTimeout, tc.keepAlive, tc.idle)
			}
		})
	}
	t.Run("New refuses it", func(t *testing.T) {
		ca := newTestCA(t)
		e, err := New(Config{
			PacketConn: newSocket(t),
			TLS:        ca.tls(t, ca.leaf(t, "x")),
			Authorize:  func(context.Context, *Peer, []*x509.Certificate) error { return nil },
			KeepAlive:  -1,
		})
		var refused *ConfigError
		if !errors.As(err, &refused) || e != nil {
			t.Errorf("got %v, %v, want a *ConfigError", e, err)
		}
	})
}

func TestJittered_StaysWithinAFifth(t *testing.T) {
	for range 1000 {
		if got := jittered(maxRedialWait); got < maxRedialWait*4/5 || got > maxRedialWait*6/5 {
			t.Fatalf("jittered(%v) = %v", maxRedialWait, got)
		}
	}
}
