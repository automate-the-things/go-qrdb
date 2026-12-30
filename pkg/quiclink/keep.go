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
	"crypto/rand"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

const (
	// defaultIdleTimeout is the idle bound when none is configured.
	defaultIdleTimeout = 30 * time.Second
	// maxDefaultKeepAlive caps the keep-alive when none is configured. Address
	// translators commonly drop a silent UDP mapping after 30 seconds.
	maxDefaultKeepAlive = 10 * time.Second

	// firstRedialWait is the wait after the first attempt that failed. Each
	// further wait is 8/5 of the one before, up to maxRedialWait.
	firstRedialWait = 100 * time.Millisecond
	maxRedialWait   = 2 * time.Second
)

// keepOpen sets the keep-alive and the idle bound of the endpoint's
// connections in quic. What Config leaves zero is what quic has, or the
// default.
func (c *Config) keepOpen(quic *quicgo.Config) error {
	if c.IdleTimeout < 0 {
		return &ConfigError{Field: "IdleTimeout", Reason: "must not be negative"}
	}
	if c.KeepAlive < 0 {
		return &ConfigError{Field: "KeepAlive", Reason: "must not be negative"}
	}
	idle := firstSet(c.IdleTimeout, quic.MaxIdleTimeout, defaultIdleTimeout)
	keepAlive := firstSet(c.KeepAlive, quic.KeepAlivePeriod, min(idle/3, maxDefaultKeepAlive))
	if keepAlive > idle/2 {
		return &ConfigError{Field: "KeepAlive", Reason: "must be at most half of the idle timeout"}
	}
	quic.MaxIdleTimeout, quic.KeepAlivePeriod = idle, keepAlive
	return nil
}

// firstSet returns the first of ds that is positive.
func firstSet(ds ...time.Duration) time.Duration {
	for _, d := range ds {
		if d > 0 {
			return d
		}
	}
	return 0
}

// keeper holds the connection to each dialled address, or the dial making it.
type keeper struct {
	mu     sync.Mutex
	byAddr map[string]*kept
}

// kept is one dialled address.
type kept struct {
	// done is closed when the dial ended, after peer and err were set.
	done chan struct{}
	peer *Peer
	err  error
	// giveUp ends the dial.
	giveUp context.CancelFunc

	// waiting counts the calls of Dial on this dial, and failed is why its
	// last attempt made no connection. keeper.mu guards both.
	waiting int
	failed  error
}

// ended reports whether the dial made a connection that has ended since.
func (k *kept) ended() bool {
	select {
	case <-k.done:
		return k.err != nil || k.peer.ctx.Err() != nil || k.peer.conn.Context().Err() != nil
	default:
		return false
	}
}

// dialKept returns the connection kept for addr. When there is none it waits,
// until ctx ends, for the one dial that all calls for addr share.
func (e *Endpoint) dialKept(ctx context.Context, addr string) (*Peer, error) {
	k := e.join(addr)
	select {
	case <-k.done:
	case <-ctx.Done():
	case <-e.ctx.Done():
		// The dial ends too, but a Config.Authorize it runs may take its time.
		return nil, &EndpointClosedError{}
	}
	return e.leave(ctx, addr, k)
}

// join returns what is kept for addr, and starts a dial when there is no
// connection and no dial under way.
func (e *Endpoint) join(addr string) *kept {
	e.keep.mu.Lock()
	defer e.keep.mu.Unlock()
	if k := e.keep.byAddr[addr]; k != nil && !k.ended() {
		k.waiting++
		return k
	}
	// The dial serves every caller, so it has the context of none.
	ctx, cancel := context.WithCancel(e.ctx)
	k := &kept{done: make(chan struct{}), giveUp: cancel, waiting: 1}
	if e.keep.byAddr == nil {
		e.keep.byAddr = map[string]*kept{}
	}
	e.keep.byAddr[addr] = k
	go e.redial(ctx, addr, k)
	return k
}

// leave returns the result of the dial or, when ctx ended first, the typed
// error. A dial that nobody waits for any more is given up.
func (e *Endpoint) leave(ctx context.Context, addr string, k *kept) (*Peer, error) {
	e.keep.mu.Lock()
	defer e.keep.mu.Unlock()
	k.waiting--
	select {
	case <-k.done:
		return k.peer, k.err
	default:
	}
	if k.waiting == 0 {
		e.forget(addr, k)
		k.giveUp()
	}
	err := context.Cause(ctx)
	if k.failed != nil {
		err = fmt.Errorf("%w; the last attempt: %w", err, k.failed)
	}
	return nil, &PeerUnreachableError{Addr: addr, Err: err}
}

// forget drops k unless another took its place. The caller holds keeper.mu.
func (e *Endpoint) forget(addr string, k *kept) {
	if e.keep.byAddr[addr] == k {
		delete(e.keep.byAddr, addr)
	}
}

// redial dials addr until a peer answers or ctx ends, and sets the result of k.
func (e *Endpoint) redial(ctx context.Context, addr string, k *kept) {
	peer, err := e.dialOnce(ctx, addr)
	for wait := firstRedialWait; again(err); wait = min(wait*8/5, maxRedialWait) {
		e.keep.mu.Lock()
		k.failed = errors.Unwrap(err)
		e.keep.mu.Unlock()
		if !pause(ctx, jittered(wait)) {
			if e.ctx.Err() != nil {
				err = &EndpointClosedError{}
			}
			break
		}
		peer, err = e.dialOnce(ctx, addr)
	}

	e.keep.mu.Lock()
	wanted := e.keep.byAddr[addr] == k
	k.peer, k.err = peer, err
	close(k.done)
	if err != nil {
		e.forget(addr, k)
	}
	e.keep.mu.Unlock()
	k.giveUp()

	switch {
	case peer == nil:
	case !wanted:
		// Every caller left while the connection was being made.
		peer.close(closedCode, context.Canceled)
	default:
		context.AfterFunc(peer.ctx, func() {
			e.keep.mu.Lock()
			defer e.keep.mu.Unlock()
			e.forget(addr, k)
		})
	}
}

// noProtocol is the TLS alert no_application_protocol: the far end answered,
// and it speaks none of the protocols this end offers.
const noProtocol = cryptoErrorBase + 120

// again reports whether another attempt may succeed where err ended one. A
// refusal is final, and so is what the next attempt would only meet again: an
// address that is none, a socket that is gone, no protocol in common.
func again(err error) bool {
	var (
		unreachable *PeerUnreachableError
		badAddr     *net.AddrError
		alert       *quicgo.TransportError
	)
	switch {
	case !errors.As(err, &unreachable), errors.As(err, &badAddr), errors.Is(err, quicgo.ErrTransportClosed):
		return false
	case errors.As(err, &alert):
		return alert.ErrorCode != noProtocol
	default:
		return true
	}
}

// pause waits for d and reports false when ctx ended first.
func pause(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// jittered spreads d by up to a fifth either way, so that endpoints waiting
// for one peer do not all dial it at the same moment.
func jittered(d time.Duration) time.Duration {
	var b [1]byte
	_, _ = rand.Read(b[:]) // never fails
	return d*4/5 + d*2/5*time.Duration(b[0])/255
}

// decide is authorize for the end that dialled. It returns a refusal as soon as
// it is known: authorize goes on to tell the far end, which waits for that end
// to complete the handshake and may outlast the caller. When ctx ends first it
// closes the connection at once, whatever the hook does: its answer comes too
// late to count.
func (p *Peer) decide(ctx context.Context, hook func(context.Context, *Peer, []*x509.Certificate) error) error {
	decided := make(chan error, 1)
	go func() { decided <- p.authorize(ctx, hook) }()
	select {
	case err := <-decided:
		return err
	case <-ctx.Done():
		p.close(closedCode, p.givenUp())
		return p.endedAs()
	case <-p.ctx.Done():
	}
	var refused *PeerRefusedError
	if errors.As(context.Cause(p.ctx), &refused) {
		return refused
	}
	return <-decided
}

// endedAs returns the typed error of a connection that ended.
func (p *Peer) endedAs() error {
	cause := context.Cause(p.ctx)
	var (
		refused *PeerRefusedError
		closed  *EndpointClosedError
	)
	if errors.As(cause, &refused) || errors.As(cause, &closed) {
		return cause
	}
	return &PeerUnreachableError{Addr: p.addr(), Err: cause}
}
