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
	// declined says that err is Config.Authorize's refusal. It was asked for
	// the call that began the dial, so it decides for no other.
	declined bool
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

// forAnother reports whether the dial ended with a refusal that concerns only
// the call that began it.
func (k *kept) forAnother() bool {
	select {
	case <-k.done:
		return k.declined
	default:
		return false
	}
}

// dialKept returns the connection kept for addr. When there is none it waits,
// until ctx ends, for the one dial that all calls for addr share. Every call
// has its own decision of Config.Authorize: the one that began the dial has it
// from the dial, each other one asks with its ctx.
func (e *Endpoint) dialKept(ctx context.Context, addr string) (*Peer, error) {
	for {
		k, began := e.join(ctx, addr)
		select {
		case <-k.done:
		case <-ctx.Done():
		case <-e.ctx.Done():
		}
		peer, err := e.leave(ctx, addr, k)
		switch {
		case began:
			return peer, err
		case err == nil:
			err = peer.askFor(ctx, addr, e.cfg.Authorize)
			if err == nil {
				return peer, nil
			}
			// A connection lost meanwhile is made again.
			if ctx.Err() != nil || !again(err) {
				return nil, err
			}
		case !k.forAnother():
			return nil, err
		}
	}
}

// join returns what is kept for addr. When there is no connection and no dial
// under way it starts one, and reports that this call began it.
func (e *Endpoint) join(ctx context.Context, addr string) (k *kept, began bool) {
	e.keep.mu.Lock()
	defer e.keep.mu.Unlock()
	if k := e.keep.byAddr[addr]; k != nil && !k.ended() {
		k.waiting++
		return k, false
	}
	// Config.Authorize sees the values of the call it decides for. The dial
	// serves every caller, so it does not end with that call.
	ctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(e.ctx, cancel)
	k = &kept{done: make(chan struct{}), giveUp: func() { stop(); cancel() }, waiting: 1}
	if e.keep.byAddr == nil {
		e.keep.byAddr = map[string]*kept{}
	}
	e.keep.byAddr[addr] = k
	go e.redial(ctx, addr, k)
	return k, true
}

// leave returns the result of the dial or, when ctx ended first, the typed
// error. A dial that nobody waits for any more is given up. Every call that
// joined leaves once.
func (e *Endpoint) leave(ctx context.Context, addr string, k *kept) (*Peer, error) {
	e.keep.mu.Lock()
	defer e.keep.mu.Unlock()
	k.waiting--
	if e.ctx.Err() != nil {
		// The dial ends too, but a Config.Authorize it runs may take its time.
		return nil, &EndpointClosedError{}
	}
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
	var refused *PeerRefusedError
	declined := peer != nil && errors.As(err, &refused) && !refused.Remote
	if err != nil {
		peer = nil
	}

	e.keep.mu.Lock()
	wanted := e.keep.byAddr[addr] == k
	k.peer, k.err, k.declined = peer, err, declined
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

// This end sends these TLS alerts when it cannot use what the far end presents:
// a certificate whose key does not fit the signature, and one it cannot parse.
const (
	illegalParameter = cryptoErrorBase + 47
	decodeError      = cryptoErrorBase + 50
)

// again reports whether another attempt may succeed where err ended one. A
// refusal is final, which a failed check of a certificate is too, and so is
// what the next attempt would only meet again: an address that is none, a
// socket that is gone, no protocol in common, a handshake this end cannot use.
func again(err error) bool {
	var (
		refused     *PeerRefusedError
		unreachable *PeerUnreachableError
		badAddr     *net.AddrError
		alert       *quicgo.TransportError
	)
	switch {
	case errors.As(err, &refused): // whatever the refusal wraps
		return false
	case !errors.As(err, &unreachable), errors.As(err, &badAddr), errors.Is(err, quicgo.ErrTransportClosed):
		return false
	case errors.As(err, &alert):
		unusable := !alert.Remote && (alert.ErrorCode == illegalParameter || alert.ErrorCode == decodeError)
		return alert.ErrorCode != noProtocol && !unusable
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

// askFor asks hook about a kept peer for one more call of Dial, whose context
// and address are ctx and addr. The answer concerns that call alone: the
// connection stays open for the others.
func (p *Peer) askFor(ctx context.Context, addr string, hook func(context.Context, *Peer, []*x509.Certificate) error) error {
	type answer struct {
		undecided bool
		err       error
	}
	answered := make(chan answer, 1)
	go func() {
		undecided, err := p.ask(ctx, hook)
		answered <- answer{undecided, err}
	}()
	got := answer{undecided: true}
	select {
	case got = <-answered:
	case <-ctx.Done():
	case <-p.ctx.Done():
	}
	switch {
	case got.err != nil && !got.undecided:
		return &PeerRefusedError{Addr: p.addr(), Err: got.err}
	case ctx.Err() != nil && got.undecided:
		return &PeerUnreachableError{Addr: addr, Err: context.Cause(ctx)}
	case p.ctx.Err() != nil:
		return p.endedAs()
	default:
		return nil
	}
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
