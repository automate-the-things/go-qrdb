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
	"errors"
	"fmt"
	"io"
	"strconv"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

const (
	// maxNameLen is the longest protocol name one length byte carries.
	maxNameLen = 255
	// defaultMaxIncomingStreams is the bound when neither the configuration
	// nor its TLS.Transport sets one.
	defaultMaxIncomingStreams = 100
	// unknownProtocolCode resets a stream that names no registered protocol.
	// Like refusedCode it is a number no other protocol is likely to use.
	unknownProtocolCode quicgo.StreamErrorCode = 0x716c7570
	// maxStreamCode is the largest code a QUIC frame carries (RFC 9000
	// section 16).
	maxStreamCode = 1<<62 - 1
)

// StreamHandler serves one stream the peer opened. It runs on a goroutine of
// its own, and the stream ends when it returns: what it wrote is delivered,
// and what it did not read is dropped. A handler that wants the peer to see a
// failure calls Stream.CancelWrite first.
type StreamHandler func(peer *Peer, stream *Stream)

// Stream is one bidirectional stream of a Peer. Reading and writing may go on
// at the same time; Close must not be called during a Write.
//
// An opened stream holds one of the far end's Config.MaxIncomingStreams until
// both directions ended: close it, and read it to its end or CancelRead it.
//
// When a refusal or this endpoint's Close ended the connection, Read and Write
// return the *PeerRefusedError or *EndpointClosedError that Peer.Context ends
// with. On a stream opened with Peer.OpenStream they return an
// *UnknownProtocolError when the far end serves no such protocol.
type Stream struct {
	quic *quicgo.Stream
	peer *Peer
	// protocol is the name this end opened the stream with; it is empty for a
	// plain stream and for one the far end opened.
	protocol string
}

// Read reads what the far end wrote. It returns io.EOF once the far end closed
// the stream and everything was read.
func (s *Stream) Read(b []byte) (int, error) {
	n, err := s.quic.Read(b)
	return n, s.peer.streamError(err, s.protocol)
}

// Write writes to the far end. It returns before the far end read the data.
func (s *Stream) Write(b []byte) (int, error) {
	n, err := s.quic.Write(b)
	return n, s.peer.streamError(err, s.protocol)
}

// Close ends what this end writes: the far end reads io.EOF after the last
// byte. Reading goes on. It returns an error when the stream was reset before,
// by CancelWrite or because the far end stopped reading.
func (s *Stream) Close() error { return s.quic.Close() }

// CancelRead asks the far end to stop writing, with an application code, and
// drops what was not read. A code above 1<<62-1, the largest QUIC carries, is
// sent as that number.
func (s *Stream) CancelRead(code uint64) { s.quic.CancelRead(streamCode(code)) }

// CancelWrite resets what this end writes, with an application code: the far
// end reads an error and no end of stream. It takes the codes CancelRead does.
func (s *Stream) CancelWrite(code uint64) { s.quic.CancelWrite(streamCode(code)) }

// SetReadDeadline bounds Read, also one that is waiting. The zero time removes
// the bound.
func (s *Stream) SetReadDeadline(t time.Time) error { return s.quic.SetReadDeadline(t) }

// SetWriteDeadline bounds Write, also one that is waiting. The zero time
// removes the bound.
func (s *Stream) SetWriteDeadline(t time.Time) error { return s.quic.SetWriteDeadline(t) }

// Context returns a context that ends when this end can write no more: it
// closed or reset the stream, the far end stopped reading, or the connection
// ended.
func (s *Stream) Context() context.Context { return s.quic.Context() }

func streamCode(code uint64) quicgo.StreamErrorCode {
	return quicgo.StreamErrorCode(min(code, maxStreamCode))
}

// UnknownProtocolError reports a stream whose protocol the far end does not
// serve.
type UnknownProtocolError struct {
	// Protocol is the name the stream was opened with.
	Protocol string
}

// Error implements error.
func (e *UnknownProtocolError) Error() string {
	return "quiclink: the peer serves no protocol " + strconv.Quote(e.Protocol)
}

// OpenStream opens a stream to the handler the far end registered for
// protocol, a name of 1 to 255 bytes. When the far end's
// Config.MaxIncomingStreams are open it waits for one to end, or for ctx.
//
// It does not wait for the far end to take the stream: that it serves no such
// protocol is the *UnknownProtocolError of a later Read or Write. The far end
// takes no stream before its Config.Authorize accepted this end.
func (p *Peer) OpenStream(ctx context.Context, protocol string) (*Stream, error) {
	if err := checkName(protocol); err != nil {
		return nil, err
	}
	s, err := p.openStream(ctx, protocol)
	if err != nil {
		return nil, err
	}
	// The preface: one length byte and the name. It fits a packet, so the
	// stream buffers it and Write does not wait.
	if _, err := s.Write(append([]byte{byte(len(protocol))}, protocol...)); err != nil {
		return nil, err
	}
	return s, nil
}

// OpenPlainStream opens a stream that carries only what the caller writes, for
// a far end that is no link endpoint and takes the connection's ALPN name as
// its protocol. A link endpoint serves no plain stream: it would take the
// first bytes for the name of a protocol. It waits as OpenStream does.
func (p *Peer) OpenPlainStream(ctx context.Context) (*Stream, error) {
	return p.openStream(ctx, "")
}

func (p *Peer) openStream(ctx context.Context, protocol string) (*Stream, error) {
	// A peer that is being closed may still have its connection.
	if p.ctx.Err() != nil {
		return nil, context.Cause(p.ctx)
	}
	quic, err := p.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, p.streamError(err, protocol)
	}
	return &Stream{quic: quic, peer: p, protocol: protocol}, nil
}

// streamError returns the typed error for err, which a stream of p opened for
// protocol returned.
func (p *Peer) streamError(err error, protocol string) error {
	if err == nil || errors.Is(err, io.EOF) {
		return err
	}
	var reset *quicgo.StreamError
	if errors.As(err, &reset) {
		if reset.Remote && reset.ErrorCode == unknownProtocolCode && protocol != "" {
			return &UnknownProtocolError{Protocol: protocol}
		}
		return err
	}
	// This end's own close put its reason in the context before it closed the
	// connection. What the far end did may reach the stream first.
	var (
		cause   = context.Cause(p.ctx)
		refused *PeerRefusedError
		closed  *EndpointClosedError
	)
	if errors.As(cause, &refused) || errors.As(cause, &closed) {
		return cause
	}
	if refused := refusal(p.addr(), err); refused != nil {
		return refused
	}
	return err
}

// streamHandlers holds the handler of each protocol name.
type streamHandlers struct {
	mu     sync.RWMutex
	byName map[string]StreamHandler
}

func (h *streamHandlers) get(protocol string) StreamHandler {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.byName[protocol]
}

// Handle registers the handler of the streams a peer opens for protocol, a
// name of 1 to 255 bytes, on the connections this endpoint dialled and on
// those it accepted. A name has one handler, and a second is refused.
//
// An endpoint with Config.Accept answers from New on, and refuses a stream
// that comes before its protocol is registered. Config.Authorize can hold the
// peers back until every handler is.
func (e *Endpoint) Handle(protocol string, handler StreamHandler) error {
	if err := checkName(protocol); err != nil {
		return err
	}
	if handler == nil {
		return fmt.Errorf("quiclink: protocol %q: the handler is nil", protocol)
	}
	h := &e.handlers
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.byName[protocol] != nil {
		return fmt.Errorf("quiclink: protocol %q has a handler", protocol)
	}
	if h.byName == nil {
		h.byName = map[string]StreamHandler{}
	}
	h.byName[protocol] = handler
	return nil
}

func checkName(protocol string) error {
	if n := len(protocol); n == 0 || n > maxNameLen {
		return fmt.Errorf("quiclink: a protocol name has 1 to %d bytes, not %d", maxNameLen, n)
	}
	return nil
}

// serveStreams serves the streams p opens until its connection ends. The
// caller has asked Config.Authorize about p.
func (e *Endpoint) serveStreams(p *Peer) {
	// QUIC's own limit makes the opener wait, but a stream the opener reset no
	// longer counts there while its handler still runs. A place here is held
	// until the handler returned.
	places := make(chan struct{}, max(0, e.quic.MaxIncomingStreams))
	for {
		select {
		case places <- struct{}{}:
		case <-p.ctx.Done():
			return
		}
		quic, err := p.conn.AcceptStream(p.ctx)
		if err != nil {
			return
		}
		// The preface is read there too: a slow opener holds up nobody else.
		go func() {
			defer func() { <-places }()
			e.serveStream(p, quic)
		}()
	}
}

// serveStream reads the preface and runs the handler of the protocol it names.
func (e *Endpoint) serveStream(p *Peer, quic *quicgo.Stream) {
	protocol, err := readPreface(quic)
	handler := e.handlers.get(protocol)
	if err != nil || handler == nil {
		quic.CancelRead(unknownProtocolCode)
		quic.CancelWrite(unknownProtocolCode)
		return
	}
	// A peer that is being closed gets nothing more.
	if p.ctx.Err() != nil {
		return
	}
	defer func() {
		quic.CancelRead(0)
		_ = quic.Close()
	}()
	handler(p, &Stream{quic: quic, peer: p})
}

// readPreface returns the protocol name a stream begins with. An empty name is
// returned as it is: no handler has it.
func readPreface(r io.Reader) (string, error) {
	var size [1]byte
	if _, err := io.ReadFull(r, size[:]); err != nil {
		return "", err
	}
	name := make([]byte, size[0])
	if _, err := io.ReadFull(r, name); err != nil {
		return "", err
	}
	return string(name), nil
}
