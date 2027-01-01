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
	"context"
	"crypto/tls"
	"io"
	"net"
	"time"

	quicgo "github.com/quic-go/quic-go"
)

// streamPeer is the far side of the connection a served stream belongs to:
// what authentication, the client-address limiter and the SO gate read of it.
type streamPeer interface {
	// TLSState returns the state of the connection's completed handshake,
	// with the peer's certificates.
	TLSState() tls.ConnectionState
	// RemoteAddr returns the peer's network address.
	RemoteAddr() net.Addr
}

// servedStream is the bidirectional stream handleStream serves one request
// on. Its methods behave as those of a quic-go stream do.
type servedStream interface {
	io.Reader
	io.Writer
	// Close ends the write side cleanly (a FIN); the read side stays open.
	io.Closer
	// CancelRead asks the peer to stop sending, with an application code.
	CancelRead(code uint64)
	// CancelWrite resets the write side with an application code, so the
	// peer never reads a clean end of stream.
	CancelWrite(code uint64)
	// SetReadDeadline bounds Read; an expired deadline wakes a blocked one.
	SetReadDeadline(t time.Time) error
	// SetWriteDeadline bounds Write; an expired deadline wakes a blocked one.
	SetWriteDeadline(t time.Time) error
	// Context ends when the write side does: closed or reset here, refused
	// by the peer, or gone with the connection.
	Context() context.Context
}

// quicPeer is the streamPeer of a quic-go connection.
type quicPeer struct {
	conn *quicgo.Conn
}

// TLSState returns the connection's TLS state.
func (p quicPeer) TLSState() tls.ConnectionState { return p.conn.ConnectionState().TLS }

// RemoteAddr returns the connection's remote address.
func (p quicPeer) RemoteAddr() net.Addr { return p.conn.RemoteAddr() }

// quicStream is the servedStream of a quic-go stream. Only the two cancel
// methods differ, by the type of the code they take.
type quicStream struct {
	*quicgo.Stream
}

// CancelRead aborts receiving on the stream with code.
func (s quicStream) CancelRead(code uint64) { s.Stream.CancelRead(quicgo.StreamErrorCode(code)) }

// CancelWrite aborts sending on the stream with code.
func (s quicStream) CancelWrite(code uint64) { s.Stream.CancelWrite(quicgo.StreamErrorCode(code)) }

var (
	_ streamPeer   = quicPeer{}
	_ servedStream = quicStream{}
)
