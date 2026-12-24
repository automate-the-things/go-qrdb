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
	"context"
	"net"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/internal/webtransport"
)

// A compile-time pin of the WebTransport surface the aliases in
// webtransport.go export (row webtransport-upstream, #1688): every method
// of the session and stream types with the signature the library declares
// today, the error types' fields and the code types' kinds. A library
// that changes any of them stops this file compiling, before an embedder
// finds out.

type wtSessionAPI interface {
	Context() context.Context
	AcceptStream(ctx context.Context) (*webtransport.Stream, error)
	AcceptUniStream(ctx context.Context) (*webtransport.ReceiveStream, error)
	OpenStream() (*webtransport.Stream, error)
	OpenStreamSync(ctx context.Context) (*webtransport.Stream, error)
	OpenUniStream() (*webtransport.SendStream, error)
	OpenUniStreamSync(ctx context.Context) (*webtransport.SendStream, error)
	LocalAddr() net.Addr
	RemoteAddr() net.Addr
	CloseWithError(code WebTransportSessionErrorCode, msg string) error
	SendDatagram(b []byte) error
	ReceiveDatagram(ctx context.Context) ([]byte, error)
	SessionState() webtransport.SessionState
}

type wtStreamAPI interface {
	StreamID() quic.StreamID
	Read(b []byte) (int, error)
	Write(b []byte) (int, error)
	Close() error
	CancelRead(code WebTransportStreamErrorCode)
	CancelWrite(code WebTransportStreamErrorCode)
	Context() context.Context
	SetDeadline(t time.Time) error
	SetReadDeadline(t time.Time) error
	SetWriteDeadline(t time.Time) error
}

type wtSendStreamAPI interface {
	StreamID() quic.StreamID
	Write(b []byte) (int, error)
	Close() error
	CancelWrite(code WebTransportStreamErrorCode)
	Context() context.Context
	SetWriteDeadline(t time.Time) error
}

type wtReceiveStreamAPI interface {
	StreamID() quic.StreamID
	Read(b []byte) (int, error)
	CancelRead(code WebTransportStreamErrorCode)
	SetReadDeadline(t time.Time) error
}

var (
	_ wtSessionAPI       = (*WebTransportSession)(nil)
	_ wtStreamAPI        = (*webtransport.Stream)(nil)
	_ wtSendStreamAPI    = (*webtransport.SendStream)(nil)
	_ wtReceiveStreamAPI = (*webtransport.ReceiveStream)(nil)

	_ error = (*WebTransportSessionError)(nil)
	_ error = (*WebTransportStreamError)(nil)

	_ = WebTransportSessionError{Remote: true, ErrorCode: WebTransportSessionErrorCode(0), Message: ""}
	_ = WebTransportStreamError{ErrorCode: WebTransportStreamErrorCode(0), Remote: true}

	_ = webtransport.SessionState{ConnectionState: quic.ConnectionState{}, ApplicationProtocol: ""}

	_ = wtCodeKind[WebTransportSessionErrorCode]
	_ = wtCodeKind[WebTransportStreamErrorCode]
)

// wtCodeKind compiles only for a code type whose underlying type is uint32.
func wtCodeKind[T ~uint32]() {}

// webtransportStream is the bidirectional stream a session's AcceptStream
// and OpenStream return.
type webtransportStream = webtransport.Stream
