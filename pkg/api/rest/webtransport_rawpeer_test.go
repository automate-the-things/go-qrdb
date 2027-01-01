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
	"crypto/x509"
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/quicvarint"
)

// The raw WebTransport peer: a client that speaks QUIC, HTTP/3 and the
// draft-ietf-webtrans-http3-16 capsules by hand, so the contract tests in
// webtransport_contract_test.go can send what a well-behaved client never
// does (a FIN inside a capsule, an over-long WT_CLOSE_SESSION message, a
// stream for a session that is gone) and read every reset code off the
// wire. It imports nothing from the WebTransport library.

// Draft-16 wire values the raw peer writes and the tests read.
const (
	wtBidiStreamType = 0x41 // WT_STREAM, section 4.3
	wtUniStreamType  = 0x54 // section 4.2

	wtCloseSessionCapsule = 0x2843 // WT_CLOSE_SESSION, section 6

	// Section 5 flow-control SETTINGS.
	settingsWTInitialMaxStreamsUni  = 0x2b64
	settingsWTInitialMaxStreamsBidi = 0x2b65
	settingsWTInitialMaxData        = 0x2b61

	wtBufferedStreamRejected = 0x3994bd84 // WT_BUFFERED_STREAM_REJECTED
	wtSessionGone            = 0x170d7b68 // WT_SESSION_GONE
	wtFlowControlError       = 0x045d4487 // WT_FLOW_CONTROL_ERROR
)

// wtRawPeerOptions shapes the raw peer's connection.
type wtRawPeerOptions struct {
	// flowControl sends the section 5 SETTINGS, so the session negotiates
	// flow control. initialMaxStreamsBidi is the bidirectional stream
	// credit it grants (zero grants none).
	flowControl           bool
	initialMaxStreamsBidi uint64
	// streamWindow, when non-zero, is the QUIC stream receive window, so
	// the peer can withhold stream data credit.
	streamWindow uint64
	// maxIncomingStreams, when non-zero, is the QUIC limit of bidirectional
	// streams the server may open to the peer.
	maxIncomingStreams int64
}

// wtRawPeer is one QUIC connection to the server with one WebTransport
// session open on it.
type wtRawPeer struct {
	t       *testing.T
	conn    *quic.Conn
	connect *http3.RequestStream
	// cc is the HTTP/3 connection on conn, for plain requests beside the
	// session.
	cc *http3.RawClientConn
	// bidi receives the WebTransport bidirectional streams the server
	// opens, unread past nothing: the header is still on the stream.
	bidi chan *quic.Stream
}

// dialWTRawPeer connects to srv and opens a session on wtTestPath with a
// valid draft-16 handshake. The session's response must be 200.
func dialWTRawPeer(t *testing.T, srv *Server, pool *x509.CertPool, opts wtRawPeerOptions) *wtRawPeer {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	qcfg := &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true}
	if opts.streamWindow > 0 {
		qcfg.InitialStreamReceiveWindow = opts.streamWindow
		qcfg.MaxStreamReceiveWindow = opts.streamWindow
	}
	if opts.maxIncomingStreams > 0 {
		qcfg.MaxIncomingStreams = opts.maxIncomingStreams
	}
	conn, err := quic.DialAddr(ctx, srv.Addr(), wtClientTLS(pool), qcfg)
	if err != nil {
		t.Fatalf("DialAddr: %v", err)
	}
	t.Cleanup(func() { _ = conn.CloseWithError(0, "") })
	settings := map[uint64]uint64{settingsWTEnabled: 1}
	if opts.flowControl {
		settings[settingsWTInitialMaxStreamsBidi] = opts.initialMaxStreamsBidi
		settings[settingsWTInitialMaxStreamsUni] = 0
		settings[settingsWTInitialMaxData] = 1 << 20
	}
	cc := (&http3.Transport{EnableDatagrams: true, AdditionalSettings: settings}).NewRawClientConn(conn)
	p := &wtRawPeer{t: t, conn: conn, cc: cc, bidi: make(chan *quic.Stream, 16)}
	go func() {
		for {
			str, err := conn.AcceptStream(context.Background())
			if err != nil {
				return
			}
			// Every bidirectional stream a server opens to a WebTransport
			// client is a WebTransport stream: hand it over unread.
			select {
			case p.bidi <- str:
			default:
				str.CancelRead(0)
				str.CancelWrite(0)
			}
		}
	}()
	go func() {
		for {
			str, err := conn.AcceptUniStream(context.Background())
			if err != nil {
				return
			}
			go cc.HandleUnidirectionalStream(str)
		}
	}()

	req, err := http.NewRequestWithContext(t.Context(), http.MethodConnect, "https://"+srv.Addr()+wtTestPath, nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Proto = validWTHandshake.protocol
	req.Header.Set("Authorization", "Bearer good")
	str, err := cc.OpenRequestStream(ctx)
	if err != nil {
		t.Fatalf("OpenRequestStream: %v", err)
	}
	if err := str.SendRequestHeader(req); err != nil {
		t.Fatalf("SendRequestHeader: %v", err)
	}
	rsp, err := str.ReadResponse()
	if err != nil {
		t.Fatalf("ReadResponse: %v", err)
	}
	// The body reads the CONNECT stream, which the peer keeps reading
	// capsules from, and closing it stops that stream's read side: close it
	// only when the test ends.
	t.Cleanup(func() { _ = rsp.Body.Close() })
	if rsp.StatusCode != http.StatusOK {
		t.Fatalf("CONNECT status %d, want 200", rsp.StatusCode)
	}
	p.connect = str
	return p
}

// sessionID is the session's ID: its CONNECT stream's ID.
func (p *wtRawPeer) sessionID() uint64 { return uint64(p.connect.StreamID()) }

// writeCapsule writes a capsule of type typ and body on the CONNECT stream.
func (p *wtRawPeer) writeCapsule(typ uint64, body []byte) {
	p.t.Helper()
	if err := p.tryWriteCapsule(typ, body); err != nil {
		p.t.Fatalf("write on the CONNECT stream: %v", err)
	}
}

// tryWriteCapsule writes a capsule of type typ and body on the CONNECT
// stream and returns the write's error, for a test where the server may
// end the session before the write.
func (p *wtRawPeer) tryWriteCapsule(typ uint64, body []byte) error {
	_, err := p.connect.Write(append(quicvarint.Append(quicvarint.Append(nil, typ), uint64(len(body))), body...))
	return err
}

// writeConnect writes raw bytes on the CONNECT stream.
func (p *wtRawPeer) writeConnect(b []byte) {
	p.t.Helper()
	if _, err := p.connect.Write(b); err != nil {
		p.t.Fatalf("write on the CONNECT stream: %v", err)
	}
}

// closeSessionCapsule is a WT_CLOSE_SESSION body with code and msg.
func closeSessionCapsuleBody(code uint32, msg []byte) []byte {
	return append([]byte{byte(code >> 24), byte(code >> 16), byte(code >> 8), byte(code)}, msg...)
}

// finConnect closes the CONNECT stream's send side with a FIN.
func (p *wtRawPeer) finConnect() {
	p.t.Helper()
	if err := p.connect.Close(); err != nil {
		p.t.Fatalf("FIN on the CONNECT stream: %v", err)
	}
}

// readConnectEnd reads the CONNECT stream until it ends and returns how:
// fin is true for a clean FIN; otherwise code is the server's reset code.
func (p *wtRawPeer) readConnectEnd(timeout time.Duration) (fin bool, code uint64) {
	p.t.Helper()
	_ = p.connect.SetReadDeadline(time.Now().Add(timeout))
	_, err := io.Copy(io.Discard, p.connect)
	if err == nil {
		return true, 0
	}
	code, ok := wtResetCode(err)
	if !ok {
		p.t.Fatalf("the CONNECT stream ended with %v; want a FIN or a reset from the server", err)
	}
	return false, code
}

// openStream opens a WebTransport stream on the session: a bidirectional
// one, or a unidirectional one when uni is set. The header and one payload
// byte are written and the send side is left open, so a stream the server
// refuses is answered with STOP_SENDING (a stream read to its FIN is not).
func (p *wtRawPeer) openStream(ctx context.Context, uni bool, sessionID uint64) quicSendStream {
	p.t.Helper()
	typ := uint64(wtBidiStreamType)
	var str quicSendStream
	if uni {
		typ = wtUniStreamType
		s, err := p.conn.OpenUniStreamSync(ctx)
		if err != nil {
			p.t.Fatalf("OpenUniStreamSync: %v", err)
		}
		str = s
	} else {
		s, err := p.conn.OpenStreamSync(ctx)
		if err != nil {
			p.t.Fatalf("OpenStreamSync: %v", err)
		}
		str = s
	}
	hdr := append(quicvarint.Append(quicvarint.Append(nil, typ), sessionID), 0)
	if _, err := str.Write(hdr); err != nil {
		p.t.Fatalf("write the stream header: %v", err)
	}
	return str
}

// quicSendStream is the send side the raw peer opens, bidirectional or not.
type quicSendStream interface {
	io.Writer
	StreamID() quic.StreamID
	Context() context.Context
	CancelWrite(quic.StreamErrorCode)
}

// stopSendingCode waits until the server stops str (STOP_SENDING) and
// returns its code; ok is false if that did not happen within timeout.
func stopSendingCode(str quicSendStream, timeout time.Duration) (code uint64, ok bool) {
	select {
	case <-str.Context().Done():
	case <-time.After(timeout):
		return 0, false
	}
	// The write side is gone: a write returns the peer's stream error.
	_, err := str.Write([]byte{0})
	return wtResetCode(err)
}

// wtResetCode returns the code of a remote stream reset or STOP_SENDING
// carried by err.
func wtResetCode(err error) (uint64, bool) {
	if streamErr, ok := errors.AsType[*quic.StreamError](err); ok && streamErr.Remote {
		return uint64(streamErr.ErrorCode), true
	}
	if h3Err, ok := errors.AsType[*http3.Error](err); ok && h3Err.Remote {
		return uint64(h3Err.ErrorCode), true
	}
	return 0, false
}
