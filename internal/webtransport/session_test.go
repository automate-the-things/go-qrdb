package webtransport

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/quic-go/quicvarint"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockHTTP3Stream struct{ *bytes.Reader }

func (s mockHTTP3Stream) Write(p []byte) (int, error)                     { return len(p), nil }
func (s mockHTTP3Stream) Close() error                                    { return nil }
func (s mockHTTP3Stream) ReceiveDatagram(context.Context) ([]byte, error) { return nil, io.EOF }
func (s mockHTTP3Stream) SendDatagram([]byte) error                       { return nil }
func (s mockHTTP3Stream) CancelRead(quic.StreamErrorCode)                 {}
func (s mockHTTP3Stream) CancelWrite(quic.StreamErrorCode)                {}
func (s mockHTTP3Stream) SetReadDeadline(time.Time) error                 { return nil }
func (s mockHTTP3Stream) SetWriteDeadline(time.Time) error                { return nil }
func (s mockHTTP3Stream) TryWriteAll([]byte) error                        { return nil }

type quicHTTP3Stream struct{ *quic.Stream }

func (s quicHTTP3Stream) ReceiveDatagram(context.Context) ([]byte, error) { return nil, io.EOF }
func (s quicHTTP3Stream) SendDatagram([]byte) error                       { return nil }

func scaleDuration(d time.Duration) time.Duration {
	if os.Getenv("CI") != "" {
		return 5 * d
	}
	return d
}

func newUDPConnLocalhost(t testing.TB) *net.UDPConn {
	t.Helper()
	conn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })
	return conn
}

func newConnPair(t *testing.T, clientConn, serverConn net.PacketConn) (client, server *quic.Conn) {
	t.Helper()
	return newConnPairWithServerConfig(
		t,
		clientConn,
		serverConn,
		&quic.Config{
			InitialStreamReceiveWindow:       1 << 60,
			InitialConnectionReceiveWindow:   1 << 60,
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	)
}

func newConnPairWithServerConfig(t *testing.T, clientConn, serverConn net.PacketConn, serverConf *quic.Config) (client, server *quic.Conn) {
	t.Helper()

	ln, err := quic.ListenEarly(serverConn, TLSConf, serverConf)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	cl, err := quic.DialEarly(
		ctx,
		clientConn,
		ln.Addr(),
		&tls.Config{
			ServerName: "localhost",
			NextProtos: []string{http3.NextProtoH3},
			RootCAs:    CertPool,
		},
		&quic.Config{
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	)
	require.NoError(t, err)
	assert.True(t, cl.ConnectionState().SupportsDatagrams.Local)
	assert.True(t, cl.ConnectionState().SupportsDatagrams.Remote)
	assert.True(t, cl.ConnectionState().SupportsStreamResetPartialDelivery.Local)
	assert.True(t, cl.ConnectionState().SupportsStreamResetPartialDelivery.Remote)
	t.Cleanup(func() { cl.CloseWithError(0, "") })

	conn, err := ln.Accept(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { conn.CloseWithError(0, "") })
	select {
	case <-conn.HandshakeComplete():
		assert.True(t, conn.ConnectionState().SupportsDatagrams.Local)
		assert.True(t, conn.ConnectionState().SupportsDatagrams.Remote)
		assert.True(t, conn.ConnectionState().SupportsStreamResetPartialDelivery.Local)
		assert.True(t, conn.ConnectionState().SupportsStreamResetPartialDelivery.Remote)
	case <-ctx.Done():
		t.Fatal("timeout")
	}
	return cl, conn
}

func TestServerRejectsQUICConnAfterClose(t *testing.T) {
	clientConn, serverConn := newConnPair(t, newUDPConnLocalhost(t), newUDPConnLocalhost(t))

	s := Server{H3: &http3.Server{TLSConfig: TLSConf}}
	require.NoError(t, s.initialize())
	require.NoError(t, s.Close())

	require.ErrorIs(t, s.ServeQUICConn(serverConn), http.ErrServerClosed)
	select {
	case <-clientConn.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for connection to close")
	}
	require.Nil(t, s.conns)
}

// TestCloseWithErrorTruncatesSendMessage tests that when CloseWithError is called
// with a message longer than 1024 bytes, the capsule written to the wire contains
// a truncated message.
func TestCloseWithErrorTruncatesSendMessage(t *testing.T) {
	clientConn, serverConn := newConnPair(t, newUDPConnLocalhost(t), newUDPConnLocalhost(t))

	type capsuleData struct {
		errCode uint32
		msg     []byte
	}
	capsuleChan := make(chan capsuleData, 1)

	server := &http3.Server{}
	mux := http.NewServeMux()
	mux.HandleFunc("/webtransport", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()

		typ, capsuleReader, err := http3.NewCapsuleParser(r.Body).Next()
		if err != nil {
			return
		}
		if typ == closeSessionCapsuleType {
			var b [4]byte
			if _, err := io.ReadFull(capsuleReader, b[:]); err != nil {
				t.Errorf("failed to read error code: %v", err)
				return
			}
			errCode := binary.BigEndian.Uint32(b[:])
			msg, err := io.ReadAll(capsuleReader)
			if err != nil {
				t.Errorf("failed to read error message: %v", err)
				return
			}
			capsuleChan <- capsuleData{errCode: errCode, msg: msg}
			return
		}
	})
	server.Handler = mux
	t.Cleanup(func() { server.Close() })
	go server.ServeQUICConn(serverConn)

	serverAddr := fmt.Sprintf("https://localhost:%d/webtransport", serverConn.LocalAddr().(*net.UDPAddr).Port)

	tr := &http3.Transport{}
	conn := tr.NewClientConn(clientConn)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	reqStr, err := conn.OpenRequestStream(ctx)
	require.NoError(t, err)
	require.NoError(t, reqStr.SendRequestHeader(NewWebTransportRequest(t, serverAddr)))
	rsp, err := reqStr.ReadResponse()
	require.NoError(t, err)
	defer rsp.Body.Close()
	require.Equal(t, http.StatusOK, rsp.StatusCode)

	sess := newSession(context.Background(), 42, clientConn, reqStr, "", sessionFlowControl{})
	require.NoError(t, sess.CloseWithError(42, strings.Repeat("a", maxCloseCapsuleErrorMsgLen+500)))

	select {
	case data := <-capsuleChan:
		require.Equal(t, uint32(42), data.errCode)
		// the message should be truncated to maxCloseCapsuleErrorMsgLen
		require.Len(t, data.msg, maxCloseCapsuleErrorMsgLen)
		require.Equal(t, strings.Repeat("a", maxCloseCapsuleErrorMsgLen), string(data.msg))
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for capsule")
	}
}

func TestCapsuleParseErrorClosesSessionWithDatagramError(t *testing.T) {
	b := quicvarint.Append(nil, uint64(maxStreamsBidiCapsuleType))
	b = quicvarint.Append(b, uint64(quicvarint.Len(42)+1))
	b = quicvarint.Append(b, 42)
	b = append(b, 0)

	sess := newSession(
		context.Background(),
		42,
		nil,
		mockHTTP3Stream{bytes.NewReader(b)},
		"",
		sessionFlowControl{Enabled: true},
	)
	select {
	case <-sess.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	sess.closeMx.Lock()
	err := sess.closeErr
	sess.closeMx.Unlock()

	require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeDatagramError})
	require.ErrorContains(t, err, "trailing data")
}

// TestConnectStreamFINClosesSessionCleanly: draft-ietf-webtrans-http3-16
// section 6 makes a clean FIN on the CONNECT stream equal to
// WT_CLOSE_SESSION with code 0 and an empty message. The session closes as
// remotely closed and answers with a FIN, not a reset.
func TestConnectStreamFINClosesSessionCleanly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), scaleDuration(time.Second))
	defer cancel()
	clientConn, serverConn := newConnPair(t, newUDPConnLocalhost(t), newUDPConnLocalhost(t))

	clientStr, err := clientConn.OpenStreamSync(ctx)
	require.NoError(t, err)
	require.NoError(t, clientStr.Close())
	serverStr, err := serverConn.AcceptStream(ctx)
	require.NoError(t, err)

	sess := newSession(context.Background(), 42, serverConn, quicHTTP3Stream{serverStr}, "", sessionFlowControl{})
	select {
	case <-sess.Context().Done():
	case <-ctx.Done():
		t.Fatal("the session stayed open after the CONNECT stream's FIN")
	}

	sess.closeMx.Lock()
	closeErr := sess.closeErr
	sess.closeMx.Unlock()
	require.Equal(t, &SessionError{Remote: true, ErrorCode: 0, Message: ""}, closeErr)

	require.NoError(t, clientStr.SetReadDeadline(time.Now().Add(scaleDuration(time.Second))))
	_, err = io.ReadAll(clientStr)
	require.NoError(t, err, "the session reset the CONNECT stream instead of closing it")
}

// TestSimultaneousCloseAndPeerFINClosesConnectStream races a local
// CloseWithError against the peer's FIN on the CONNECT stream. Whichever side
// wins, the server must finish its write side (WT_CLOSE_SESSION and FIN, or a
// reset): the client never waits for a FIN that does not come.
func TestSimultaneousCloseAndPeerFINClosesConnectStream(t *testing.T) {
	const iterations = 200
	for i := range iterations {
		ctx, cancel := context.WithTimeout(context.Background(), scaleDuration(time.Second))
		clientConn, serverConn := newConnPair(t, newUDPConnLocalhost(t), newUDPConnLocalhost(t))

		clientStr, err := clientConn.OpenStreamSync(ctx)
		require.NoError(t, err)
		// Without flow control the server ignores this capsule; it only makes
		// the stream visible to AcceptStream before the race starts.
		_, err = clientStr.Write(maxStreamsBidiCapsule{MaximumStreams: 1}.Append(nil))
		require.NoError(t, err)
		serverStr, err := serverConn.AcceptStream(ctx)
		require.NoError(t, err)
		sess := newSession(context.Background(), 42, serverConn, quicHTTP3Stream{serverStr}, "", sessionFlowControl{})

		start := make(chan struct{})
		closeErrCh := make(chan error, 1)
		finErrCh := make(chan error, 1)
		go func() {
			<-start
			closeErrCh <- sess.CloseWithError(1337, "bye")
		}()
		go func() {
			<-start
			finErrCh <- clientStr.Close()
		}()
		close(start)
		require.NoError(t, <-closeErrCh, "iteration %d", i)
		// The server's STOP_SENDING may cancel the client's write side before
		// its FIN goes out; that is a valid outcome of the race.
		<-finErrCh

		require.NoError(t, clientStr.SetReadDeadline(time.Now().Add(scaleDuration(time.Second))))
		_, err = io.ReadAll(clientStr)
		if err != nil {
			var netErr net.Error
			require.False(t, errors.As(err, &netErr) && netErr.Timeout(),
				"iteration %d: the server left the CONNECT write side open: %v", i, err)
			var strErr *quic.StreamError
			require.ErrorAs(t, err, &strErr, "iteration %d", i)
		}
		cancel()
	}
}

// recordingHTTP3Stream records the writer's calls that finish a CONNECT
// stream's write side.
type recordingHTTP3Stream struct {
	mockHTTP3Stream
	mu           sync.Mutex
	tryWriteAlls int
	closes       int
	cancelWrites int
}

func (s *recordingHTTP3Stream) TryWriteAll([]byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tryWriteAlls++
	return nil
}

func (s *recordingHTTP3Stream) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closes++
	return nil
}

func (s *recordingHTTP3Stream) CancelWrite(quic.StreamErrorCode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelWrites++
}

// TestWriterCancelWithPendingCloseCapsuleFinishesStream drives the writer's
// cancelled-context exit with a close capsule still pending: the interleaving
// where the reader cancels the session on the peer's FIN after a local
// CloseWithError queued WT_CLOSE_SESSION but before the writer picked it up.
func TestWriterCancelWithPendingCloseCapsuleFinishesStream(t *testing.T) {
	str := &recordingHTTP3Stream{mockHTTP3Stream: mockHTTP3Stream{bytes.NewReader(nil)}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sess := &Session{
		str:                 str,
		ctx:                 ctx,
		pendingCloseCapsule: &closeSessionCapsule{ErrorCode: 1337, Message: "bye"},
		capsuleQueueUpdated: make(chan struct{}),
	}

	sess.writeToConnectStream()

	str.mu.Lock()
	defer str.mu.Unlock()
	require.Equal(t, 1, str.tryWriteAlls, "the WT_CLOSE_SESSION capsule was not written")
	require.Equal(t, 1, str.closes, "the CONNECT write side was not closed")
	require.Zero(t, str.cancelWrites)
}

// TestWriterCancelWithoutCloseResetsStream checks the writer's cancelled-context
// exit with neither a FIN nor a close capsule pending resets the write side.
func TestWriterCancelWithoutCloseResetsStream(t *testing.T) {
	str := &recordingHTTP3Stream{mockHTTP3Stream: mockHTTP3Stream{bytes.NewReader(nil)}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	sess := &Session{str: str, ctx: ctx, capsuleQueueUpdated: make(chan struct{})}

	sess.writeToConnectStream()

	str.mu.Lock()
	defer str.mu.Unlock()
	require.Equal(t, 1, str.cancelWrites, "the CONNECT write side was left open")
	require.Zero(t, str.closes)
}

// TestConnectStreamFINInsideCapsuleIsAnError: a FIN that cuts a capsule
// short is not a clean close.
func TestConnectStreamFINInsideCapsuleIsAnError(t *testing.T) {
	b := quicvarint.Append(nil, uint64(closeSessionCapsuleType))
	b = quicvarint.Append(b, 8)
	b = append(b, 0, 0, 0)

	sess := newSession(context.Background(), 42, nil, mockHTTP3Stream{bytes.NewReader(b)}, "", sessionFlowControl{})
	select {
	case <-sess.Context().Done():
	case <-time.After(scaleDuration(time.Second)):
		t.Fatal("timeout")
	}

	sess.closeMx.Lock()
	err := sess.closeErr
	sess.closeMx.Unlock()
	require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeDatagramError})
}

func TestConnectStreamShortCapsuleBodyIsAnError(t *testing.T) {
	for _, tc := range shortCapsuleBodies() {
		t.Run(tc.name, func(t *testing.T) {
			sess := newSession(context.Background(), 42, nil, mockHTTP3Stream{bytes.NewReader(tc.b)}, "", sessionFlowControl{})
			select {
			case <-sess.Context().Done():
			case <-time.After(scaleDuration(time.Second)):
				t.Fatal("timeout")
			}

			sess.closeMx.Lock()
			err := sess.closeErr
			sess.closeMx.Unlock()
			require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeDatagramError})
			var sessErr *SessionError
			require.False(t, errors.As(err, &sessErr), "a short capsule body must not read as a remote close")
		})
	}
}

// TestMalformedCloseSessionMessageClosesSessionWithMessageError: a
// WT_CLOSE_SESSION message over 1024 bytes or not UTF-8 is an
// H3_MESSAGE_ERROR (draft-ietf-webtrans-http3-16 section 6).
func TestMalformedCloseSessionMessageClosesSessionWithMessageError(t *testing.T) {
	for name, msg := range map[string][]byte{
		"oversized":     bytes.Repeat([]byte("b"), maxCloseCapsuleErrorMsgLen+1),
		"invalid UTF-8": {'b', 0xff, 'b'},
	} {
		t.Run(name, func(t *testing.T) {
			payload := binary.BigEndian.AppendUint32(nil, 1337)
			payload = append(payload, msg...)
			var b bytes.Buffer
			require.NoError(t, http3.WriteCapsule(quicvarint.NewWriter(&b), closeSessionCapsuleType, payload))

			sess := newSession(
				context.Background(),
				42,
				nil,
				mockHTTP3Stream{bytes.NewReader(b.Bytes())},
				"",
				sessionFlowControl{},
			)
			select {
			case <-sess.Context().Done():
			case <-time.After(scaleDuration(time.Second)):
				t.Fatal("timeout")
			}

			sess.closeMx.Lock()
			err := sess.closeErr
			sess.closeMx.Unlock()
			require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeMessageError})
		})
	}
}

// TestDataAfterCloseSessionCapsuleIsAMessageError checks that any data after
// WT_CLOSE_SESSION resets the session with H3_MESSAGE_ERROR, while a capsule
// followed by the FIN keeps the peer's close (draft-ietf-webtrans-http3-16,
// section 6).
func TestDataAfterCloseSessionCapsuleIsAMessageError(t *testing.T) {
	closeErrFor := func(t *testing.T, trailing []byte) error {
		t.Helper()
		payload := binary.BigEndian.AppendUint32(nil, 1337)
		payload = append(payload, "bye"...)
		var b bytes.Buffer
		require.NoError(t, http3.WriteCapsule(quicvarint.NewWriter(&b), closeSessionCapsuleType, payload))
		b.Write(trailing)

		sess := newSession(
			context.Background(),
			42,
			nil,
			mockHTTP3Stream{bytes.NewReader(b.Bytes())},
			"",
			sessionFlowControl{},
		)
		select {
		case <-sess.Context().Done():
		case <-time.After(scaleDuration(time.Second)):
			t.Fatal("timeout")
		}
		sess.closeMx.Lock()
		defer sess.closeMx.Unlock()
		return sess.closeErr
	}

	t.Run("data after the capsule", func(t *testing.T) {
		err := closeErrFor(t, []byte{0x00})
		require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeMessageError})
	})

	t.Run("FIN after the capsule", func(t *testing.T) {
		err := closeErrFor(t, nil)
		var sessErr *SessionError
		require.ErrorAs(t, err, &sessErr)
		require.True(t, sessErr.Remote)
		require.Equal(t, SessionErrorCode(1337), sessErr.ErrorCode)
		require.Equal(t, "bye", sessErr.Message)
	})
}

// openTailStream serves its bytes and then, like a QUIC stream whose peer
// keeps its send side open, blocks in Read until the read deadline elapses.
type openTailStream struct {
	mockHTTP3Stream

	mx      sync.Mutex
	timer   *time.Timer
	expired chan struct{}
	once    sync.Once
}

func newOpenTailStream(b []byte) *openTailStream {
	return &openTailStream{
		mockHTTP3Stream: mockHTTP3Stream{bytes.NewReader(b)},
		expired:         make(chan struct{}),
	}
}

func (s *openTailStream) Read(p []byte) (int, error) {
	if s.Len() > 0 {
		return s.Reader.Read(p)
	}
	<-s.expired
	return 0, os.ErrDeadlineExceeded
}

// ReadByte shadows the embedded bytes.Reader's, which would return io.EOF
// instead of blocking: quicvarint.NewReader prefers an io.ByteReader.
func (s *openTailStream) ReadByte() (byte, error) {
	var b [1]byte
	if _, err := s.Read(b[:]); err != nil {
		return 0, err
	}
	return b[0], nil
}

func (s *openTailStream) SetReadDeadline(t time.Time) error {
	s.mx.Lock()
	defer s.mx.Unlock()
	if s.timer != nil {
		s.timer.Stop()
	}
	s.timer = time.AfterFunc(time.Until(t), func() { s.once.Do(func() { close(s.expired) }) })
	return nil
}

func TestPartialDataAfterCloseSessionWithoutFINIsAMessageError(t *testing.T) {
	closeErrFor := func(t *testing.T, trailing []byte) error {
		t.Helper()
		payload := binary.BigEndian.AppendUint32(nil, 1337)
		payload = append(payload, "bye"...)
		var b bytes.Buffer
		require.NoError(t, http3.WriteCapsule(quicvarint.NewWriter(&b), closeSessionCapsuleType, payload))
		b.Write(trailing)

		sess := newSession(
			context.Background(),
			42,
			nil,
			newOpenTailStream(b.Bytes()),
			"",
			sessionFlowControl{},
		)
		select {
		case <-sess.Context().Done():
		case <-time.After(scaleDuration(time.Second)):
			t.Fatal("timeout")
		}
		sess.closeMx.Lock()
		defer sess.closeMx.Unlock()
		return sess.closeErr
	}

	t.Run("one trailing byte without FIN", func(t *testing.T) {
		err := closeErrFor(t, []byte{0x00})
		require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeMessageError})
	})

	t.Run("first byte of a two-byte varint without FIN", func(t *testing.T) {
		err := closeErrFor(t, []byte{0x40})
		require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeMessageError})
	})

	t.Run("no trailing data and no FIN", func(t *testing.T) {
		err := closeErrFor(t, nil)
		var sessErr *SessionError
		require.ErrorAs(t, err, &sessErr)
		require.True(t, sessErr.Remote)
		require.Equal(t, SessionErrorCode(1337), sessErr.ErrorCode)
		require.Equal(t, "bye", sessErr.Message)
	})
}

func TestForbiddenStreamDataFlowControlCapsulesCloseSession(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  http3.CapsuleType
		msg  string
	}{
		{
			name: "WT_MAX_STREAM_DATA",
			typ:  maxStreamDataCapsuleType,
			msg:  "WT_MAX_STREAM_DATA capsule received",
		},
		{
			name: "WT_STREAM_DATA_BLOCKED",
			typ:  streamDataBlockedCapsuleType,
			msg:  "WT_STREAM_DATA_BLOCKED capsule received",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := quicvarint.Append(nil, uint64(tc.typ))
			b = quicvarint.Append(b, 0)

			sess := newSession(
				context.Background(),
				42,
				nil,
				mockHTTP3Stream{bytes.NewReader(b)},
				"",
				sessionFlowControl{},
			)
			select {
			case <-sess.Context().Done():
			case <-time.After(time.Second):
				t.Fatal("timeout")
			}

			sess.closeMx.Lock()
			err := sess.closeErr
			sess.closeMx.Unlock()

			require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCodeDatagramError})
			require.ErrorContains(t, err, tc.msg)
		})
	}
}

// A WT_MAX_STREAMS or WT_STREAMS_BLOCKED value above 2^60 closes the session
// with WT_FLOW_CONTROL_ERROR (draft-ietf-webtrans-http3, sections 5.6.2 and
// 5.6.3), not H3_DATAGRAM_ERROR.
func TestOversizedStreamLimitCapsulesCloseSessionWithFlowControlError(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  http3.CapsuleType
		msg  string
	}{
		{name: "WT_MAX_STREAMS bidi", typ: maxStreamsBidiCapsuleType, msg: "WT_MAX_STREAMS value too large"},
		{name: "WT_MAX_STREAMS uni", typ: maxStreamsUniCapsuleType, msg: "WT_MAX_STREAMS value too large"},
		{name: "WT_STREAMS_BLOCKED bidi", typ: streamsBlockedBidiCapsuleType, msg: "WT_STREAMS_BLOCKED value too large"},
		{name: "WT_STREAMS_BLOCKED uni", typ: streamsBlockedUniCapsuleType, msg: "WT_STREAMS_BLOCKED value too large"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := quicvarint.Append(nil, maxStreamsLimit+1)
			b := quicvarint.Append(nil, uint64(tc.typ))
			b = quicvarint.Append(b, uint64(len(payload)))
			b = append(b, payload...)

			sess := newSession(
				context.Background(),
				42,
				nil,
				mockHTTP3Stream{bytes.NewReader(b)},
				"",
				sessionFlowControl{Enabled: true},
			)
			select {
			case <-sess.Context().Done():
			case <-time.After(time.Second):
				t.Fatal("timeout")
			}

			sess.closeMx.Lock()
			err := sess.closeErr
			sess.closeMx.Unlock()

			require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCode(WTFlowControlErrorCode)})
			require.ErrorContains(t, err, tc.msg)
		})
	}
}

// TestOversizedStreamLimitCapsulesIgnoredWithoutFlowControl: when flow
// control was not negotiated, WT_MAX_STREAMS and WT_STREAMS_BLOCKED capsules
// are ignored (draft-ietf-webtrans-http3-16 section 5.1), so an oversized
// value does not close the session; the WT_CLOSE_SESSION after it does.
func TestOversizedStreamLimitCapsulesIgnoredWithoutFlowControl(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  http3.CapsuleType
	}{
		{name: "WT_MAX_STREAMS bidi", typ: maxStreamsBidiCapsuleType},
		{name: "WT_MAX_STREAMS uni", typ: maxStreamsUniCapsuleType},
		{name: "WT_STREAMS_BLOCKED bidi", typ: streamsBlockedBidiCapsuleType},
		{name: "WT_STREAMS_BLOCKED uni", typ: streamsBlockedUniCapsuleType},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var b bytes.Buffer
			w := quicvarint.NewWriter(&b)
			require.NoError(t, http3.WriteCapsule(w, tc.typ, quicvarint.Append(nil, maxStreamsLimit+1)))
			closePayload := binary.BigEndian.AppendUint32(nil, 1337)
			closePayload = append(closePayload, "bye"...)
			require.NoError(t, http3.WriteCapsule(w, closeSessionCapsuleType, closePayload))

			sess := newSession(
				context.Background(),
				42,
				nil,
				mockHTTP3Stream{bytes.NewReader(b.Bytes())},
				"",
				sessionFlowControl{Enabled: false},
			)
			select {
			case <-sess.Context().Done():
			case <-time.After(scaleDuration(time.Second)):
				t.Fatal("timeout")
			}

			sess.closeMx.Lock()
			err := sess.closeErr
			sess.closeMx.Unlock()

			require.Equal(t, &SessionError{Remote: true, ErrorCode: 1337, Message: "bye"}, err)
		})
	}
}

func TestMaxStreamsCapsuleDecreaseClosesSession(t *testing.T) {
	b := (maxStreamsBidiCapsule{MaximumStreams: maxOutgoingStreams}).Append(nil)
	b = (maxStreamsBidiCapsule{MaximumStreams: maxOutgoingStreams - 1}).Append(b)

	sess := newSession(
		context.Background(),
		42,
		nil,
		mockHTTP3Stream{bytes.NewReader(b)},
		"",
		sessionFlowControl{Enabled: true, MaxOutgoingStreams: 0},
	)
	select {
	case <-sess.Context().Done():
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}

	sess.closeMx.Lock()
	err := sess.closeErr
	sess.closeMx.Unlock()

	require.ErrorIs(t, err, &http3.Error{ErrorCode: http3.ErrCode(WTFlowControlErrorCode)})
	require.ErrorContains(t, err, errMaxStreamsNotIncreased.Error())
}

func TestSessionSendsQueuedCapsules(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	clientConn, serverConn := newConnPair(t, newUDPConnLocalhost(t), newUDPConnLocalhost(t))

	clientStr, err := clientConn.OpenStreamSync(ctx)
	require.NoError(t, err)
	sess := newSession(context.Background(), 42, clientConn, quicHTTP3Stream{clientStr}, "", sessionFlowControl{})
	sess.queueCapsule(streamsBlockedBidiCapsule{MaximumStreams: 42})
	sess.queueCapsule(streamsBlockedUniCapsule{MaximumStreams: 1337})

	serverStr, err := serverConn.AcceptStream(ctx)
	require.NoError(t, err)
	require.NoError(t, serverStr.SetReadDeadline(time.Now().Add(time.Second)))

	parser := http3.NewCapsuleParser(serverStr)
	c, err := parseNextCapsule(parser, true)
	require.NoError(t, err)
	require.Equal(t, streamsBlockedBidiCapsule{MaximumStreams: 42}, c)
	c, err = parseNextCapsule(parser, true)
	require.NoError(t, err)
	require.Equal(t, streamsBlockedUniCapsule{MaximumStreams: 1337}, c)
}

func TestSessionClosesWhenOutgoingCapsuleQueueFull(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	clientConn, serverConn := newConnPairWithServerConfig(
		t,
		newUDPConnLocalhost(t),
		newUDPConnLocalhost(t),
		&quic.Config{
			InitialStreamReceiveWindow:       1,
			MaxStreamReceiveWindow:           1,
			InitialConnectionReceiveWindow:   1,
			MaxConnectionReceiveWindow:       1,
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	)

	clientStr, err := clientConn.OpenStreamSync(ctx)
	require.NoError(t, err)

	_, err = clientStr.Write([]byte{0})
	require.NoError(t, err)
	serverStr, err := serverConn.AcceptStream(ctx)
	require.NoError(t, err)
	require.NoError(t, serverStr.SetReadDeadline(time.Now().Add(time.Second)))
	_, err = io.ReadFull(serverStr, make([]byte, 1))
	require.NoError(t, err)
	require.NoError(t, serverStr.SetReadDeadline(time.Time{}))

	// Fill quic-go's per-stream packet buffer. With the peer window capped at 1,
	// the next capsule write stays blocked while we fill our capsule queue.
	_, err = clientStr.Write(make([]byte, 1450))
	require.NoError(t, err)

	sess := newSession(
		context.Background(),
		0,
		clientConn,
		quicHTTP3Stream{clientStr},
		"",
		sessionFlowControl{},
	)
	for range maxQueuedOutgoingCapsules {
		sess.queueCapsule(streamsBlockedBidiCapsule{})
	}
	sess.queueCapsule(streamsBlockedUniCapsule{})

	b := make([]byte, 1024)
	require.NoError(t, serverStr.SetReadDeadline(time.Now().Add(time.Second)))
	for err == nil {
		_, err = serverStr.Read(b)
	}
	require.ErrorIs(t, err, &quic.StreamError{
		StreamID:  serverStr.StreamID(),
		ErrorCode: quic.StreamErrorCode(http3.ErrCodeExcessiveLoad),
		Remote:    true,
	})

	_, err = sess.OpenStream()
	var h3Err *http3.Error
	require.ErrorAs(t, err, &h3Err)
	require.Equal(t, http3.ErrCodeExcessiveLoad, h3Err.ErrorCode)
}

// At the peer's stream limit, opening a stream queues WT_STREAMS_BLOCKED. With
// the CONNECT stream blocked and the capsule queue full, that closes the
// session, which must not deadlock on the lock OpenStream holds.
func TestSessionOpenStreamAtLimitWithFullCapsuleQueue(t *testing.T) {
	for _, tc := range []struct {
		name string
		open func(*Session) error
	}{
		{"bidirectional", func(s *Session) error { _, err := s.OpenStream(); return err }},
		{"unidirectional", func(s *Session) error { _, err := s.OpenUniStream(); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), scaleDuration(2*time.Second))
			defer cancel()

			clientConn, serverConn := newConnPairWithServerConfig(
				t,
				newUDPConnLocalhost(t),
				newUDPConnLocalhost(t),
				&quic.Config{
					InitialStreamReceiveWindow:       1,
					MaxStreamReceiveWindow:           1,
					InitialConnectionReceiveWindow:   1,
					MaxConnectionReceiveWindow:       1,
					EnableDatagrams:                  true,
					EnableStreamResetPartialDelivery: true,
				},
			)

			clientStr, err := clientConn.OpenStreamSync(ctx)
			require.NoError(t, err)
			_, err = clientStr.Write([]byte{0})
			require.NoError(t, err)
			serverStr, err := serverConn.AcceptStream(ctx)
			require.NoError(t, err)
			_, err = io.ReadFull(serverStr, make([]byte, 1))
			require.NoError(t, err)
			// Fill quic-go's per-stream packet buffer, so the first capsule
			// write blocks while the capsule queue fills.
			_, err = clientStr.Write(make([]byte, 1450))
			require.NoError(t, err)

			// Flow control is negotiated and the peer allows no streams.
			sess := newSession(
				context.Background(),
				0,
				clientConn,
				quicHTTP3Stream{clientStr},
				"",
				sessionFlowControl{Enabled: true},
			)
			for range maxQueuedOutgoingCapsules {
				sess.queueCapsule(maxDataCapsule{})
			}

			errChan := make(chan error, 1)
			go func() { errChan <- tc.open(sess) }()
			select {
			case err := <-errChan:
				require.Error(t, err)
			case <-ctx.Done():
				t.Fatal("opening a stream deadlocked when the capsule queue overflowed")
			}

			var h3Err *http3.Error
			require.ErrorAs(t, tc.open(sess), &h3Err)
			require.Equal(t, http3.ErrCodeExcessiveLoad, h3Err.ErrorCode)

			closed := make(chan struct{})
			go func() {
				_ = sess.CloseWithError(0, "")
				close(closed)
			}()
			select {
			case <-closed:
			case <-ctx.Done():
				t.Fatal("closing the session blocked")
			}
		})
	}
}

func TestCloseWithErrorDropsQueuedCapsulesWhenConnectStreamBlocked(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	clientConn, serverConn := newConnPairWithServerConfig(
		t,
		newUDPConnLocalhost(t),
		newUDPConnLocalhost(t),
		&quic.Config{
			InitialStreamReceiveWindow:       1,
			MaxStreamReceiveWindow:           1,
			InitialConnectionReceiveWindow:   1,
			MaxConnectionReceiveWindow:       1,
			EnableDatagrams:                  true,
			EnableStreamResetPartialDelivery: true,
		},
	)

	clientStr, err := clientConn.OpenStreamSync(ctx)
	require.NoError(t, err)

	_, err = clientStr.Write([]byte{0})
	require.NoError(t, err)
	serverStr, err := serverConn.AcceptStream(ctx)
	require.NoError(t, err)
	require.NoError(t, serverStr.SetReadDeadline(time.Now().Add(time.Second)))
	_, err = io.ReadFull(serverStr, make([]byte, 1))
	require.NoError(t, err)
	require.NoError(t, serverStr.SetReadDeadline(time.Time{}))

	_, err = clientStr.Write(make([]byte, 1450))
	require.NoError(t, err)

	sess := newSession(
		context.Background(),
		0,
		clientConn,
		quicHTTP3Stream{clientStr},
		"",
		sessionFlowControl{},
	)
	sess.queueCapsule(streamsBlockedBidiCapsule{})

	done := make(chan error, 1)
	go func() { done <- sess.CloseWithError(42, "close") }()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

// resetOrderHTTP3Stream is a CONNECT stream whose Read blocks until
// CancelRead, and which, like quic-go, keeps the code of the first
// CancelWrite: a later reset of a reset stream sends nothing. CancelRead waits
// (bounded) for a CancelWrite from another goroutine before it returns, so the
// read loop it wakes reaches the writer's finishConnectStream before
// closeWithError resets the write side itself: the interleaving that a real
// QUIC stream reaches only now and then.
type resetOrderHTTP3Stream struct {
	mockHTTP3Stream
	reading    chan struct{} // closed when Read first blocks
	readCancel chan struct{} // closed by CancelRead
	written    chan struct{} // closed by the first CancelWrite

	mu          sync.Mutex
	readOnce    bool
	cancelRead  bool
	resetCode   quic.StreamErrorCode
	resetCalled bool
}

func newResetOrderHTTP3Stream() *resetOrderHTTP3Stream {
	return &resetOrderHTTP3Stream{
		mockHTTP3Stream: mockHTTP3Stream{bytes.NewReader(nil)},
		reading:         make(chan struct{}),
		readCancel:      make(chan struct{}),
		written:         make(chan struct{}),
	}
}

func (s *resetOrderHTTP3Stream) Read([]byte) (int, error) {
	s.mu.Lock()
	if !s.readOnce {
		s.readOnce = true
		close(s.reading)
	}
	s.mu.Unlock()
	<-s.readCancel
	return 0, &quic.StreamError{ErrorCode: WTSessionGoneErrorCode}
}

// ReadByte hides the embedded reader's, which the capsule parser would
// otherwise read the empty CONNECT stream through.
func (s *resetOrderHTTP3Stream) ReadByte() (byte, error) {
	_, err := s.Read(nil)
	return 0, err
}

func (s *resetOrderHTTP3Stream) CancelRead(quic.StreamErrorCode) {
	s.mu.Lock()
	first := !s.cancelRead
	s.cancelRead = true
	s.mu.Unlock()
	if !first {
		return
	}
	close(s.readCancel)
	select {
	case <-s.written:
	case <-time.After(time.Second):
	}
}

func (s *resetOrderHTTP3Stream) CancelWrite(code quic.StreamErrorCode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.resetCalled {
		return
	}
	s.resetCalled = true
	s.resetCode = code
	close(s.written)
}

// A session closed on its own flow-control error while its read loop runs
// resets the CONNECT stream with WT_FLOW_CONTROL_ERROR, never WT_SESSION_GONE,
// even when the read loop's exit brings the writer to finishConnectStream
// before closeWithError resets the write side (patch 9's close order).
func TestSessionClosedOnOwnErrorResetsConnectStreamWithItsCode(t *testing.T) {
	for round := range 200 {
		str := newResetOrderHTTP3Stream()
		sess := newSession(
			context.Background(),
			42,
			nil,
			str,
			"",
			sessionFlowControl{Enabled: true},
		)
		select {
		case <-str.reading:
		case <-time.After(time.Second):
			t.Fatalf("round %d: the read loop never read the CONNECT stream", round)
		}

		sess.closeWithFlowControlError(errors.New("too many streams"))

		select {
		case <-sess.Context().Done():
		case <-time.After(time.Second):
			t.Fatalf("round %d: the session did not end", round)
		}
		select {
		case <-str.written:
		case <-time.After(time.Second):
			t.Fatalf("round %d: the CONNECT stream's write side was not reset", round)
		}

		str.mu.Lock()
		code := str.resetCode
		str.mu.Unlock()
		require.Equalf(t, WTFlowControlErrorCode, code,
			"round %d: CONNECT stream reset with %#x, want WT_FLOW_CONTROL_ERROR", round, code)

		sess.closeMx.Lock()
		closeErr := sess.closeErr
		sess.closeMx.Unlock()
		require.ErrorIs(t, closeErr, &http3.Error{ErrorCode: http3.ErrCode(WTFlowControlErrorCode)})
	}
}
