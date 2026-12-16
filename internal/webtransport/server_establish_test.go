package webtransport

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"

	"github.com/stretchr/testify/require"
)

// flushProbeWriter passes an HTTP/3 ResponseWriter through to Upgrade and
// runs afterFlush once the response header was flushed.
type flushProbeWriter struct {
	http.ResponseWriter
	afterFlush func()
}

func (w flushProbeWriter) ReceivedSettings() <-chan struct{} {
	return w.ResponseWriter.(http3.Settingser).ReceivedSettings()
}

func (w flushProbeWriter) Settings() *http3.Settings {
	return w.ResponseWriter.(http3.Settingser).Settings()
}

func (w flushProbeWriter) HTTPStream() *http3.Stream {
	return w.ResponseWriter.(http3.HTTPStreamer).HTTPStream()
}

func (w flushProbeWriter) FlushError() error {
	err := http.NewResponseController(w.ResponseWriter).Flush()
	w.afterFlush()
	return err
}

// The session is established by the time its 200 is sent. A peer may open
// streams as soon as it reads the 200; while the server had not yet added the
// session, those streams went to the pre-session buffer, whose cap of 16 per
// session refused all but 16 of them, where the session's accept queue holds
// 100 (TestWebTransportLibrary_AcceptQueueBounded, "85 streams stopped").
func TestServerSessionEstablishedWhenResponseSent(t *testing.T) {
	s := Server{H3: &http3.Server{TLSConfig: TLSConf, EnableDatagrams: true}}
	defer func() { _ = s.Close() }()

	established := make(chan bool, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("/webtransport", func(w http.ResponseWriter, r *http.Request) {
		conn, _ := r.Context().Value(quicConnKey).(*quic.Conn)
		probe := flushProbeWriter{ResponseWriter: w, afterFlush: func() {
			s.connsMx.Lock()
			sessMgr := s.conns[conn]
			s.connsMx.Unlock()
			sessMgr.mx.Lock()
			defer sessMgr.mx.Unlock()
			ok := false
			for _, entry := range sessMgr.sessions {
				ok = ok || entry.Session != nil
			}
			established <- ok
		}}
		sess, err := s.Upgrade(probe, r)
		if err != nil {
			t.Errorf("Upgrade: %v", err)
			return
		}
		<-sess.Context().Done()
	})
	s.H3.Handler = mux
	ConfigureHTTP3Server(s.H3)

	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	port := udpConn.LocalAddr().(*net.UDPAddr).Port
	go func() { _ = s.Serve(udpConn) }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cconn, err := quic.DialAddr(
		ctx,
		fmt.Sprintf("localhost:%d", port),
		&tls.Config{RootCAs: CertPool, NextProtos: []string{http3.NextProtoH3}},
		&quic.Config{EnableDatagrams: true},
	)
	require.NoError(t, err)
	defer func() { _ = cconn.CloseWithError(0, "") }()

	tr := &http3.Transport{EnableDatagrams: true}
	reqStr, err := tr.NewClientConn(cconn).OpenRequestStream(ctx)
	require.NoError(t, err)
	require.NoError(t, reqStr.SendRequestHeader(
		NewWebTransportRequest(t, fmt.Sprintf("https://localhost:%d/webtransport", port)),
	))
	rsp, err := reqStr.ReadResponse()
	require.NoError(t, err)
	// Close on a response body never fails.
	defer func() { _ = rsp.Body.Close() }()
	require.Equal(t, http.StatusOK, rsp.StatusCode)

	select {
	case ok := <-established:
		require.True(t, ok, "the 200 was sent before the session was added to the session manager")
	case <-ctx.Done():
		t.Fatal("the response header was never flushed")
	}
}
