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
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"strings"
	"syscall"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
)

// getHealth makes one HTTPS GET of /health against srv and returns the
// response's Alt-Svc header.
func getHealthAltSvc(t *testing.T, srv *Server, pool *x509.CertPool) string {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}}}
	t.Cleanup(client.CloseIdleConnections)
	resp, err := client.Get("https://" + srv.Addr() + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /health status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	return resp.Header.Get("Alt-Svc")
}

// udpBindable reports whether a UDP socket can be bound on the REST
// server's own host and port while the server runs.
func udpBindable(t *testing.T, srv *Server) error {
	t.Helper()
	pc, err := net.ListenPacket("udp", srv.Addr())
	if err != nil {
		return err
	}
	_ = pc.Close()
	return nil
}

// udpTwinAttempts is how many servers leavesUDPTwinFree starts before it
// blames the server for a UDP port that is in use.
const udpTwinAttempts = 8

// leavesUDPTwinFree reports whether the servers start returns leave the UDP
// twin of their TCP port free. The system picks a port for TCP alone, so a
// process that runs beside the test can hold the same number for UDP. A port
// in use is therefore tried again with a new server on a new port; a server
// that binds the socket itself fails every attempt.
func leavesUDPTwinFree(t *testing.T, start func() *Server) error {
	t.Helper()
	var err error
	for range udpTwinAttempts {
		srv := start()
		if err = udpBindable(t, srv); !errors.Is(err, syscall.EADDRINUSE) {
			return err
		}
		t.Logf("UDP port of %s is in use, trying another port: %v", srv.Addr(), err)
	}
	return err
}

// listenTCPAndUDP binds a TCP and a UDP socket on one loopback port.
func listenTCPAndUDP(t *testing.T) (net.Listener, net.PacketConn) {
	t.Helper()
	var err error
	for range udpTwinAttempts {
		var ln net.Listener
		if ln, err = net.Listen("tcp", "127.0.0.1:0"); err != nil {
			t.Fatalf("listen: %v", err)
		}
		var pc net.PacketConn
		if pc, err = net.ListenPacket("udp", ln.Addr().String()); err == nil {
			return ln, pc
		}
		_ = ln.Close()
		if !errors.Is(err, syscall.EADDRINUSE) {
			break
		}
	}
	t.Fatalf("listen udp: %v", err)
	return nil, nil
}

// TestLeavesUDPTwinFree separates a foreign holder of the UDP port, which is
// no fault of the server, from a server that binds the port itself.
func TestLeavesUDPTwinFree(t *testing.T) {
	tlsCfg, _ := generateTestTLSConfig(t)
	start := func(addr string, opts ...ServerOption) *Server {
		srv := NewServer(&mockKVService{}, &mockAdminService{}, addr, append([]ServerOption{WithTLS(tlsCfg)}, opts...)...)
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		return srv
	}

	t.Run("foreign holder", func(t *testing.T) {
		starts := 0
		err := leavesUDPTwinFree(t, func() *Server {
			starts++
			if starts > 1 {
				return start("127.0.0.1:0", WithHTTP3(false))
			}
			ln, pc := listenTCPAndUDP(t)
			t.Cleanup(func() { _ = pc.Close() })
			return start("", WithListener(ln), WithHTTP3(false))
		})
		if err != nil {
			t.Fatalf("a foreign holder was reported as the server's socket: %v", err)
		}
		if starts < 2 {
			t.Fatalf("servers started = %d, want at least 2: the held port was not noticed", starts)
		}
	})

	t.Run("server holds the socket", func(t *testing.T) {
		starts := 0
		err := leavesUDPTwinFree(t, func() *Server {
			starts++
			ln, pc := listenTCPAndUDP(t)
			return start("", WithListener(ln), WithPacketConn(pc))
		})
		if !errors.Is(err, syscall.EADDRINUSE) {
			t.Fatalf("error = %v, want %v", err, syscall.EADDRINUSE)
		}
		if starts != udpTwinAttempts {
			t.Fatalf("servers started = %d, want %d", starts, udpTwinAttempts)
		}
	})
}

// TestWithHTTP3Off_NoAltSvcAndNoUDPSocket pins the off path: the REST port is
// TCP only, so its UDP twin stays free for another holder and no response
// advertises an HTTP/3 endpoint that does not exist.
func TestWithHTTP3Off_NoAltSvcAndNoUDPSocket(t *testing.T) {
	tlsCfg, pool := generateTestTLSConfig(t)
	err := leavesUDPTwinFree(t, func() *Server {
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(tlsCfg), WithHTTP3(false))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)

		if got := getHealthAltSvc(t, srv, pool); got != "" {
			t.Fatalf("Alt-Svc = %q with HTTP/3 off, want none", got)
		}
		if srv.http3Conn != nil || srv.http3Server != nil || srv.http3Transport != nil {
			t.Fatal("HTTP/3 state was built with HTTP/3 off")
		}
		return srv
	})
	if err != nil {
		t.Fatalf("UDP bind on the REST port failed with HTTP/3 off: %v", err)
	}
}

// TestWithHTTP3Off_PreboundListener serves the handed-over TCP listener alone.
func TestWithHTTP3Off_PreboundListener(t *testing.T) {
	tlsCfg, pool := generateTestTLSConfig(t)
	err := leavesUDPTwinFree(t, func() *Server {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		srv := NewServer(&mockKVService{}, &mockAdminService{}, "", WithTLS(tlsCfg), WithListener(ln), WithHTTP3(false))
		if err := srv.Start(); err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(srv.Stop)
		if got := getHealthAltSvc(t, srv, pool); got != "" {
			t.Fatalf("Alt-Svc = %q with HTTP/3 off, want none", got)
		}
		return srv
	})
	if err != nil {
		t.Fatalf("UDP bind on the REST port failed with HTTP/3 off: %v", err)
	}
}

// TestWithHTTP3Default_AltSvcAndUDPBound pins the default: HTTP/3 on, the
// UDP twin of the REST port held, and Alt-Svc naming that port. WithHTTP3(true)
// is the same as no option.
func TestWithHTTP3Default_AltSvcAndUDPBound(t *testing.T) {
	for name, opts := range map[string][]ServerOption{"default": nil, "WithHTTP3(true)": {WithHTTP3(true)}} {
		t.Run(name, func(t *testing.T) {
			tlsCfg, pool := generateTestTLSConfig(t)
			srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", append([]ServerOption{WithTLS(tlsCfg)}, opts...)...)
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			t.Cleanup(srv.Stop)

			_, port, _ := net.SplitHostPort(srv.Addr())
			if got, want := getHealthAltSvc(t, srv, pool), `h3=":`+port+`"`; !strings.HasPrefix(got, want) {
				t.Fatalf("Alt-Svc = %q, want prefix %q", got, want)
			}
			if err := udpBindable(t, srv); err == nil {
				t.Fatalf("UDP bind on the REST port %s succeeded: the HTTP/3 socket is not held", srv.Addr())
			}
		})
	}
}

// TestWithHTTP3Off_WebTransportIsATypedError: WebTransport is served over
// HTTP/3, so asking for both is refused at Start, before any socket is bound.
func TestWithHTTP3Off_WebTransportIsATypedError(t *testing.T) {
	tlsCfg, _ := generateTestTLSConfig(t)
	h := func(*WebTransportSession, *auth.Identity, string) {}
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "127.0.0.1:0", WithTLS(tlsCfg), WithWebTransportHandler("/wt", h), WithHTTP3(false))
	err := srv.Start()
	if err == nil {
		srv.Stop()
		t.Fatal("Start succeeded with WebTransport on and HTTP/3 off")
	}
	var target *HTTP3DisabledError
	if !errors.As(err, &target) {
		t.Fatalf("Start error = %v (%T), want *HTTP3DisabledError", err, err)
	}
	if target.WebTransportPath != "/wt" || target.PacketConn {
		t.Fatalf("HTTP3DisabledError = %+v, want WebTransportPath /wt", target)
	}
	if got, want := err.Error(), `rest: WebTransport on path "/wt" needs HTTP/3, which is disabled`; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if srv.listener != nil {
		t.Fatal("a listener was bound before the refusal")
	}
}

// TestWithHTTP3Off_PacketConnIsATypedError: a pre-bound HTTP/3 socket on a
// server with HTTP/3 off is refused, and both handed-over sockets are closed.
func TestWithHTTP3Off_PacketConnIsATypedError(t *testing.T) {
	tlsCfg, _ := generateTestTLSConfig(t)
	ln, pc := listenTCPAndUDP(t)
	srv := NewServer(&mockKVService{}, &mockAdminService{}, "", WithTLS(tlsCfg), WithListener(ln), WithPacketConn(pc), WithHTTP3(false))
	err := srv.Start()
	var target *HTTP3DisabledError
	if !errors.As(err, &target) || !target.PacketConn {
		t.Fatalf("Start error = %v (%T), want *HTTP3DisabledError{PacketConn: true}", err, err)
	}
	if got, want := err.Error(), "rest: an HTTP/3 socket was supplied but HTTP/3 is disabled"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
	if _, _, rerr := pc.ReadFrom(make([]byte, 1)); !errors.Is(rerr, net.ErrClosed) {
		t.Fatalf("pre-bound packet conn not closed: ReadFrom error = %v", rerr)
	}
}
