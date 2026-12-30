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

package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"

	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	grpctransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
	mcptransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/mcp"
	quictransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/quic"
	resttransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/rest"
	unixtransport "github.com/jeremyhahn/go-qrdb/sdk/go/transport/unix"
)

const (
	// closingHold is how long the ceremony stays unanswered once the window
	// has read the barrier unsealed: long enough for its stop to be under way.
	closingHold = 500 * time.Millisecond

	// answerHold is how long a finished answer is kept from the client.
	answerHold = 2500 * time.Millisecond
)

// closingProbe is a barrier an init unseals: closing closes at the first read
// that finds it unsealed, which is the one the window stops on.
type closingProbe struct {
	unsealed atomic.Bool
	once     sync.Once
	closing  chan struct{}
}

func (p *closingProbe) IsSealed() bool {
	if !p.unsealed.Load() {
		return true
	}
	p.once.Do(func() { close(p.closing) })
	return false
}

func (p *closingProbe) Initialized(context.Context) (bool, error) { return p.unsealed.Load(), nil }

// closingCeremony is an init that unseals the barrier and finishes only once
// the window is closing.
type closingCeremony struct {
	service.CeremonyServicer
	probe *closingProbe
	calls atomic.Int32
	// finished closes as the ceremony returns, with the answer still to be
	// written.
	finished chan struct{}
	hold     *answerGate
}

func (c *closingCeremony) CeremonyInitialize(ctx context.Context, _ ceremony.CeremonyCA, _ *service.CeremonyInitializeOptions) (*service.CeremonyInitResult, error) {
	if c.calls.Add(1) > 1 {
		return nil, errors.New("a second init reached the ceremony")
	}
	c.probe.unsealed.Store(true)
	select {
	case <-c.probe.closing:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	timer := time.NewTimer(closingHold)
	defer timer.Stop()
	<-timer.C
	c.hold.shut()
	close(c.finished)
	return &service.CeremonyInitResult{
		SPKIPin:               "pin-of-the-only-init",
		State:                 "operational",
		AdminCertPEM:          []byte("admin-cert"),
		AdminKeyPEM:           []byte("admin-key"),
		AdminCredentialSource: "generated",
	}, nil
}

// initClient is the part of a transport client an init needs.
type initClient interface {
	Connect(ctx context.Context) error
	CeremonyInitialize(ctx context.Context, req *transport.CeremonyInitializeRequest) (*transport.CeremonyInitializeResponse, error)
	Close() error
}

// http3InitClient is an initClient over the REST listener's HTTP/3 sibling,
// which no SDK transport dials by default.
type http3InitClient struct {
	base string
	rt   *http3.Transport
}

func (c *http3InitClient) do(ctx context.Context, method, path string, in any) (int, []byte, error) {
	var body []byte
	if in != nil {
		var err error
		if body, err = json.Marshal(in); err != nil {
			return 0, nil, err
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.rt.RoundTrip(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, err
}

func (c *http3InitClient) Connect(ctx context.Context) error {
	_, _, err := c.do(ctx, http.MethodGet, "/health", nil)
	return err
}

func (c *http3InitClient) CeremonyInitialize(ctx context.Context, r *transport.CeremonyInitializeRequest) (*transport.CeremonyInitializeResponse, error) {
	status, out, err := c.do(ctx, http.MethodPost, "/v1/ceremony/initialize", r)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK && status != http.StatusCreated {
		return nil, &transport.RequestError{Method: "initialize", StatusCode: status, Err: errors.New(string(out))}
	}
	resp := new(transport.CeremonyInitializeResponse)
	return resp, json.Unmarshal(out, resp)
}

func (c *http3InitClient) Close() error { return c.rt.Close() }

// answerGate holds back what a relay would hand the client.
type answerGate struct {
	mu   sync.Mutex
	open chan struct{}
}

func newAnswerGate() *answerGate {
	g := &answerGate{open: make(chan struct{})}
	close(g.open)
	return g
}

func (g *answerGate) shut() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.open = make(chan struct{})
}

func (g *answerGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	select {
	case <-g.open:
	default:
		close(g.open)
	}
}

func (g *answerGate) wait() {
	g.mu.Lock()
	open := g.open
	g.mu.Unlock()
	<-open
}

// relayQueue bounds the messages a relay holds for the client; an init's
// answer is a handful.
const relayQueue = 4096

// relayDown moves every message read returns to write, in order, each only
// once gate lets it pass. Reading never waits on the gate, so the server sees
// a network that took its answer.
func relayDown(gate *answerGate, read func([]byte) (int, error), write func([]byte) error, done func()) {
	queue := make(chan []byte, relayQueue)
	go func() {
		defer close(queue)
		buf := make([]byte, 64<<10)
		for {
			n, err := read(buf)
			if n > 0 {
				queue <- append([]byte(nil), buf[:n]...)
			}
			if err != nil {
				return
			}
		}
	}()
	go func() {
		defer done()
		for msg := range queue {
			gate.wait()
			if err := write(msg); err != nil {
				return
			}
		}
		gate.wait()
	}()
}

// relayStream forwards stream connections from a listener of its own to
// target and returns the listener's address.
func relayStream(t *testing.T, network, listen, target string, gate *answerGate) string {
	t.Helper()
	ln, err := net.Listen(network, listen)
	if err != nil {
		t.Fatalf("relay listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			client, err := ln.Accept()
			if err != nil {
				return
			}
			server, err := net.Dial(network, target)
			if err != nil {
				_ = client.Close()
				continue
			}
			t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
			go func() {
				buf := make([]byte, 64<<10)
				for {
					n, err := client.Read(buf)
					if n > 0 {
						if _, werr := server.Write(buf[:n]); werr != nil {
							return
						}
					}
					if err != nil {
						_ = server.Close()
						return
					}
				}
			}()
			relayDown(gate, server.Read,
				func(b []byte) error { _, err := client.Write(b); return err },
				func() { _ = client.Close() })
		}
	}()
	return ln.Addr().String()
}

// relayDatagrams forwards one client's datagrams to target and returns the
// address the client sends to.
func relayDatagrams(t *testing.T, target string, gate *answerGate) string {
	t.Helper()
	front, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("relay listen: %v", err)
	}
	t.Cleanup(func() { _ = front.Close() })
	raddr, err := net.ResolveUDPAddr("udp", target)
	if err != nil {
		t.Fatalf("resolve %s: %v", target, err)
	}
	back, err := net.DialUDP("udp", nil, raddr)
	if err != nil {
		t.Fatalf("relay dial: %v", err)
	}
	t.Cleanup(func() { _ = back.Close() })

	var client atomic.Pointer[net.UDPAddr]
	go func() {
		buf := make([]byte, 64<<10)
		for {
			n, from, err := front.ReadFromUDP(buf)
			if err != nil {
				return
			}
			client.Store(from)
			_, _ = back.Write(buf[:n])
		}
	}()
	relayDown(gate, back.Read,
		func(b []byte) error { _, err := front.WriteToUDP(b, client.Load()); return err },
		func() {})
	return front.LocalAddr().String()
}

// TestServeSealedWindow_AFinishedInitIsAnswered pins that the window closing
// on an init does not take that init's answer with it. The init unseals the
// barrier, finishes while the listener is already stopping, and its answer
// reaches the client late; the client still gets it. A request that is new
// once the window closed is refused throughout. An init takes effect once, so
// a caller that loses the answer -- which carries the admin credential -- has
// no second one to ask for.
func TestServeSealedWindow_AFinishedInitIsAnswered(t *testing.T) {
	t.Parallel()
	socket := func(t *testing.T) string { return filepath.Join(t.TempDir(), "q.sock") }
	hostPort := func(port int) string { return net.JoinHostPort("127.0.0.1", strconv.Itoa(port)) }

	for _, tc := range []struct {
		name  string
		flags protocolFlags
		addr  func(cfg *config.Config) string
		relay func(t *testing.T, target string, gate *answerGate) string
		dial  func(t *testing.T, addr string) (initClient, error)
	}{
		{
			name:  "rest",
			flags: protocolFlags{rest: true},
			addr:  func(cfg *config.Config) string { return hostPort(cfg.Server.AdminPort) },
			relay: func(t *testing.T, target string, gate *answerGate) string {
				return relayStream(t, "tcp", "127.0.0.1:0", target, gate)
			},
			dial: func(t *testing.T, addr string) (initClient, error) {
				return resttransport.New(transport.WithAddress("https://"+addr), testAutoProvisionClientTLSOption(t))
			},
		},
		{
			name:  "http3",
			flags: protocolFlags{rest: true},
			addr:  func(cfg *config.Config) string { return hostPort(cfg.Server.AdminPort) },
			relay: relayDatagrams,
			dial: func(t *testing.T, addr string) (initClient, error) {
				return &http3InitClient{base: "https://" + addr, rt: &http3.Transport{TLSClientConfig: &tls.Config{
					RootCAs: testServerCAPool(t), ServerName: "localhost", MinVersion: tls.VersionTLS13,
				}}}, nil
			},
		},
		{
			name:  "grpc",
			flags: protocolFlags{grpc: true},
			addr:  func(cfg *config.Config) string { return hostPort(cfg.Server.GRPCPort) },
			relay: func(t *testing.T, target string, gate *answerGate) string {
				return relayStream(t, "tcp", "127.0.0.1:0", target, gate)
			},
			dial: func(t *testing.T, addr string) (initClient, error) {
				return grpctransport.New(transport.WithAddress(addr), testAutoProvisionClientTLSOption(t))
			},
		},
		{
			name:  "quic",
			flags: protocolFlags{quic: true},
			addr:  func(cfg *config.Config) string { return hostPort(cfg.Server.QUICPort) },
			relay: relayDatagrams,
			dial: func(t *testing.T, addr string) (initClient, error) {
				return quictransport.New(transport.WithAddress(addr), testAutoProvisionClientTLSOption(t))
			},
		},
		{
			name:  "mcp",
			flags: protocolFlags{mcp: true},
			addr:  func(cfg *config.Config) string { return hostPort(cfg.MCP.Port) },
			relay: func(t *testing.T, target string, gate *answerGate) string {
				return relayStream(t, "tcp", "127.0.0.1:0", target, gate)
			},
			dial: func(t *testing.T, addr string) (initClient, error) {
				return mcptransport.New(transport.WithAddress("https://"+addr+"/mcp"), testAutoProvisionClientTLSOption(t))
			},
		},
		{
			name:  "unix",
			flags: protocolFlags{unix: true},
			addr:  func(cfg *config.Config) string { return cfg.Unix.SocketPath },
			relay: func(t *testing.T, target string, gate *answerGate) string {
				return relayStream(t, "unix", socket(t), target, gate)
			},
			dial: func(t *testing.T, addr string) (initClient, error) {
				return unixtransport.New(transport.WithAddress(addr), testAutoProvisionClientTLSOption(t))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
			defer cancel()

			cfg := testConfigFull(t, tc.flags, socket(t))
			cfg.Server.GRPCPort = freeDualStackPort(t)
			cfg.Server.QUICPort = freeDualStackPort(t)
			cfg.MCP.Port = freeDualStackPort(t)

			gate := newAnswerGate()
			defer gate.release()
			probe := &closingProbe{closing: make(chan struct{})}
			core := &closingCeremony{probe: probe, finished: make(chan struct{}), hold: gate}
			serveCtx, stopServe := context.WithCancel(ctx)
			defer stopServe()
			served := make(chan error, 1)
			go func() {
				served <- ServeSealedWindow(serveCtx, cfg, probe, WithCeremonyCA(testServerCA), WithCeremonyService(core))
			}()

			connect := func(addr string) initClient {
				t.Helper()
				retry := time.NewTicker(50 * time.Millisecond)
				defer retry.Stop()
				for {
					client, err := tc.dial(t, addr)
					if err != nil {
						t.Fatalf("new client: %v", err)
					}
					attempt, done := context.WithTimeout(ctx, 5*time.Second)
					err = client.Connect(attempt)
					done()
					if err == nil {
						t.Cleanup(func() { _ = client.Close() })
						return client
					}
					_ = client.Close()
					select {
					case <-ctx.Done():
						t.Fatalf("connect: %v", err)
					case <-retry.C:
					}
				}
			}
			// other is connected before the window closes, so what refuses
			// its request is the window and not a missing listener.
			other := connect(tc.addr(cfg))
			caller := connect(tc.relay(t, tc.addr(cfg), gate))

			req := func() *transport.CeremonyInitializeRequest {
				return &transport.CeremonyInitializeRequest{
					SOPin: transport.Secret("so-pin-12345"), UserPin: transport.Secret("user-pin-12345"), AdminGenerate: true,
				}
			}
			type answer struct {
				resp *transport.CeremonyInitializeResponse
				err  error
			}
			answered := make(chan answer, 1)
			go func() {
				resp, err := caller.CeremonyInitialize(ctx, req())
				answered <- answer{resp, err}
			}()

			select {
			case <-core.finished:
			case got := <-answered:
				t.Fatalf("init ended before the ceremony did: %+v, %v", got.resp, got.err)
			case <-ctx.Done():
				t.Fatal("the init never finished")
			}

			late := time.NewTimer(answerHold)
			defer late.Stop()
			newCtx, newDone := context.WithTimeout(ctx, answerHold/2)
			if resp, err := other.CeremonyInitialize(newCtx, req()); err == nil {
				t.Errorf("a new init was served by the closed window: %+v", resp)
			}
			newDone()

			<-late.C
			gate.release()
			select {
			case got := <-answered:
				if got.err != nil {
					t.Fatalf("the finished init's answer was lost: %v", got.err)
				}
				if got.resp.SPKIPin != "pin-of-the-only-init" {
					t.Errorf("SPKIPin = %q, want the finished init's", got.resp.SPKIPin)
				}
			case <-ctx.Done():
				t.Fatal("the init was never answered")
			}
			if n := core.calls.Load(); n != 1 {
				t.Errorf("%d inits reached the ceremony, want 1", n)
			}
			select {
			case err := <-served:
				if err != nil {
					t.Fatalf("ServeSealedWindow: %v", err)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("the window did not stop after its last answer")
			}
		})
	}
}
