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
	"context"
	"crypto/tls"
	"errors"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

// openUDPPorts lists the local ports of the UDP sockets this process holds,
// by socket inode, from what the kernel reports rather than from what the
// server says it opened.
func openUDPPorts(t *testing.T) map[string]int {
	t.Helper()
	fds, err := filepath.Glob("/proc/self/fd/*")
	if err != nil {
		t.Fatalf("list the open files: %v", err)
	}
	own := map[string]bool{}
	for _, fd := range fds {
		// A descriptor closed since the listing has no link left to read.
		link, err := os.Readlink(fd)
		if err != nil {
			continue
		}
		if inode, ok := strings.CutPrefix(link, "socket:["); ok {
			own[strings.TrimSuffix(inode, "]")] = true
		}
	}
	ports := map[string]int{}
	for _, table := range []string{"/proc/self/net/udp", "/proc/self/net/udp6"} {
		data, err := os.ReadFile(table)
		if errors.Is(err, os.ErrNotExist) {
			continue // A host without IPv6 has no udp6 table.
		}
		if err != nil {
			t.Fatalf("read the socket table: %v", err)
		}
		// Column 1 is the local address as hex address:port, column 9 the
		// socket's inode; the first line is the heading.
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n")[1:] {
			cols := strings.Fields(line)
			if len(cols) < 10 || !own[cols[9]] {
				continue
			}
			_, hexPort, _ := strings.Cut(cols[1], ":")
			port, err := strconv.ParseUint(hexPort, 16, 16)
			if err != nil {
				t.Fatalf("socket table line %q: %v", line, err)
			}
			ports[cols[9]] = int(port)
		}
	}
	return ports
}

// TestStart_EveryQUICListenerAsksPreHandshakeAdmission starts a server with
// every network API on, lists the UDP sockets it opened, and connects to each
// one: a listener that does not ask the check, now or added later, fails here.
// The sealed-window server is the one ServeSealedWindow starts.
func TestStart_EveryQUICListenerAsksPreHandshakeAdmission(t *testing.T) {
	t.Run("serving", func(t *testing.T) {
		requireEveryQUICListenerAsks(t, func(cfg *config.Config, check ServerOption) *Server {
			return New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA), check)
		})
	})
	t.Run("sealed window", func(t *testing.T) {
		probe := &fakeSealedProbe{}
		probe.sealed.Store(true)
		requireEveryQUICListenerAsks(t, func(cfg *config.Config, check ServerOption) *Server {
			return New(cfg, nil, nil, WithCeremonyCA(testServerCA), check, withSealedWindowListener(probe))
		})
	})
}

// requireEveryQUICListenerAsks starts the server build returns and fails for
// each QUIC listener it opened that does not ask the check passed to build.
func requireEveryQUICListenerAsks(t *testing.T, build func(cfg *config.Config, check ServerOption) *Server) {
	t.Helper()
	var mu sync.Mutex
	asked := map[string]bool{}
	cfg := testConfigFull(t, protocolFlags{rest: true, grpc: true, quic: true, mcp: true}, "")
	srv := build(cfg, WithPreHandshakeAdmission(func(remote net.Addr) error {
		mu.Lock()
		defer mu.Unlock()
		asked[remote.String()] = true
		return errors.New("refused by the check")
	}))

	before := openUDPPorts(t)
	if err := srv.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(srv.Stop)
	listeners := map[int]bool{}
	for inode, port := range openUDPPorts(t) {
		if _, held := before[inode]; !held {
			listeners[port] = true
		}
	}
	for api, addr := range map[string]string{"REST over HTTP/3": srv.RESTAddr(), "native QUIC": srv.QUICAddr()} {
		_, port, err := net.SplitHostPort(addr)
		if err != nil {
			t.Fatalf("%s address %q: %v", api, addr, err)
		}
		if n, err := strconv.Atoi(port); err != nil || !listeners[n] {
			t.Fatalf("%s listens on %s, which is not among the UDP sockets found: %v", api, addr, listeners)
		}
	}

	for port := range listeners {
		client := listenUDP(t)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := quic.Dial(ctx, client, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: port},
			&tls.Config{NextProtos: []string{"h3"}, MinVersion: tls.VersionTLS13}, &quic.Config{})
		cancel()
		var transportErr *quic.TransportError
		if !errors.As(err, &transportErr) || transportErr.ErrorCode != quic.ConnectionRefused {
			t.Errorf("the QUIC listener on UDP port %d answered %v, want CONNECTION_REFUSED", port, err)
		}
		mu.Lock()
		if !asked[client.LocalAddr().String()] {
			t.Errorf("the QUIC listener on UDP port %d did not ask the admission check", port)
		}
		mu.Unlock()
	}
}
