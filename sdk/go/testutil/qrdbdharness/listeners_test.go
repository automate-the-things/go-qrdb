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

package qrdbdharness

import (
	"errors"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
)

// appendedPorts parses the flag/port pairs ReserveListenerPorts appended
// after the first n args.
func appendedPorts(t *testing.T, out []string, n int) map[string]int {
	t.Helper()
	tail := out[n:]
	if len(tail)%2 != 0 {
		t.Fatalf("appended args %q are not flag/value pairs", tail)
	}
	ports := make(map[string]int, len(tail)/2)
	for i := 0; i < len(tail); i += 2 {
		port, err := strconv.Atoi(tail[i+1])
		if err != nil {
			t.Fatalf("%s value %q is not a port: %v", tail[i], tail[i+1], err)
		}
		if _, dup := ports[tail[i]]; dup {
			t.Fatalf("%s appended twice: %q", tail[i], tail)
		}
		ports[tail[i]] = port
	}
	return ports
}

func TestReserveListenerPortsFillsDefaultOnListeners(t *testing.T) {
	args := []string{"start", "--raft-data-dir", "/data"}

	out, err := ReserveListenerPorts(args)
	if err != nil {
		t.Fatalf("ReserveListenerPorts: %v", err)
	}
	if !slices.Equal(out[:len(args)], args) {
		t.Fatalf("leading args = %q, want %q unchanged", out[:len(args)], args)
	}
	ports := appendedPorts(t, out, len(args))
	want := []string{"--server-admin-port", "--server-grpc-port", "--bootstrap-noise-port"}
	if len(ports) != len(want) {
		t.Fatalf("appended %v, want exactly %q", ports, want)
	}
	// Where in the window netport draws a port from is netport's to pin
	// (internal/netport/window_test.go); here every listener gets its own.
	seen := make(map[int]bool, len(ports))
	for _, flag := range want {
		port, ok := ports[flag]
		if !ok {
			t.Fatalf("%s not appended: %q", flag, out)
		}
		if port <= 0 {
			t.Errorf("%s = %d, want a reserved port", flag, port)
		}
		if seen[port] {
			t.Errorf("port %d handed to two listeners", port)
		}
		seen[port] = true
	}
}

func TestReserveListenerPortsReservesEnabledListeners(t *testing.T) {
	args := []string{"start", "--protocols-quic", "--protocols-mcp", "--cluster-join-enabled",
		"--protocols-mysql", "--protocols-postgresql=true"}

	out, err := ReserveListenerPorts(args)
	if err != nil {
		t.Fatalf("ReserveListenerPorts: %v", err)
	}
	ports := appendedPorts(t, out, len(args))
	for _, l := range defaultPortListeners {
		if _, ok := ports[l.port]; !ok {
			t.Errorf("%s not appended: %q", l.port, out)
		}
	}
}

func TestReserveListenerPortsKeepsChosenPorts(t *testing.T) {
	args := []string{"start", "--server-admin-port", "1234", "--server-grpc-port=5678",
		"--protocols-quic", "--server-quic-port", "4321", "--bootstrap-noise-port", "8765"}

	out, err := ReserveListenerPorts(args)
	if err != nil {
		t.Fatalf("ReserveListenerPorts: %v", err)
	}
	if !slices.Equal(out, args) {
		t.Fatalf("args = %q, want %q: every listener's port was already chosen", out, args)
	}
}

func TestReserveListenerPortsLeavesOtherCommands(t *testing.T) {
	for _, args := range [][]string{nil, {}, {"status"}, {"version", "--server-admin-port"}} {
		out, err := ReserveListenerPorts(args)
		if err != nil {
			t.Fatalf("ReserveListenerPorts(%q): %v", args, err)
		}
		if !slices.Equal(out, args) {
			t.Errorf("ReserveListenerPorts(%q) = %q, want it unchanged", args, out)
		}
	}
}

func TestReserveListenerPortsDoesNotWriteThroughInput(t *testing.T) {
	backing := make([]string, 1, 16)
	backing[0] = "start"

	out, err := ReserveListenerPorts(backing)
	if err != nil {
		t.Fatalf("ReserveListenerPorts: %v", err)
	}
	if len(out) == len(backing) {
		t.Fatalf("nothing appended: %q", out)
	}
	if spare := backing[1:cap(backing)]; slices.ContainsFunc(spare, func(s string) bool { return s != "" }) {
		t.Fatalf("caller's backing array was written: %q", spare)
	}
}

func TestReserveListenerPortsPropagatesReservationError(t *testing.T) {
	want := &netport.PortReservationError{Host: loopbackHost, Networks: []string{netport.NetworkTCP}, Requested: 1}
	saved := defaultPortListeners
	t.Cleanup(func() { defaultPortListeners = saved })
	defaultPortListeners = []listenerFlag{
		{port: "--server-admin-port", reserve: func() (int, error) { return 0, want }},
	}

	out, err := ReserveListenerPorts([]string{"start"})
	if !errors.Is(err, want) {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if out != nil {
		t.Fatalf("args = %q, want nil on error", out)
	}
}

func TestHasFlag(t *testing.T) {
	tests := []struct {
		args []string
		name string
		want bool
	}{
		{[]string{"start", "--server-admin-port", "1"}, "--server-admin-port", true},
		{[]string{"start", "--server-admin-port=1"}, "--server-admin-port", true},
		{[]string{"start", "--admin-portal", "1"}, "--server-admin-port", false},
		{[]string{"start", "--protocols-quic"}, "--protocols-quic", true},
		{[]string{"start"}, "--protocols-quic", false},
		{nil, "--server-admin-port", false},
	}
	for _, tt := range tests {
		if got := hasFlag(tt.args, tt.name); got != tt.want {
			t.Errorf("hasFlag(%q, %q) = %v, want %v", tt.args, tt.name, got, tt.want)
		}
	}
}

// TestStart_WithExactArgs: a `start` argv reaches the binary as the caller
// wrote it, where Start alone appends a port for every default-on listener.
func TestStart_WithExactArgs(t *testing.T) {
	echo, err := exec.LookPath("echo")
	if err != nil {
		t.Fatalf("LookPath(echo): %v", err)
	}
	args := []string{"start", "--config", "/qrdbd.yaml"}
	given := strings.Join(args, " ")
	run := func(opts ...DaemonOption) string {
		d, err := Start(echo, args, opts...)
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		if err := d.Wait(); err != nil {
			t.Fatalf("Wait: %v", err)
		}
		return strings.TrimSpace(d.Tail())
	}

	if got := run(WithExactArgs()); got != given {
		t.Errorf("args with WithExactArgs = %q, want %q", got, given)
	}
	if got := run(); !strings.HasPrefix(got, given+" --server-admin-port ") {
		t.Errorf("args without it = %q, want the reserved ports after %q", got, given)
	}
}
