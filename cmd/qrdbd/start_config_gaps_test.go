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

package main

import (
	"errors"
	"os"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/netport"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestResolveAutoConfig_PortProbeFailure covers each auto-selected listener
// port whose probe fails. The host is from TEST-NET-1 (RFC 5737), which no
// interface holds, so every bind is refused locally without any traffic.
// Each case marks the earlier ports as explicit so the probe under test is
// the first one to run.
func TestResolveAutoConfig_PortProbeFailure(t *testing.T) {
	const unboundHost = "192.0.2.1"
	tests := []struct {
		name     string
		explicit []string
		quic     bool
	}{
		{name: "admin port", explicit: []string{"raft-listen-address"}},
		{name: "grpc port", explicit: []string{"raft-listen-address", "server-admin-port"}},
		{name: "quic port", explicit: []string{"raft-listen-address", "server-admin-port", "server-grpc-port"}, quic: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cmd := newStartCmd()
			for _, name := range tt.explicit {
				value := "1"
				if name == "raft-listen-address" {
					value = "0.0.0.0:1"
				}
				if err := cmd.Flags().Set(name, value); err != nil {
					t.Fatalf("Set(%q): %v", name, err)
				}
			}
			f := &startFlags{Config: qrdbconfig.Config{
				Discovery: qrdbconfig.DiscoveryConfig{Method: "multicast"},
				Server:    qrdbconfig.ServerConfig{Host: unboundHost},
				Protocols: qrdbconfig.ProtocolsConfig{QUIC: tt.quic},
				Raft:      qrdbconfig.RaftConfig{DataDir: t.TempDir()},
				Auth:      qrdbconfig.AuthConfig{Enabled: qrdbconfig.BoolPtr(false)},
			}}
			err := resolveAutoConfig(cmd, f)
			var portErr *netport.NoFreePortError
			if !errors.As(err, &portErr) {
				t.Fatalf("resolveAutoConfig() error = %v (%T), want *netport.NoFreePortError", err, err)
			}
			if portErr.Host != unboundHost {
				t.Fatalf("NoFreePortError.Host = %q, want %q", portErr.Host, unboundHost)
			}
		})
	}
}

// TestRun_ExitCodes drives the daemon's root command through run() for a
// command that succeeds and for one cobra rejects.
func TestRun_ExitCodes(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want int
	}{
		{name: "version", args: []string{"qrdbd", "version"}, want: 0},
		{name: "unknown command", args: []string{"qrdbd", "no-such-command"}, want: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			saved := os.Args
			t.Cleanup(func() { os.Args = saved })
			os.Args = tt.args
			if got := run(); got != tt.want {
				t.Fatalf("run() = %d, want %d", got, tt.want)
			}
		})
	}
}
