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

package server

import (
	"errors"
	"net"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/config"
)

// TestStart_HTTP3SettingDecidesRESTUDPSocket pins that the server binds the
// REST port's UDP twin from protocols.http3 on a raft-mode config: off, the
// REST port is TCP only and its UDP twin stays free; on (and unset), the
// server holds it for HTTP/3.
func TestStart_HTTP3SettingDecidesRESTUDPSocket(t *testing.T) {
	for _, tc := range []struct {
		name    string
		http3   *bool
		wantUDP bool
	}{
		{name: "off", http3: config.BoolPtr(false), wantUDP: false},
		{name: "on", http3: config.BoolPtr(true), wantUDP: true},
		{name: "unset", http3: nil, wantUDP: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := testConfigFull(t, protocolFlags{rest: true}, "")
			cfg.Protocols.HTTP3 = tc.http3
			srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA))
			if err := srv.Start(); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer srv.Stop()

			addr := srv.RESTAddr()
			if addr == "" {
				t.Fatal("REST server has no address")
			}
			pc, err := net.ListenPacket("udp", addr)
			if err == nil {
				_ = pc.Close()
			}
			if held := err != nil; held != tc.wantUDP {
				t.Fatalf("UDP %s held by the server = %v, want %v (ListenPacket err = %v)", addr, held, tc.wantUDP, err)
			}
		})
	}
}

// TestStart_HTTP3OffRefusesPreboundPacketConn pins that a server with HTTP/3
// off refuses a pre-bound REST UDP socket and closes every pre-bound socket.
func TestStart_HTTP3OffRefusesPreboundPacketConn(t *testing.T) {
	cfg := testConfigFull(t, protocolFlags{rest: true}, "")
	cfg.Protocols.HTTP3 = config.BoolPtr(false)
	restLn, restPC := listenTCP(t), listenUDP(t)
	srv := New(cfg, newMockKVService(), &mockAdminService{}, WithCeremonyCA(testServerCA),
		WithRESTListener(restLn), WithRESTPacketConn(restPC))
	err := srv.Start()
	var want *PreboundSocketError
	if !errors.As(err, &want) || want.Protocol != "http3" {
		srv.Stop()
		t.Fatalf("Start = %v, want *PreboundSocketError for http3", err)
	}
	if _, err := restLn.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("a refused Start must close the pre-bound REST listener (Accept err = %v)", err)
	}
	if err := restPC.SetReadDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("a refused Start must close the pre-bound HTTP/3 socket (SetReadDeadline err = %v)", err)
	}
}
