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

package cluster

import (
	"errors"
	"testing"
)

func TestCheckRaftTransportPort(t *testing.T) {
	tests := []struct {
		name    string
		addr    string
		refused bool
	}{
		{name: "fixed port", addr: "127.0.0.1:63001"},
		{name: "port zero", addr: "127.0.0.1:0", refused: true},
		{name: "wildcard port zero", addr: "0.0.0.0:0", refused: true},
		{name: "unparseable is left to its own validation", addr: "no-port"},
		{name: "empty", addr: ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := CheckRaftTransportPort("raft.raft_address", tc.addr)
			if !tc.refused {
				if err != nil {
					t.Fatalf("CheckRaftTransportPort(%q) = %v, want nil", tc.addr, err)
				}
				return
			}
			var zero *RaftPortZeroError
			if !errors.As(err, &zero) || zero.Field != "raft.raft_address" || zero.Address != tc.addr {
				t.Fatalf("CheckRaftTransportPort(%q) = %v, want *RaftPortZeroError", tc.addr, err)
			}
		})
	}
}

func TestRaftPortZeroError_Error(t *testing.T) {
	got := (&RaftPortZeroError{Field: "--raft-listen-address", Address: "0.0.0.0:0"}).Error()
	want := `cluster: --raft-listen-address "0.0.0.0:0": port 0 is not supported for a multi-node Raft transport: ` +
		"go-quicraft binds the socket itself and peers dial the advertised port; reserve a fixed port"
	if got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}
