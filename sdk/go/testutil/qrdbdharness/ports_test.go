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

import "testing"

// The reservation itself -- the window, the cross-process lock, the
// dual-protocol probe -- is tested in internal/netport. These tests pin what
// the harness adds: one shared reservation behind both protocol spellings.

func TestReservePortBatchUniqueness(t *testing.T) {
	tcp, err := ReserveTCPPorts(2)
	if err != nil {
		t.Fatalf("ReserveTCPPorts: %v", err)
	}
	udp, err := ReserveUDPPorts(2)
	if err != nil {
		t.Fatalf("ReserveUDPPorts: %v", err)
	}
	seen := map[int]struct{}{}
	for _, port := range append(tcp, udp...) {
		if _, ok := seen[port]; ok {
			t.Fatalf("port %d was reserved twice", port)
		}
		seen[port] = struct{}{}
	}
}

func TestReserveSinglePortsAreDistinct(t *testing.T) {
	tcp, err := ReserveTCPPort()
	if err != nil {
		t.Fatalf("ReserveTCPPort: %v", err)
	}
	udp, err := ReserveUDPPort()
	if err != nil {
		t.Fatalf("ReserveUDPPort: %v", err)
	}
	if tcp <= 0 || udp <= 0 || tcp == udp {
		t.Fatalf("ReserveTCPPort = %d, ReserveUDPPort = %d; want two distinct ports", tcp, udp)
	}
}

func TestReservePortsOfZeroReservesNothing(t *testing.T) {
	for name, reserve := range map[string]func(int) ([]int, error){
		"TCP": ReserveTCPPorts,
		"UDP": ReserveUDPPorts,
	} {
		ports, err := reserve(0)
		if err != nil || len(ports) != 0 {
			t.Errorf("Reserve%sPorts(0) = (%v, %v), want no ports and no error", name, ports, err)
		}
	}
}
