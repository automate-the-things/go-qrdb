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

package discovery

import (
	"context"
	"errors"
	"net"
	"testing"
)

func mockLookupSRV(records []*net.SRV, err error) LookupSRVFunc {
	return func(service, proto, name string) (string, []*net.SRV, error) {
		return "", records, err
	}
}

func TestDNSDiscovery_Discover(t *testing.T) {
	records := []*net.SRV{
		{Target: "node1.example.com.", Port: 5000, Priority: 1, Weight: 1},
		{Target: "node2.example.com.", Port: 5001, Priority: 1, Weight: 1},
		{Target: "node3.example.com.", Port: 5002, Priority: 1, Weight: 1},
	}

	dns := NewDNSDiscovery(DNSConfig{
		Service:  "_raft",
		Proto:    "_udp",
		Domain:   "example.com",
		LookupFn: mockLookupSRV(records, nil),
	})

	peers, err := dns.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(peers) != 3 {
		t.Fatalf("expected 3 peers, got %d", len(peers))
	}

	// Verify addresses have trailing dot stripped.
	for _, p := range peers {
		if p.Address == "" {
			t.Error("peer address should not be empty")
		}
		if p.NodeID == 0 {
			t.Error("peer NodeID should not be zero")
		}
	}

	// Verify first peer address format.
	if peers[0].Address != "node1.example.com:5000" {
		t.Errorf("peer[0].Address = %q, want %q", peers[0].Address, "node1.example.com:5000")
	}
}

func TestDNSDiscovery_LookupError(t *testing.T) {
	lookupErr := errors.New("dns: no such host")
	dns := NewDNSDiscovery(DNSConfig{
		Service:  "_raft",
		Proto:    "_udp",
		Domain:   "nonexistent.example.com",
		LookupFn: mockLookupSRV(nil, lookupErr),
	})

	_, err := dns.Discover(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	var de *Error
	if !errors.As(err, &de) {
		t.Errorf("expected Error, got %T: %v", err, err)
	}
	if !errors.Is(err, lookupErr) {
		t.Errorf("expected wrapped lookup error, got: %v", err)
	}
}

func TestDNSDiscovery_NoRecords(t *testing.T) {
	dns := NewDNSDiscovery(DNSConfig{
		Service:  "_raft",
		Proto:    "_udp",
		Domain:   "empty.example.com",
		LookupFn: mockLookupSRV([]*net.SRV{}, nil),
	})

	_, err := dns.Discover(context.Background())
	if err == nil {
		t.Fatal("expected NoPeersError, got nil")
	}
	var npe *NoPeersError
	if !errors.As(err, &npe) {
		t.Errorf("expected NoPeersError, got %T: %v", err, err)
	}
}

func TestDNSDiscovery_NoTrailingDot(t *testing.T) {
	records := []*net.SRV{
		{Target: "host.example.com", Port: 8080, Priority: 1, Weight: 1},
	}
	dns := NewDNSDiscovery(DNSConfig{
		Service:  "_raft",
		Proto:    "_udp",
		Domain:   "example.com",
		LookupFn: mockLookupSRV(records, nil),
	})

	peers, err := dns.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if peers[0].Address != "host.example.com:8080" {
		t.Errorf("Address = %q, want %q", peers[0].Address, "host.example.com:8080")
	}
}

func TestDNSDiscovery_UniqueNodeIDs(t *testing.T) {
	records := []*net.SRV{
		{Target: "node1.example.com.", Port: 5000, Priority: 1, Weight: 1},
		{Target: "node2.example.com.", Port: 5000, Priority: 1, Weight: 1},
	}
	dns := NewDNSDiscovery(DNSConfig{
		Service:  "_raft",
		Proto:    "_udp",
		Domain:   "example.com",
		LookupFn: mockLookupSRV(records, nil),
	})

	peers, err := dns.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if peers[0].NodeID == peers[1].NodeID {
		t.Error("different SRV records should produce different NodeIDs")
	}
}

func TestDNSDiscovery_Name(t *testing.T) {
	dns := NewDNSDiscovery(DNSConfig{})
	if name := dns.Name(); name != "dns" {
		t.Errorf("Name() = %q, want %q", name, "dns")
	}
}

func TestDNSDiscovery_Stop(t *testing.T) {
	dns := NewDNSDiscovery(DNSConfig{})
	if err := dns.Stop(); err != nil {
		t.Errorf("Stop() returned unexpected error: %v", err)
	}
}

func TestDNSDiscovery_NilLookupFnUsesDefault(t *testing.T) {
	dns := NewDNSDiscovery(DNSConfig{
		Service: "_raft",
		Proto:   "_udp",
		Domain:  "example.com",
	})
	// The internal lookupFn should not be nil.
	if dns.lookupFn == nil {
		t.Error("lookupFn should default to net.LookupSRV, not nil")
	}
}
