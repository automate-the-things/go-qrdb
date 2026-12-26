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
	"testing"
)

func TestStaticDiscovery_Discover(t *testing.T) {
	peers := []Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
		{NodeID: 2, Address: "10.0.0.2:5000"},
		{NodeID: 3, Address: "10.0.0.3:5000"},
	}
	sd := NewStaticDiscovery(StaticConfig{Peers: peers})

	result, err := sd.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 3 {
		t.Fatalf("expected 3 peers, got %d", len(result))
	}
	for i, p := range result {
		if p.NodeID != peers[i].NodeID || p.Address != peers[i].Address {
			t.Errorf("peer[%d] = %+v, want %+v", i, p, peers[i])
		}
	}
}

func TestStaticDiscovery_EmptyConfig(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{})

	result, err := sd.Discover(context.Background())
	if result != nil {
		t.Errorf("expected nil result, got %v", result)
	}
	var npe *NoPeersError
	if !errors.As(err, &npe) {
		t.Errorf("expected NoPeersError, got %T: %v", err, err)
	}
}

func TestStaticDiscovery_DeepCopy(t *testing.T) {
	peers := []Peer{
		{NodeID: 1, Address: "10.0.0.1:5000"},
	}
	sd := NewStaticDiscovery(StaticConfig{Peers: peers})

	// Mutate the original slice.
	peers[0].Address = "mutated"

	result, err := sd.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if result[0].Address == "mutated" {
		t.Error("internal peers should not be affected by external mutation")
	}
	if result[0].Address != "10.0.0.1:5000" {
		t.Errorf("expected original address, got %s", result[0].Address)
	}
}

func TestStaticDiscovery_DiscoverReturnsCopy(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{
		Peers: []Peer{{NodeID: 1, Address: "10.0.0.1:5000"}},
	})

	result1, err := sd.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Mutate result.
	result1[0].Address = "mutated"

	result2, err := sd.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if result2[0].Address == "mutated" {
		t.Error("second Discover() should return an independent copy")
	}
}

func TestStaticDiscovery_Name(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{})
	if name := sd.Name(); name != "static" {
		t.Errorf("Name() = %q, want %q", name, "static")
	}
}

func TestStaticDiscovery_Stop(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{})
	if err := sd.Stop(); err != nil {
		t.Errorf("Stop() returned unexpected error: %v", err)
	}
}

// BenchmarkStaticDiscoveryDiscover measures the performance of static peer
// discovery with 5 peers. Each call returns a fresh slice copy.
func BenchmarkStaticDiscoveryDiscover(b *testing.B) {
	b.ReportAllocs()
	sd := NewStaticDiscovery(StaticConfig{
		Peers: []Peer{
			{NodeID: 1, Address: "10.0.0.1:5000"},
			{NodeID: 2, Address: "10.0.0.2:5000"},
			{NodeID: 3, Address: "10.0.0.3:5000"},
			{NodeID: 4, Address: "10.0.0.4:5000"},
			{NodeID: 5, Address: "10.0.0.5:5000"},
		},
	})
	for b.Loop() {
		_, _ = sd.Discover(context.Background())
	}
}

func TestStaticConfig_SharedSecret_DeepCopy(t *testing.T) {
	secret := []byte("my-cluster-secret")
	cfg := StaticConfig{
		Peers:        []Peer{{NodeID: 1, Address: "10.0.0.1:5000"}},
		SharedSecret: secret,
	}
	sd := NewStaticDiscovery(cfg)

	// Mutate the original secret.
	secret[0] = 'X'

	if sd.sharedSecret[0] == 'X' {
		t.Error("internal sharedSecret should not be affected by external mutation")
	}
	if sd.sharedSecret[0] != 'm' {
		t.Errorf("sharedSecret[0] = %q, want %q", sd.sharedSecret[0], byte('m'))
	}
}

func TestStaticConfig_SharedSecret_NilHandled(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{
		Peers:        []Peer{{NodeID: 1, Address: "10.0.0.1:5000"}},
		SharedSecret: nil,
	})

	if sd.sharedSecret != nil {
		t.Errorf("sharedSecret should be nil, got %v", sd.sharedSecret)
	}

	// Ensure Discover still works with nil secret.
	result, err := sd.Discover(context.Background())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 1 {
		t.Fatalf("expected 1 peer, got %d", len(result))
	}
}

func TestStaticConfig_SharedSecret_EmptySliceHandled(t *testing.T) {
	sd := NewStaticDiscovery(StaticConfig{
		Peers:        []Peer{{NodeID: 1, Address: "10.0.0.1:5000"}},
		SharedSecret: []byte{},
	})

	if sd.sharedSecret != nil {
		t.Errorf("sharedSecret should be nil for empty slice, got %v", sd.sharedSecret)
	}
}

func TestStaticConfig_SharedSecret_Preserved(t *testing.T) {
	secret := []byte("production-secret-key-256bit!!!!!")
	sd := NewStaticDiscovery(StaticConfig{
		Peers:        []Peer{{NodeID: 1, Address: "10.0.0.1:5000"}},
		SharedSecret: secret,
	})

	if string(sd.sharedSecret) != string(secret) {
		t.Errorf("sharedSecret = %q, want %q", sd.sharedSecret, secret)
	}
}
