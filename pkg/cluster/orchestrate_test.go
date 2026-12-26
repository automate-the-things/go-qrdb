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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/config"
)

func TestBootstrapShard_StaticSuccess(t *testing.T) {
	node := &mockRaftNode{}
	opts := Options{
		Method:      "static",
		NodeID:      1,
		RaftAddress: "10.0.0.1:5000",
		MinPeers:    3,
		Peers: []string{
			"1=10.0.0.1:5000",
			"2=10.0.0.2:5000",
			"3=10.0.0.3:5000",
		},
	}

	if err := BootstrapShard(context.Background(), node, opts, 100, nil, config.Config{}); err != nil {
		t.Fatalf("BootstrapShard() error = %v, want nil", err)
	}
	if !node.startCalled {
		t.Fatal("StartShard was not called")
	}
	if len(node.members) != 3 {
		t.Fatalf("len(members) = %d, want 3", len(node.members))
	}
}

func TestBootstrapShard_UnknownMethod(t *testing.T) {
	node := &mockRaftNode{}
	err := BootstrapShard(context.Background(), node, Options{Method: "consul"}, 100, nil, config.Config{})
	var ude *UnknownDiscoveryError
	if !errors.As(err, &ude) {
		t.Fatalf("BootstrapShard() error = %T (%v), want *UnknownDiscoveryError", err, err)
	}
	if node.startCalled {
		t.Fatal("StartShard should not be called when discovery cannot be built")
	}
}

func TestBootstrapShard_InsufficientQuorum(t *testing.T) {
	node := &mockRaftNode{}
	opts := Options{
		Method:      "static",
		NodeID:      1,
		RaftAddress: "10.0.0.1:5000",
		MinPeers:    5, // quorum 3, only 1 peer (self) -> fails
		Peers:       []string{"1=10.0.0.1:5000"},
	}
	err := BootstrapShard(context.Background(), node, opts, 100, nil, config.Config{})
	var qe *QuorumError
	if !errors.As(err, &qe) {
		t.Fatalf("BootstrapShard() error = %T (%v), want *QuorumError", err, err)
	}
	if node.startCalled {
		t.Fatal("StartShard should not be called without quorum")
	}
}
