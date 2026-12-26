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

package replicaforward

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// bindingRefusal is node C's refusal of a database node A holds (OD-2): a
// local binding, with no shard and one replica, the owner.
func bindingRefusal() (*members, *placement.NotAReplicaError) {
	ms, _ := threeNodes()
	return ms, &placement.NotAReplicaError{
		TenantID: "acme", Database: "orders", NodeID: "c:1",
		Replicas: []placement.Replica{{NodeID: "a:1", RaftAddr: "a:1"}},
	}
}

// requireOwnerUnavailable fails unless err is the typed owner error naming A.
func requireOwnerUnavailable(t *testing.T, err error) {
	t.Helper()
	var owner *database.BindingOwnerUnavailableError
	if !errors.As(err, &owner) {
		t.Fatalf("Forward = %v; want *database.BindingOwnerUnavailableError", err)
	}
	if owner.Owner != "a:1" || owner.Name != "orders" || owner.TenantID != "acme" {
		t.Fatalf("owner error = %+v; want owner a:1 for acme/orders", owner)
	}
}

func TestForward_BindingReachesTheOwner(t *testing.T) {
	ms, refusal := bindingRefusal()
	l := NewLocator(ms, NewLeaderCache(), "c:1", nil)
	s := &sender{}
	served, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, s.send)
	if err != nil || served.RaftAddr != "a:1" {
		t.Fatalf("Forward = %+v, %v; want served by the owner", served, err)
	}
	if len(s.sent) != 1 || s.sent[0].RaftAddr != "a:1" || s.sent[0].Endpoint != "a:grpc" {
		t.Fatalf("sends = %+v; want one to the owner's gRPC endpoint", s.sent)
	}
}

func TestForward_BindingIsNeverCached(t *testing.T) {
	ms, refusal := bindingRefusal()
	cache := NewLeaderCache()
	l := NewLocator(ms, cache, "c:1", nil)
	s := &sender{}
	for range 2 {
		if _, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, s.send); err != nil {
			t.Fatalf("Forward: %v", err)
		}
	}
	if _, ok := cache.Get(0); ok {
		t.Fatal("a local binding was cached under shard 0")
	}
	if ms.count() != 2 {
		t.Fatalf("member reads = %d; want one per forward, no cache hit", ms.count())
	}
}

func TestForward_BindingOwnerUnreachableIsTyped(t *testing.T) {
	ms, refusal := bindingRefusal()
	l := NewLocator(ms, NewLeaderCache(), "c:1", nil)
	s := &sender{answers: map[string]Result{"a:1": {Outcome: Unreachable}}}
	_, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, s.send)
	requireOwnerUnavailable(t, err)
	var none *NoTargetServedError
	if !errors.As(err, &none) {
		t.Fatalf("Forward = %v; want the no-target failure wrapped", err)
	}
}

func TestForward_BindingOwnerSendErrorIsTyped(t *testing.T) {
	ms, refusal := bindingRefusal()
	l := NewLocator(ms, NewLeaderCache(), "c:1", nil)
	cause := errors.New("connection refused")
	s := &sender{errs: map[string]error{"a:1": cause}}
	_, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, s.send)
	requireOwnerUnavailable(t, err)
	if !errors.Is(err, cause) {
		t.Fatalf("Forward = %v; want the send failure wrapped", err)
	}
}

func TestForward_BindingOwnerNotAMemberIsTyped(t *testing.T) {
	ms, refusal := bindingRefusal()
	refusal.Replicas = []placement.Replica{{NodeID: "gone:1", RaftAddr: "gone:1"}}
	l := NewLocator(ms, NewLeaderCache(), "c:1", nil)
	s := &sender{}
	_, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, s.send)
	var owner *database.BindingOwnerUnavailableError
	if !errors.As(err, &owner) || owner.Owner != "gone:1" || len(s.sent) != 0 {
		t.Fatalf("Forward = %v after sends %+v; want the owner error naming gone:1, nothing sent", err, s.sent)
	}
}

func TestForward_BindingMemberReadFailureIsTyped(t *testing.T) {
	ms, refusal := bindingRefusal()
	ms.err = errors.New("members unavailable")
	l := NewLocator(ms, NewLeaderCache(), "c:1", nil)
	_, err := l.Forward(context.Background(), refusal, cluster.APIProtocolGRPC, (&sender{}).send)
	requireOwnerUnavailable(t, err)
}
