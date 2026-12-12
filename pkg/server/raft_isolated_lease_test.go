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
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// TestRaftE2E_LeasedPutOnADedicatedShard: a database of an IsolationRaft
// tenant, resolved through the same registry every transport uses, attaches
// a lease its own lease service granted to a put, and the lease's revoke
// deletes the key. Before the fix the namespaced MVCC view over the
// dedicated shard carried no lease ownership and refused every leased put
// as "lease not found". A lease the shard never granted is still refused,
// by the shard's apply path.
func TestRaftE2E_LeasedPutOnADedicatedShard(t *testing.T) {
	stack := newRaftE2EStack(t)
	ctx := context.Background()
	stack.createRaftTenantDB(t, "acme", "orders")

	leases, err := stack.resolver.LeaseService("acme", "orders")
	if err != nil {
		t.Fatalf("LeaseService: %v", err)
	}
	mvcc, err := stack.resolver.MVCCService("acme", "orders")
	if err != nil {
		t.Fatalf("MVCCService: %v", err)
	}

	granted, err := leases.Grant(ctx, 60)
	if err != nil {
		t.Fatalf("Grant: %v", err)
	}
	put, err := mvcc.PutWithLease(ctx, "leased", []byte("v"), granted.ID)
	if err != nil {
		t.Fatalf("PutWithLease(lease %d): %v", granted.ID, err)
	}
	if put.LeaseID != granted.ID {
		t.Fatalf("put lease = %d, want %d", put.LeaseID, granted.ID)
	}
	got, err := mvcc.Get(ctx, "leased")
	if err != nil || string(got) != "v" {
		t.Fatalf("Get = %q, %v; want v", got, err)
	}

	// A lease the shard does not hold is refused where the put applies.
	var notFound *service.LeaseNotFoundError
	if _, err := mvcc.PutWithLease(ctx, "orphan", []byte("v"), granted.ID+1000); !errors.As(err, &notFound) {
		t.Fatalf("PutWithLease(unknown lease) = %T %v, want *service.LeaseNotFoundError", err, err)
	}

	// The revoke deletes the leased key.
	if err := leases.Revoke(ctx, granted.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	var keyGone *service.KeyNotFoundError
	if _, err := mvcc.Get(ctx, "leased"); !errors.As(err, &keyGone) {
		t.Fatalf("Get after revoke = %T %v, want *service.KeyNotFoundError", err, err)
	}
}
