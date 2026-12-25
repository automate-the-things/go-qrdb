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

package placementpolicy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// newTestService is a Service over a fresh book whose tenant acme's anchor
// is firstAdmin and whose cluster is node-a, node-b and node-c.
func newTestService(firstAdmin string) *Service {
	anchors := func(context.Context, string) (barrierinit.Anchors, error) {
		return trust(firstAdmin, nil, nil).Anchors, nil
	}
	members := func(context.Context) ([]string, error) {
		return []string{"node-a", "node-b", "node-c"}, nil
	}
	return NewService(NewBook(newMemKV(), nil), anchors, DefaultAlgorithms(), members, func() time.Time { return testNow })
}

func TestService_SetGet(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	svc := newTestService(thumbprint(t, admin.Public()))
	if _, found, err := svc.Get(ctx, "acme"); err != nil || found {
		t.Fatalf("Get before Set = found %v, %v; want none", found, err)
	}
	p := signed(t, admin, unsigned(1))
	if err := svc.Set(ctx, p); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, found, err := svc.Get(ctx, "acme")
	if err != nil || !found || got.Epoch != 1 || len(got.Nodes) != 3 {
		t.Fatalf("Get = %+v, %v, %v; want epoch 1", got, found, err)
	}
	if err := svc.Set(ctx, p); err != nil {
		t.Fatalf("retried Set: %v", err)
	}
}

func TestService_SetRefusals(t *testing.T) {
	ctx := context.Background()
	admin, eve := newKey(t), newKey(t)
	svc := newTestService(thumbprint(t, admin.Public()))

	err := svc.Set(ctx, signed(t, eve, unsigned(1)))
	requireReason(t, err, barrierinit.ReasonWrongSigner)

	err = svc.Set(ctx, signed(t, admin, unsigned(1, "ghost-a", "ghost-b")))
	var few *TooFewNodesError
	if !errors.As(err, &few) || few.Admitted != 0 || few.Needed != MinNodes {
		t.Fatalf("Set of unknown nodes = %v; want *TooFewNodesError admitting 0", err)
	}
	if _, found, _ := svc.Get(ctx, "acme"); found {
		t.Fatal("a refused policy was recorded")
	}

	if err := svc.Set(ctx, signed(t, admin, unsigned(1))); err != nil {
		t.Fatalf("Set: %v", err)
	}
	err = svc.Set(ctx, signed(t, admin, unsigned(1, "node-a")))
	var conflict *EpochConflictError
	if !errors.As(err, &conflict) || conflict.Epoch != 1 || conflict.Current != 1 {
		t.Fatalf("Set of a recorded epoch = %v; want *EpochConflictError at 1", err)
	}
}

// TestService_TooFewNodes counts a named set against the cluster's member
// identities: one named member admits it, none refuses it, and members that
// cannot be read refuse it rather than admit it.
func TestService_TooFewNodes(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	anchor := thumbprint(t, admin.Public())

	svc := newTestService(anchor)
	if err := svc.Set(ctx, signed(t, admin, unsigned(1, "ghost-a", "node-b"))); err != nil {
		t.Fatalf("Set naming one member: %v", err)
	}

	empty := NewService(NewBook(newMemKV(), nil), newTestService(anchor).anchors, DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return nil, nil }, func() time.Time { return testNow })
	var few *TooFewNodesError
	if err := empty.Set(ctx, signed(t, admin, unsigned(1, "node-a"))); !errors.As(err, &few) || few.Admitted != 0 {
		t.Fatalf("Set on a cluster with no member identities = %v; want *TooFewNodesError", err)
	}

	unreadable := errors.New("membership unavailable")
	broken := NewService(NewBook(newMemKV(), nil), newTestService(anchor).anchors, DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return nil, unreadable }, func() time.Time { return testNow })
	if err := broken.Set(ctx, signed(t, admin, unsigned(1, "node-a"))); !errors.Is(err, unreadable) {
		t.Fatalf("Set with unreadable members = %v; want the read error", err)
	}
	if _, found, _ := broken.Get(ctx, "acme"); found {
		t.Fatal("a policy was recorded without counting its nodes")
	}
}

func TestService_CheckCreate(t *testing.T) {
	ctx := context.Background()
	admin, eve := newKey(t), newKey(t)
	// The anchors pin the first admin, as the tenant's create does; Get
	// verifies the claimed policy against them.
	svc := newTestService(thumbprint(t, admin.Public()))

	raw, err := signed(t, admin, unsigned(1)).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := svc.CheckCreate(ctx, "acme", raw, eve.Public()); err == nil {
		t.Fatal("CheckCreate accepted a policy another key signed")
	} else {
		requireReason(t, err, barrierinit.ReasonWrongSigner)
	}
	var mismatch *TenantMismatchError
	if _, err := svc.CheckCreate(ctx, "other", raw, admin.Public()); !errors.As(err, &mismatch) {
		t.Fatalf("CheckCreate for another tenant = %v; want *TenantMismatchError", err)
	}
	created, err := svc.CheckCreate(ctx, "acme", raw, admin.Public())
	if err != nil {
		t.Fatalf("CheckCreate: %v", err)
	}
	if _, found, _ := svc.Get(ctx, "acme"); found {
		t.Fatal("CheckCreate recorded the policy")
	}
	if err := svc.Claim(ctx, created); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, found, _ := svc.Get(ctx, "acme"); !found {
		t.Fatal("Claim recorded nothing")
	}
}
