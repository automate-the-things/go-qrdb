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
	"bytes"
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
	if _, err := svc.Set(ctx, p); err != nil {
		t.Fatalf("Set: %v", err)
	}
	got, found, err := svc.Get(ctx, "acme")
	if err != nil || !found || got.Epoch != 1 || len(got.Nodes) != 3 {
		t.Fatalf("Get = %+v, %v, %v; want epoch 1", got, found, err)
	}
	if _, err := svc.Set(ctx, p); err != nil {
		t.Fatalf("retried Set: %v", err)
	}
}


// TestService_SetReturnsStoredRecord retries a recorded policy signed again,
// later: Set answers with the record stored, its own signature and issue
// time, which is what Get returns -- not the retry it was sent.
func TestService_SetReturnsStoredRecord(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	svc := newTestService(thumbprint(t, admin.Public()))
	first := signed(t, admin, unsigned(1))
	if got, err := svc.Set(ctx, first); err != nil || !bytes.Equal(got.Signature, first.Signature) {
		t.Fatalf("Set = %v; want the policy stored", err)
	}
	again := unsigned(1)
	again.IssuedAt = testNow.Add(-time.Minute).Unix()
	again = signed(t, admin, again)
	got, err := svc.Set(ctx, again)
	if err != nil {
		t.Fatalf("retried Set: %v", err)
	}
	if !bytes.Equal(got.Signature, first.Signature) || got.IssuedAt != first.IssuedAt {
		t.Fatalf("retried Set answered issued %d sig %x; want the stored record, issued %d sig %x",
			got.IssuedAt, got.Signature, first.IssuedAt, first.Signature)
	}
	current, _, err := svc.Get(ctx, "acme")
	if err != nil || !bytes.Equal(current.Signature, got.Signature) {
		t.Fatalf("Get = %v; want the record Set answered with", err)
	}

}

// TestService_RetryNeedsNoAdmission retries a recorded policy once the
// cluster can no longer admit it: its members cannot be read, then none of
// the nodes it names is a member. The write committed before; the retry is
// acknowledged, as Get still returns the policy.
func TestService_RetryNeedsNoAdmission(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	anchor := thumbprint(t, admin.Public())
	var membersErr error
	members := []string{"node-a"}
	svc := NewService(NewBook(newMemKV(), nil), newTestService(anchor).anchors, DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return members, membersErr }, func() time.Time { return testNow })
	p := signed(t, admin, unsigned(1, "node-a"))
	if _, err := svc.Set(ctx, p); err != nil {
		t.Fatalf("Set: %v", err)
	}
	membersErr = errors.New("membership unavailable")
	if _, err := svc.Set(ctx, p); err != nil {
		t.Fatalf("retry with unreadable members: %v", err)
	}
	membersErr, members = nil, []string{"node-b"}
	if _, err := svc.Set(ctx, p); err != nil {
		t.Fatalf("retry after the named member left: %v", err)
	}
	// The same policy as a new write, on a book without it, is still counted.
	fresh := NewService(NewBook(newMemKV(), nil), svc.anchors, DefaultAlgorithms(), svc.members, svc.now)
	var few *TooFewNodesError
	if _, err := fresh.Set(ctx, p); !errors.As(err, &few) {
		t.Fatalf("a new write naming no member = %v; want *TooFewNodesError", err)
	}
}

func TestService_SetRefusals(t *testing.T) {
	ctx := context.Background()
	admin, eve := newKey(t), newKey(t)
	svc := newTestService(thumbprint(t, admin.Public()))

	_, err := svc.Set(ctx, signed(t, eve, unsigned(1)))
	requireReason(t, err, barrierinit.ReasonWrongSigner)

	_, err = svc.Set(ctx, signed(t, admin, unsigned(1, "ghost-a", "ghost-b")))
	var few *TooFewNodesError
	if !errors.As(err, &few) || few.Admitted != 0 || few.Needed != MinNodes {
		t.Fatalf("Set of unknown nodes = %v; want *TooFewNodesError admitting 0", err)
	}
	if _, found, _ := svc.Get(ctx, "acme"); found {
		t.Fatal("a refused policy was recorded")
	}

	if _, err := svc.Set(ctx, signed(t, admin, unsigned(1))); err != nil {
		t.Fatalf("Set: %v", err)
	}
	_, err = svc.Set(ctx, signed(t, admin, unsigned(1, "node-a")))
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
	if _, err := svc.Set(ctx, signed(t, admin, unsigned(1, "ghost-a", "node-b"))); err != nil {
		t.Fatalf("Set naming one member: %v", err)
	}

	empty := NewService(NewBook(newMemKV(), nil), newTestService(anchor).anchors, DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return nil, nil }, func() time.Time { return testNow })
	var few *TooFewNodesError
	if _, err := empty.Set(ctx, signed(t, admin, unsigned(1, "node-a"))); !errors.As(err, &few) || few.Admitted != 0 {
		t.Fatalf("Set on a cluster with no member identities = %v; want *TooFewNodesError", err)
	}

	unreadable := errors.New("membership unavailable")
	broken := NewService(NewBook(newMemKV(), nil), newTestService(anchor).anchors, DefaultAlgorithms(),
		func(context.Context) ([]string, error) { return nil, unreadable }, func() time.Time { return testNow })
	if _, err := broken.Set(ctx, signed(t, admin, unsigned(1, "node-a"))); !errors.Is(err, unreadable) {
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
