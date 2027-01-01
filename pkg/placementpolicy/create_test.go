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
	"maps"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
)

// serviceOver is newTestService over kv, active once required returns nil.
func serviceOver(kv barrierinit.KV, required func() error, firstAdmin string) *Service {
	base := newTestService(firstAdmin)
	return NewService(NewBook(kv, required), base.anchors, base.algorithms, base.members, nil, nil, base.now)
}

// encoded is p as a client sends it.
func encoded(t *testing.T, p Policy) []byte {
	t.Helper()
	raw, err := p.Marshal()
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	return raw
}

// A create's claim records its policy, and its release takes the record back,
// so the tenant's id can be created again with another admin's policy.
func TestCheckCreatePolicy_ReleasedPolicyCanBeClaimedAgain(t *testing.T) {
	ctx := context.Background()
	kv := newMemKV()
	first, second := newKey(t), newKey(t)
	svc := serviceOver(kv, nil, thumbprint(t, first.Public()))
	claim, release, err := svc.CheckCreatePolicy(ctx, "acme", encoded(t, signed(t, first, unsigned(1))), first.Public())
	if err != nil {
		t.Fatalf("CheckCreatePolicy: %v", err)
	}
	if err := release(ctx); err != nil {
		t.Fatalf("release before the claim: %v", err)
	}
	if err := claim(ctx); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if _, found, err := svc.Get(ctx, "acme"); err != nil || !found {
		t.Fatalf("Get after the claim = found %v, %v; want the policy", found, err)
	}
	if err := release(ctx); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, found, err := svc.Get(ctx, "acme"); err != nil || found {
		t.Fatalf("Get after the release = found %v, %v; want none", found, err)
	}

	again := serviceOver(kv, nil, thumbprint(t, second.Public()))
	claim, _, err = again.CheckCreatePolicy(ctx, "acme", encoded(t, signed(t, second, unsigned(1, "node-b"))), second.Public())
	if err != nil {
		t.Fatalf("CheckCreatePolicy of the second create: %v", err)
	}
	if err := claim(ctx); err != nil {
		t.Fatalf("claim of the second create: %v", err)
	}
	if got, found, err := again.Get(ctx, "acme"); err != nil || !found || len(got.Nodes) != 1 {
		t.Fatalf("Get = %+v, %v, %v; want the second create's policy", got, found, err)
	}
}

// A release leaves a record that is not the policy its create claimed, and
// reports a store it cannot read or write.
func TestCheckCreatePolicy_ReleaseRefusals(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	kv := &faultKV{memKV: newMemKV()}
	svc := serviceOver(kv, nil, thumbprint(t, admin.Public()))
	raw := encoded(t, signed(t, admin, unsigned(1)))
	claim, release, err := svc.CheckCreatePolicy(ctx, "acme", raw, admin.Public())
	if err != nil {
		t.Fatalf("CheckCreatePolicy: %v", err)
	}

	kv.m[Prefix+"acme"] = encoded(t, signed(t, admin, unsigned(1, "node-b")))
	before := kv.snapshot()
	if err := release(ctx); err != nil {
		t.Fatalf("release over another policy: %v", err)
	}
	if !maps.EqualFunc(before, kv.snapshot(), bytes.Equal) {
		t.Fatal("release took back another create's policy")
	}

	delete(kv.m, Prefix+"acme")
	if err := claim(ctx); err != nil {
		t.Fatalf("claim: %v", err)
	}
	before = kv.snapshot()
	down := errors.New("store down")
	var store *StoreError
	kv.getErr = down
	if err := release(ctx); !errors.As(err, &store) || !errors.Is(err, down) {
		t.Fatalf("release on an unreadable store = %v, want *StoreError", err)
	}
	kv.getErr, kv.putErr = nil, down
	if err := release(ctx); !errors.As(err, &store) || !errors.Is(err, down) {
		t.Fatalf("release on an unwritable store = %v, want *StoreError", err)
	}
	if !maps.EqualFunc(before, kv.snapshot(), bytes.Equal) {
		t.Fatal("a failed release changed the record")
	}
}

// A create's policy is refused before anything is recorded: undecodable, for
// a later epoch, checked against a key that has no thumbprint, or submitted
// while policies are not active.
func TestCheckCreatePolicy_Refusals(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	kv := newMemKV()
	svc := serviceOver(kv, nil, thumbprint(t, admin.Public()))
	good := encoded(t, signed(t, admin, unsigned(1)))

	_, _, err := svc.CheckCreatePolicy(ctx, "acme", []byte("{"), admin.Public())
	requireReason(t, err, barrierinit.ReasonMalformed)

	var conflict *EpochConflictError
	_, _, err = svc.CheckCreatePolicy(ctx, "acme", encoded(t, signed(t, admin, unsigned(2))), admin.Public())
	if !errors.As(err, &conflict) || conflict.Epoch != 2 {
		t.Fatalf("CheckCreatePolicy(epoch 2) = %v, want *EpochConflictError", err)
	}

	_, _, err = svc.CheckCreatePolicy(ctx, "acme", good, struct{}{})
	requireReason(t, err, barrierinit.ReasonMalformedKey)

	inactive := &feature.NotActiveError{Feature: "serving-set-placement"}
	off := serviceOver(kv, func() error { return inactive }, thumbprint(t, admin.Public()))
	if _, _, err := off.CheckCreatePolicy(ctx, "acme", good, admin.Public()); !errors.Is(err, inactive) {
		t.Fatalf("CheckCreatePolicy while inactive = %v, want %v", err, inactive)
	}
	if _, err := off.Set(ctx, signed(t, admin, unsigned(1))); !errors.Is(err, inactive) {
		t.Fatalf("Set while inactive = %v, want %v", err, inactive)
	}
	if len(kv.snapshot()) != 0 {
		t.Fatal("a refused create recorded a policy")
	}
}

// Anchors that cannot be read refuse a policy and its read with their error:
// neither is judged without them.
func TestService_UnreadableAnchors(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	base := newTestService(thumbprint(t, admin.Public()))
	down := errors.New("anchors unavailable")
	svc := NewService(base.book, func(context.Context, string) (barrierinit.Anchors, error) {
		return barrierinit.Anchors{}, down
	}, base.algorithms, base.members, nil, nil, base.now)
	if _, err := svc.Set(ctx, signed(t, admin, unsigned(1))); !errors.Is(err, down) {
		t.Fatalf("Set = %v, want the anchors' error", err)
	}
	if _, _, err := svc.Get(ctx, "acme"); !errors.Is(err, down) {
		t.Fatalf("Get = %v, want the anchors' error", err)
	}
	if _, found, err := base.Get(ctx, "acme"); err != nil || found {
		t.Fatalf("Get after a refused Set = found %v, %v; want none", found, err)
	}
}

// A caller whose deadline passed gets its own context's error, not a refusal
// of its policy.
func TestService_CanceledCallerIsNotRefused(t *testing.T) {
	admin := newKey(t)
	svc := newTestService(thumbprint(t, admin.Public()))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := svc.Set(ctx, signed(t, admin, unsigned(1, "ghost"))); !errors.Is(err, context.Canceled) {
		t.Fatalf("Set = %v, want context.Canceled", err)
	}
}

// A claim that loses its race succeeds when the winner is the same policy
// and is refused when it is another.
func TestClaim_LostRace(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	p := signed(t, admin, unsigned(1))
	for name, tc := range map[string]struct {
		winner Policy
		won    bool
	}{
		"same policy":    {winner: p, won: true},
		"another policy": {winner: signed(t, admin, unsigned(1, "node-b"))},
	} {
		t.Run(name, func(t *testing.T) {
			winner := encoded(t, tc.winner)
			kv := &faultKV{memKV: newMemKV(), beforePut: func(m *memKV) { m.m[Prefix+"acme"] = winner }}
			err := NewBook(kv, nil).Claim(ctx, p, tr)
			var exists *PolicyExistsError
			if tc.won && err != nil || !tc.won && !errors.As(err, &exists) {
				t.Fatalf("Claim = %v; want success %v, else *PolicyExistsError", err, tc.won)
			}
			if !bytes.Equal(kv.m[Prefix+"acme"], winner) {
				t.Fatal("the losing claim changed the winner's record")
			}
		})
	}
}

// Each refusal's text names what the caller has to correct.
func TestRefusals_Text(t *testing.T) {
	cause := errors.New("source down")
	for _, tc := range []struct {
		err   error
		parts []string
	}{
		{&TooFewNodesError{Tenant: "acme", Epoch: 4, Admitted: 0, Needed: 1}, []string{"acme", "epoch 4", "admits 0", "needs 1"}},
		{&TenantMismatchError{Tenant: "acme", Policy: "globex"}, []string{"acme", "globex"}},
		{&NodeRefusedError{Tenant: "acme", Node: "node-a", Reason: ReasonSelectorMismatch, Detail: "zone", Err: cause},
			[]string{"acme", "node-a", string(ReasonSelectorMismatch), "(zone)", "source down"}},
	} {
		for _, part := range tc.parts {
			if msg := tc.err.Error(); !strings.Contains(msg, part) {
				t.Errorf("%T.Error() = %q, missing %q", tc.err, msg, part)
			}
		}
	}
}
