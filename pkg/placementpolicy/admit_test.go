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
)

// policyMap is a PolicySource over fixed policies.
type policyMap struct {
	policies map[string]Policy
	err      error
}

func (m policyMap) Current(_ context.Context, tenant string) (Policy, bool, error) {
	if m.err != nil {
		return Policy{}, false, m.err
	}
	p, ok := m.policies[tenant]
	return p, ok, nil
}

// attributeMap is a NodeAttributeSource over fixed attested attributes.
type attributeMap struct {
	attrs map[string]map[string]string
	err   error
	asked []string
}

func (a *attributeMap) NodeAttributes(_ context.Context, identity string) (map[string]string, error) {
	a.asked = append(a.asked, identity)
	if a.err != nil {
		return nil, a.err
	}
	return a.attrs[identity], nil
}

// admitSet is a NodeAdmission admitting the listed identities.
type admitSet struct {
	admitted map[string]bool
	err      error
	asked    int
}

func (a *admitSet) AdmitNode(_ context.Context, _, identity string) error {
	a.asked++
	if a.err != nil {
		return a.err
	}
	if !a.admitted[identity] {
		return errors.New("no fresh attestation")
	}
	return nil
}

func acmePolicy(p Policy) policyMap {
	p.Tenant = "acme"
	p.Epoch = 1
	return policyMap{policies: map[string]Policy{"acme": p}}
}

// wantRefused fails unless err is a *NodeRefusedError for tenant acme and
// node with reason.
func wantRefused(t *testing.T, err error, node string, reason RefusalReason) *NodeRefusedError {
	t.Helper()
	var refused *NodeRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("Admit = %v, want *NodeRefusedError", err)
	}
	if !errors.Is(err, ErrNodeRefused) {
		t.Fatalf("Admit = %v does not match ErrNodeRefused", err)
	}
	if refused.Tenant != "acme" || refused.Node != node || refused.Reason != reason {
		t.Fatalf("Admit refused tenant %q node %q for %q, want acme, %q, %q", refused.Tenant, refused.Node, refused.Reason, node, reason)
	}
	return refused
}

func TestAdmit_NamedSet(t *testing.T) {
	ctx := context.Background()
	e := NewEvaluator(acmePolicy(Policy{Nodes: []string{"spki:a", "spki:b"}}), nil, nil)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:a", Address: "10.0.0.1:7000"}); err != nil {
		t.Fatalf("Admit(named member) = %v", err)
	}
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z", Address: "10.0.0.9:7000"}), "spki:z", ReasonNotInSet)

	// The set names identities: a listed string given as the address admits nothing.
	wantRefused(t, e.Admit(ctx, "acme", Member{Address: "spki:a"}), "spki:a", ReasonNoIdentity)

	// A tenant with no policy keeps today's placement.
	if err := e.Admit(ctx, "globex", Member{Identity: "spki:z"}); err != nil {
		t.Fatalf("Admit(tenant with no policy) = %v", err)
	}
}


// TestAdmit_NoIdentityNeededWithoutPolicyOrAdmission pins that a member with
// no committed identity -- a transport-less host -- keeps today's placement
// for a tenant with no policy when no NodeAdmission is set, and is refused
// only where a policy or the seam needs its identity (#2622).
func TestAdmit_NoIdentityNeededWithoutPolicyOrAdmission(t *testing.T) {
	ctx := context.Background()
	anonymous := Member{Address: "10.0.0.1:7000"}

	e := NewEvaluator(policyMap{}, nil, nil)
	if err := e.Admit(ctx, "acme", anonymous); err != nil {
		t.Fatalf("Admit(no policy, no admission, no identity) = %v", err)
	}

	withPolicy := NewEvaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}}), nil, nil)
	wantRefused(t, withPolicy.Admit(ctx, "acme", anonymous), "10.0.0.1:7000", ReasonNoIdentity)

	admission := &admitSet{admitted: map[string]bool{"spki:a": true}}
	withAdmission := NewEvaluator(policyMap{}, nil, admission)
	wantRefused(t, withAdmission.Admit(ctx, "acme", anonymous), "10.0.0.1:7000", ReasonNoIdentity)
	if admission.asked != 0 {
		t.Fatalf("NodeAdmission asked %d times for a member with no identity", admission.asked)
	}
}


// TestAdmit_NoPolicySourceRefuses pins that an Evaluator with no PolicySource
// refuses every node rather than treating every tenant as having no policy,
// which would bypass a stored policy that excludes the node (#2622).
func TestAdmit_NoPolicySourceRefuses(t *testing.T) {
	ctx := context.Background()
	for _, e := range []*Evaluator{
		NewEvaluator(nil, nil, nil),
		NewEvaluator(nil, &attributeMap{}, &admitSet{admitted: map[string]bool{"spki:a": true}}),
	} {
		r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnreadable)
		if !errors.Is(r, ErrNoPolicySource) {
			t.Fatalf("refusal %v does not carry ErrNoPolicySource", r)
		}
		wantRefused(t, e.Admit(ctx, "acme", Member{Address: "10.0.0.1:7000"}), "10.0.0.1:7000", ReasonPolicyUnreadable)
	}
}

func TestAdmit_Selector(t *testing.T) {
	ctx := context.Background()
	attrs := &attributeMap{attrs: map[string]map[string]string{
		"spki:eu":  {"region": "eu", "tier": "gold"},
		"spki:us":  {"region": "us", "tier": "gold"},
		"spki:eu2": {"region": "eu"},
	}}
	e := NewEvaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu", "tier": "gold"}}), attrs, nil)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:eu"}); err != nil {
		t.Fatalf("Admit(matching node) = %v", err)
	}
	if r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:us"}), "spki:us", ReasonSelectorMismatch); r.Detail != "region" {
		t.Fatalf("selector refusal names %q, want region", r.Detail)
	}
	if r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:eu2"}), "spki:eu2", ReasonSelectorMismatch); r.Detail != "tier" {
		t.Fatalf("selector refusal names %q, want tier", r.Detail)
	}
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:unknown"}), "spki:unknown", ReasonSelectorMismatch)
}

func TestAdmit_SpreadKeys(t *testing.T) {
	ctx := context.Background()
	attrs := &attributeMap{attrs: map[string]map[string]string{
		"spki:z1":     {"region": "eu", "zone": "eu-1", "rack": "r1"},
		"spki:nozone": {"region": "eu", "rack": "r2"},
		"spki:blank":  {"region": "eu", "zone": "", "rack": "r3"},
	}}
	e := NewEvaluator(acmePolicy(Policy{
		Selector: map[string]string{"region": "eu"},
		Spread:   []string{"zone", "rack"},
	}), attrs, nil)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:z1"}); err != nil {
		t.Fatalf("Admit(node in a spread domain) = %v", err)
	}
	for _, node := range []string{"spki:nozone", "spki:blank"} {
		if r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: node}), node, ReasonSpreadKeyMissing); r.Detail != "zone" {
			t.Fatalf("spread refusal of %s names %q, want zone", node, r.Detail)
		}
	}
}

func TestAdmit_MissingSeamRefuses(t *testing.T) {
	ctx := context.Background()
	member := Member{Identity: "spki:a"}

	selector := NewEvaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), nil, &admitSet{admitted: map[string]bool{"spki:a": true}})
	wantRefused(t, selector.Admit(ctx, "acme", member), "spki:a", ReasonNoAttributeSource)

	attested := NewEvaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}, RequireAttestation: true}), nil, nil)
	wantRefused(t, attested.Admit(ctx, "acme", member), "spki:a", ReasonNoAdmission)

	// Neither seam is needed by a named set without attestation.
	plain := NewEvaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}}), nil, nil)
	if err := plain.Admit(ctx, "acme", member); err != nil {
		t.Fatalf("Admit(named set, no seams) = %v", err)
	}
}

func TestAdmit_SeamErrorRefuses(t *testing.T) {
	ctx := context.Background()
	member := Member{Identity: "spki:a"}
	outage := errors.New("attestation service unavailable")

	attrs := &attributeMap{err: outage}
	e := NewEvaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), attrs, nil)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAttributeSourceFailed); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the source's error", r)
	}

	admission := &admitSet{err: outage}
	e = NewEvaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}, RequireAttestation: true}), nil, admission)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAdmissionRefused); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the admission's error", r)
	}

	// With the seam set, it answers for a tenant with no policy too.
	e = NewEvaluator(policyMap{}, nil, admission)
	wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAdmissionRefused)
	e = NewEvaluator(policyMap{}, nil, &admitSet{admitted: map[string]bool{"spki:a": true}})
	if err := e.Admit(ctx, "acme", member); err != nil {
		t.Fatalf("Admit(no policy, admitted node) = %v", err)
	}

	// A policy that cannot be read refuses.
	unreadable := errors.New("system shard unavailable")
	e = NewEvaluator(policyMap{err: unreadable}, nil, nil)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonPolicyUnreadable); !errors.Is(r, unreadable) {
		t.Fatalf("refusal %v does not carry the store's error", r)
	}
}

func TestAdmit_NodeReportedAttributeIgnored(t *testing.T) {
	ctx := context.Background()
	attrs := &attributeMap{attrs: map[string]map[string]string{"spki:a": {"region": "us"}}}
	e := NewEvaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), attrs, nil)

	// The node says it is in eu; its attested attributes say us.
	claim := Member{Identity: "spki:a", Reported: map[string]string{"region": "eu"}}
	wantRefused(t, e.Admit(ctx, "acme", claim), "spki:a", ReasonSelectorMismatch)

	// A node with no attested attributes is not admitted by what it reports.
	claim = Member{Identity: "spki:b", Reported: map[string]string{"region": "eu"}}
	wantRefused(t, e.Admit(ctx, "acme", claim), "spki:b", ReasonSelectorMismatch)

	if len(attrs.asked) != 2 || attrs.asked[0] != "spki:a" || attrs.asked[1] != "spki:b" {
		t.Fatalf("source asked for %v, want the member identities", attrs.asked)
	}
}
