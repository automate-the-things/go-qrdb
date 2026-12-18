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
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// policyMap is a PolicySource over fixed policies and, for them, the
// TrustSource they verify against.
type policyMap struct {
	policies map[string]Policy
	err      error
	trust    Trust
	trustErr error
}

func (m policyMap) PolicyTrust(_ context.Context, _ string) (Trust, error) {
	return m.trust, m.trustErr
}

// evaluator is NewEvaluator over src as both the policy and the trust source.
func evaluator(src policyMap, attributes NodeAttributeSource, admission NodeAdmission) *Evaluator {
	return NewEvaluator(src, src, attributes, admission)
}

// acmeAdmin is tenant acme's pending first admin, the signer of every epoch-1
// policy acmePolicy returns.
var acmeAdmin = sync.OnceValue(func() *ecdsa.PrivateKey {
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		panic(err)
	}
	return k
})

func (m policyMap) Current(_ context.Context, tenant string, _ Trust) (Policy, bool, error) {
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

// acmePolicy returns p as tenant acme's epoch-1 policy, signed by acmeAdmin,
// and the trust it verifies against.
func acmePolicy(p Policy) policyMap {
	p.Tenant = "acme"
	p.Epoch = 1
	p.IssuedAt = testNow.Unix()
	signed, err := Sign(acmeAdmin(), p)
	if err != nil {
		panic(err)
	}
	return policyMap{policies: map[string]Policy{"acme": signed}, trust: acmeTrust()}
}

// acmeTrust is tenant acme's anchors: acmeAdmin as the first admin.
func acmeTrust() Trust {
	tp, err := user.PublicKeySPKIThumbprint(acmeAdmin().Public())
	if err != nil {
		panic(err)
	}
	return trust(tp, nil, nil)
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
	e := evaluator(acmePolicy(Policy{Nodes: []string{"spki:a", "spki:b"}}), nil, nil)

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

	e := evaluator(policyMap{}, nil, nil)
	if err := e.Admit(ctx, "acme", anonymous); err != nil {
		t.Fatalf("Admit(no policy, no admission, no identity) = %v", err)
	}

	withPolicy := evaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}}), nil, nil)
	wantRefused(t, withPolicy.Admit(ctx, "acme", anonymous), "10.0.0.1:7000", ReasonNoIdentity)

	admission := &admitSet{admitted: map[string]bool{"spki:a": true}}
	withAdmission := evaluator(policyMap{}, nil, admission)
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
		NewEvaluator(nil, policyMap{}, nil, nil),
		NewEvaluator(nil, policyMap{}, &attributeMap{}, &admitSet{admitted: map[string]bool{"spki:a": true}}),
	} {
		r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnreadable)
		if !errors.Is(r, ErrNoPolicySource) {
			t.Fatalf("refusal %v does not carry ErrNoPolicySource", r)
		}
		wantRefused(t, e.Admit(ctx, "acme", Member{Address: "10.0.0.1:7000"}), "10.0.0.1:7000", ReasonPolicyUnreadable)
	}
}

// TestAdmit_StoredPolicyVerified pins that the evaluator uses a stored policy
// only once it verifies against the tenant's trust: a corrupted or
// overwritten record -- tampered after signing, signed by another key, with
// an algorithm the cluster does not allow, or another tenant's -- refuses
// every node instead of altering the serving set or dropping the attestation
// requirement (#2622).
func TestAdmit_StoredPolicyVerified(t *testing.T) {
	ctx := context.Background()
	member := Member{Identity: "spki:z"}
	good := acmePolicy(Policy{Nodes: []string{"spki:a"}, RequireAttestation: true})
	stored := func(mutate func(*Policy)) policyMap {
		p := good.policies["acme"]
		p.Nodes = slices.Clone(p.Nodes)
		mutate(&p)
		return policyMap{policies: map[string]Policy{"acme": p}, trust: good.trust}
	}
	admitAll := &admitSet{admitted: map[string]bool{"spki:a": true, "spki:z": true}}

	cases := map[string]struct {
		src    policyMap
		reason barrierinit.Reason
	}{
		"node added after signing": {stored(func(p *Policy) { p.Nodes = append(p.Nodes, "spki:z") }), barrierinit.ReasonBadSignature},
		"attestation dropped":      {stored(func(p *Policy) { p.Nodes, p.RequireAttestation = []string{"spki:z"}, false }), barrierinit.ReasonBadSignature},
		"another tenant's record":  {stored(func(p *Policy) { p.Tenant = "globex" }), barrierinit.ReasonMalformed},
		"algorithm the cluster disallows": {func() policyMap {
			m := stored(func(*Policy) {})
			m.trust.Algorithms = []Algorithm{AlgorithmEd25519}
			return m
		}(), ReasonAlgorithmRefused},
	}
	other, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := Sign(other, Policy{Tenant: "acme", Epoch: 1, IssuedAt: testNow.Unix(), Nodes: []string{"spki:z"}})
	if err != nil {
		t.Fatal(err)
	}
	cases["signed by another key"] = struct {
		src    policyMap
		reason barrierinit.Reason
	}{policyMap{policies: map[string]Policy{"acme": foreign}, trust: good.trust}, barrierinit.ReasonWrongSigner}

	for name, c := range cases {
		r := wantRefused(t, evaluator(c.src, nil, admitAll).Admit(ctx, "acme", member), "spki:z", ReasonPolicyUnverified)
		var pe *PolicyError
		if !errors.As(r, &pe) || pe.Reason != c.reason {
			t.Fatalf("%s: refusal %v, want policy reason %q", name, r, c.reason)
		}
	}

	// The trust cannot be resolved, or no trust source is set.
	outage := errors.New("tenant record unavailable")
	broken := good
	broken.trustErr = outage
	if r := wantRefused(t, evaluator(broken, nil, admitAll).Admit(ctx, "acme", member), "spki:z", ReasonPolicyUnverified); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the trust error", r)
	}
	if r := wantRefused(t, NewEvaluator(good, nil, nil, admitAll).Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnverified); !errors.Is(r, ErrNoTrustSource) {
		t.Fatalf("refusal %v does not carry ErrNoTrustSource", r)
	}
	// A tenant with no stored policy needs no trust.
	if err := NewEvaluator(policyMap{}, nil, nil, nil).Admit(ctx, "acme", member); err != nil {
		t.Fatalf("Admit(no policy, no trust source) = %v", err)
	}
	// The untouched record admits its node.
	if err := evaluator(good, nil, admitAll).Admit(ctx, "acme", Member{Identity: "spki:a"}); err != nil {
		t.Fatalf("Admit(verified policy) = %v", err)
	}
}

// TestAdmit_OverTheBook pins that the Book is the evaluator's PolicySource: a
// signed policy it holds admits its listed node and refuses another, a record
// tampered with in the store refuses every node, and a tenant with no record
// keeps today's placement even while its trust cannot be resolved (#2619
// review).
func TestAdmit_OverTheBook(t *testing.T) {
	ctx := context.Background()
	admin := newKey(t)
	tr := trust(thumbprint(t, admin.Public()), nil, nil)
	kv := newMemKV()
	book := NewBook(kv, nil)
	if err := book.Claim(ctx, signed(t, admin, unsigned(1, "spki:a")), tr); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	trusted := policyMap{trust: tr}
	e := NewEvaluator(book, trusted, nil, nil)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:a"}); err != nil {
		t.Fatalf("Admit(listed node) = %v", err)
	}
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z"}), "spki:z", ReasonNotInSet)

	// The trust cannot be resolved: the stored policy is refused, never
	// skipped, and a tenant with no record keeps today's placement.
	outage := errors.New("tenant record unavailable")
	broken := NewEvaluator(book, policyMap{trustErr: outage}, nil, nil)
	if r := wantRefused(t, broken.Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnverified); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the trust error", r)
	}
	if r := wantRefused(t, NewEvaluator(book, nil, nil, nil).Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnverified); !errors.Is(r, ErrNoTrustSource) {
		t.Fatalf("refusal %v does not carry ErrNoTrustSource", r)
	}
	if err := broken.Admit(ctx, "globex", Member{Identity: "spki:z"}); err != nil {
		t.Fatalf("Admit(tenant with no record, trust unresolved) = %v", err)
	}

	// The stored record is widened to the unlisted node (unverified), then
	// overwritten with bytes that are no policy (unreadable): neither admits
	// it.
	p, _, err := book.Current(ctx, "acme", tr)
	if err != nil {
		t.Fatalf("Current: %v", err)
	}
	p.Nodes = append(p.Nodes, "spki:z")
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	for name, c := range map[string]struct {
		record []byte
		reason RefusalReason
	}{
		"node added after signing": {raw, ReasonPolicyUnverified},
		"not a policy":             {[]byte("{"), ReasonPolicyUnreadable},
	} {
		kv.m[Prefix+"acme"] = c.record
		r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z"}), "spki:z", c.reason)
		var corrupt *CorruptRecordError
		if !errors.As(r, &corrupt) {
			t.Fatalf("%s: refusal %v does not carry the *CorruptRecordError", name, r)
		}
		wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", c.reason)
	}
}

// TestAdmit_BookPolicies pins that the replicated Book feeds the evaluator
// through Book.Policies: a policy claimed in the book decides admission, a
// record changed in the store after it was claimed refuses every node as
// unverified, and a record that cannot be read refuses with the book's typed
// error (#2688).
func TestAdmit_BookPolicies(t *testing.T) {
	ctx := context.Background()
	trustSrc := policyMap{trust: acmeTrust()}
	claimed := acmePolicy(Policy{Nodes: []string{"spki:a"}}).policies["acme"]
	kv := newMemKV()
	book := NewBook(kv, nil)
	if err := book.Claim(ctx, claimed, acmeTrust()); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	e := NewEvaluator(book.Policies(), trustSrc, nil, nil)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:a"}); err != nil {
		t.Fatalf("Admit(node in the stored set) = %v", err)
	}
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z"}), "spki:z", ReasonNotInSet)
	if err := e.Admit(ctx, "globex", Member{Identity: "spki:z"}); err != nil {
		t.Fatalf("Admit(tenant with no stored policy) = %v", err)
	}

	// The record is widened in the store after it was claimed.
	tampered := claimed
	tampered.Nodes = []string{"spki:a", "spki:z"}
	raw, err := json.Marshal(tampered)
	if err != nil {
		t.Fatal(err)
	}
	kv.m[Prefix+"acme"] = raw
	r := wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z"}), "spki:z", ReasonPolicyUnverified)
	var pe *PolicyError
	if !errors.As(r, &pe) || pe.Reason != barrierinit.ReasonBadSignature {
		t.Fatalf("refusal %v, want policy reason %q", r, barrierinit.ReasonBadSignature)
	}

	// A record that is not a policy.
	kv.m[Prefix+"acme"] = []byte("{")
	r = wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnreadable)
	var bad *CorruptRecordError
	if !errors.As(r, &bad) {
		t.Fatalf("refusal %v does not carry *CorruptRecordError", r)
	}

	// The store cannot be read.
	down := errors.New("system shard unavailable")
	broken := NewBook(&faultKV{memKV: newMemKV(), getErr: down}, nil)
	r = wantRefused(t, NewEvaluator(broken.Policies(), trustSrc, nil, nil).Admit(ctx, "acme", Member{Identity: "spki:a"}), "spki:a", ReasonPolicyUnreadable)
	var store *StoreError
	if !errors.As(r, &store) || !errors.Is(r, down) {
		t.Fatalf("refusal %v does not carry *StoreError wrapping the store's error", r)
	}
}

// TestAdmit_AdmissionRefusesUnderOptionalAttestationPolicy pins that a
// configured NodeAdmission refuses a node for a tenant whose policy admits it
// and does not set RequireAttestation: the policy narrows the serving set and
// never overrides the seam (#2688).
func TestAdmit_AdmissionRefusesUnderOptionalAttestationPolicy(t *testing.T) {
	ctx := context.Background()
	member := Member{Identity: "spki:a"}
	attrs := &attributeMap{attrs: map[string]map[string]string{"spki:a": {"region": "eu"}}}
	for name, src := range map[string]policyMap{
		"named set": acmePolicy(Policy{Nodes: []string{"spki:a"}}),
		"selector":  acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}),
	} {
		if src.policies["acme"].RequireAttestation {
			t.Fatalf("%s: policy requires attestation", name)
		}
		refusing := &admitSet{}
		r := wantRefused(t, evaluator(src, attrs, refusing).Admit(ctx, "acme", member), "spki:a", ReasonAdmissionRefused)
		if refusing.asked != 1 || r.Err == nil {
			t.Fatalf("%s: NodeAdmission asked %d times, refusal %v; want asked once and its error carried", name, refusing.asked, r)
		}
		admitting := &admitSet{admitted: map[string]bool{"spki:a": true}}
		if err := evaluator(src, attrs, admitting).Admit(ctx, "acme", member); err != nil {
			t.Fatalf("%s: Admit(policy and seam admit) = %v", name, err)
		}
	}
}

func TestAdmit_Selector(t *testing.T) {
	ctx := context.Background()
	attrs := &attributeMap{attrs: map[string]map[string]string{
		"spki:eu":  {"region": "eu", "tier": "gold"},
		"spki:us":  {"region": "us", "tier": "gold"},
		"spki:eu2": {"region": "eu"},
	}}
	e := evaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu", "tier": "gold"}}), attrs, nil)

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
	e := evaluator(acmePolicy(Policy{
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

	selector := evaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), nil, &admitSet{admitted: map[string]bool{"spki:a": true}})
	wantRefused(t, selector.Admit(ctx, "acme", member), "spki:a", ReasonNoAttributeSource)

	attested := evaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}, RequireAttestation: true}), nil, nil)
	wantRefused(t, attested.Admit(ctx, "acme", member), "spki:a", ReasonNoAdmission)

	// Neither seam is needed by a named set without attestation.
	plain := evaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}}), nil, nil)
	if err := plain.Admit(ctx, "acme", member); err != nil {
		t.Fatalf("Admit(named set, no seams) = %v", err)
	}
}

func TestAdmit_SeamErrorRefuses(t *testing.T) {
	ctx := context.Background()
	member := Member{Identity: "spki:a"}
	outage := errors.New("attestation service unavailable")

	attrs := &attributeMap{err: outage}
	e := evaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), attrs, nil)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAttributeSourceFailed); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the source's error", r)
	}

	admission := &admitSet{err: outage}
	e = evaluator(acmePolicy(Policy{Nodes: []string{"spki:a"}, RequireAttestation: true}), nil, admission)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAdmissionRefused); !errors.Is(r, outage) {
		t.Fatalf("refusal %v does not carry the admission's error", r)
	}

	// With the seam set, it answers for a tenant with no policy too.
	e = evaluator(policyMap{}, nil, admission)
	wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonAdmissionRefused)
	e = evaluator(policyMap{}, nil, &admitSet{admitted: map[string]bool{"spki:a": true}})
	if err := e.Admit(ctx, "acme", member); err != nil {
		t.Fatalf("Admit(no policy, admitted node) = %v", err)
	}

	// A policy that cannot be read refuses.
	unreadable := errors.New("system shard unavailable")
	e = evaluator(policyMap{err: unreadable}, nil, nil)
	if r := wantRefused(t, e.Admit(ctx, "acme", member), "spki:a", ReasonPolicyUnreadable); !errors.Is(r, unreadable) {
		t.Fatalf("refusal %v does not carry the store's error", r)
	}
}

// TestAdmit_AdmissionAnswersForEveryPolicy pins that a set NodeAdmission is
// asked for a tenant whose policy names a set without RequireAttestation: a
// listed node it does not admit is refused (#2619 review).
func TestAdmit_AdmissionAnswersForEveryPolicy(t *testing.T) {
	ctx := context.Background()
	admission := &admitSet{admitted: map[string]bool{"spki:a": true}}
	e := evaluator(acmePolicy(Policy{Nodes: []string{"spki:a", "spki:b"}}), nil, admission)

	if err := e.Admit(ctx, "acme", Member{Identity: "spki:a"}); err != nil {
		t.Fatalf("Admit(listed, admitted node) = %v", err)
	}
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:b"}), "spki:b", ReasonAdmissionRefused)
	if admission.asked != 2 {
		t.Fatalf("NodeAdmission asked %d times, want 2", admission.asked)
	}
	// A node outside the set is refused by the policy before the seam is asked.
	wantRefused(t, e.Admit(ctx, "acme", Member{Identity: "spki:z"}), "spki:z", ReasonNotInSet)
	if admission.asked != 2 {
		t.Fatalf("NodeAdmission asked for a node outside the set")
	}
}

func TestAdmit_NodeReportedAttributeIgnored(t *testing.T) {
	ctx := context.Background()
	attrs := &attributeMap{attrs: map[string]map[string]string{"spki:a": {"region": "us"}}}
	e := evaluator(acmePolicy(Policy{Selector: map[string]string{"region": "eu"}}), attrs, nil)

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
