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

package placement

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"errors"
	"slices"
	"testing"
)

type attrTable map[string]NodeAttributes

func (a attrTable) NodeAttributes(_ context.Context, nodeID string) (NodeAttributes, error) {
	attrs, ok := a[nodeID]
	if !ok {
		return NodeAttributes{}, errors.New("unknown node " + nodeID)
	}
	return attrs, nil
}

type admitFunc func(tenantID, nodeID string) error

func (f admitFunc) AdmitNode(_ context.Context, tenantID, nodeID string) error {
	return f(tenantID, nodeID)
}

func admitAll() NodeAdmission { return admitFunc(func(string, string) error { return nil }) }

func refusedReason(t *testing.T, err error) NodeRefusal {
	t.Helper()
	var refused *NodeRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want *NodeRefusedError", err)
	}
	if !errors.Is(err, ErrNodeRefused) {
		t.Fatalf("err = %v does not match ErrNodeRefused", err)
	}
	return refused.Reason
}

func nodeSetPolicy(nodes ...string) *ServingPolicy {
	return &ServingPolicy{TenantID: "acme", Version: 1, Kind: ServingPolicyNodeSet, Nodes: nodes, Scheme: ServingPolicySchemeEd25519}
}

func siteAttrs(site string, attested bool) NodeAttributes {
	return NodeAttributes{Values: map[string]string{NodeAttributeSite: site, NodeAttributeOperator: "op-a"}, Attested: attested}
}

func TestServingSet_NodeSetAdmitsOnlyNamedNodes(t *testing.T) {
	set := ServingSet{Admission: admitAll()}
	p := nodeSetPolicy("n1", "n2")
	if err := set.Admit(context.Background(), p, "n1"); err != nil {
		t.Fatalf("Admit(n1) = %v, want admitted", err)
	}
	if got := refusedReason(t, set.Admit(context.Background(), p, "n3")); got != NodeRefusalNotInSet {
		t.Fatalf("Admit(n3) reason = %q, want %q", got, NodeRefusalNotInSet)
	}
}

func TestServingSet_NodeIsInASetOnlyWhileAdmissionAdmitsIt(t *testing.T) {
	p := nodeSetPolicy("n1")
	// No admission seam: nothing is admitted.
	if got := refusedReason(t, ServingSet{}.Admit(context.Background(), p, "n1")); got != NodeRefusalNotAdmitted {
		t.Fatalf("no seam: reason = %q, want %q", got, NodeRefusalNotAdmitted)
	}
	appraisalFailed := errors.New("appraisal expired")
	admitted := true
	set := ServingSet{Admission: admitFunc(func(tenantID, nodeID string) error {
		if tenantID != "acme" || nodeID != "n1" {
			t.Fatalf("AdmitNode(%q, %q), want (acme, n1)", tenantID, nodeID)
		}
		if admitted {
			return nil
		}
		return appraisalFailed
	})}
	if err := set.Admit(context.Background(), p, "n1"); err != nil {
		t.Fatalf("admitted: %v", err)
	}
	admitted = false
	err := set.Admit(context.Background(), p, "n1")
	if got := refusedReason(t, err); got != NodeRefusalNotAdmitted {
		t.Fatalf("revoked: reason = %q", got)
	}
	if !errors.Is(err, appraisalFailed) {
		t.Fatalf("revoked: %v does not carry the admission's cause", err)
	}
}

func TestServingSet_SelectorReadsAttributesOnlyFromTheSource(t *testing.T) {
	p := &ServingPolicy{TenantID: "acme", Version: 1, Kind: ServingPolicySelector, Scheme: ServingPolicySchemeEd25519,
		Selector: []AttributeMatch{{Key: NodeAttributeSite, Values: []string{"fra", "ams"}}}}
	attrs := attrTable{"n1": siteAttrs("fra", true), "n2": siteAttrs("nyc", true)}
	set := ServingSet{Attributes: attrs, Admission: admitAll()}
	if err := set.Admit(context.Background(), p, "n1"); err != nil {
		t.Fatalf("Admit(n1 in fra) = %v", err)
	}
	err := set.Admit(context.Background(), p, "n2")
	if got := refusedReason(t, err); got != NodeRefusalSelector {
		t.Fatalf("Admit(n2 in nyc) reason = %q", got)
	}
	var mismatch *SelectorMismatchError
	if !errors.As(err, &mismatch) || mismatch.Key != NodeAttributeSite || mismatch.Value != "nyc" {
		t.Fatalf("err = %v, want *SelectorMismatchError on site=nyc", err)
	}
	// A node the source does not describe is refused; there is no other way
	// for a node's attributes to reach the check.
	if got := refusedReason(t, set.Admit(context.Background(), p, "n9")); got != NodeRefusalNoAttributes {
		t.Fatalf("Admit(undescribed) reason = %q", got)
	}
	if got := refusedReason(t, (ServingSet{Admission: admitAll()}).Admit(context.Background(), p, "n1")); got != NodeRefusalNoAttributes {
		t.Fatalf("no attribute seam: reason = %q", got)
	}
}

func TestServingSet_RequireAttestationRefusesUnattestedNodes(t *testing.T) {
	p := nodeSetPolicy("n1", "n2")
	p.RequireAttestation = true
	set := ServingSet{Attributes: attrTable{"n1": siteAttrs("fra", true), "n2": siteAttrs("fra", false)}, Admission: admitAll()}
	if err := set.Admit(context.Background(), p, "n1"); err != nil {
		t.Fatalf("attested n1: %v", err)
	}
	if got := refusedReason(t, set.Admit(context.Background(), p, "n2")); got != NodeRefusalNotAttested {
		t.Fatalf("unattested n2: reason = %q", got)
	}
}

func TestServingPolicy_ValidateRefusesMalformedPolicies(t *testing.T) {
	cases := map[string]*ServingPolicy{
		"nil":               nil,
		"no tenant":         {Kind: ServingPolicyNodeSet, Nodes: []string{"n1"}, Scheme: "ed25519"},
		"no scheme":         {TenantID: "acme", Kind: ServingPolicyNodeSet, Nodes: []string{"n1"}},
		"no kind":           {TenantID: "acme", Scheme: "ed25519"},
		"empty node set":    {TenantID: "acme", Kind: ServingPolicyNodeSet, Scheme: "ed25519"},
		"duplicate node":    {TenantID: "acme", Kind: ServingPolicyNodeSet, Nodes: []string{"n1", "n1"}, Scheme: "ed25519"},
		"set with selector": {TenantID: "acme", Kind: ServingPolicyNodeSet, Nodes: []string{"n1"}, Selector: []AttributeMatch{{Key: "site", Values: []string{"x"}}}, Scheme: "ed25519"},
		"empty selector":    {TenantID: "acme", Kind: ServingPolicySelector, Scheme: "ed25519"},
		"selector w/ nodes": {TenantID: "acme", Kind: ServingPolicySelector, Nodes: []string{"n1"}, Selector: []AttributeMatch{{Key: "site", Values: []string{"x"}}}, Scheme: "ed25519"},
		"term no values":    {TenantID: "acme", Kind: ServingPolicySelector, Selector: []AttributeMatch{{Key: "site"}}, Scheme: "ed25519"},
		"duplicate term":    {TenantID: "acme", Kind: ServingPolicySelector, Selector: []AttributeMatch{{Key: "site", Values: []string{"x"}}, {Key: "site", Values: []string{"y"}}}, Scheme: "ed25519"},
		"empty spread key":  {TenantID: "acme", Kind: ServingPolicyNodeSet, Nodes: []string{"n1"}, SpreadKeys: []string{""}, Scheme: "ed25519"},
	}
	for name, p := range cases {
		var invalid *ServingPolicyInvalidError
		if err := p.Validate(); !errors.As(err, &invalid) {
			t.Errorf("%s: Validate = %v, want *ServingPolicyInvalidError", name, err)
		}
		if err := (ServingSet{Admission: admitAll()}).Admit(context.Background(), p, "n1"); !errors.As(err, &invalid) {
			t.Errorf("%s: Admit = %v, want *ServingPolicyInvalidError", name, err)
		}
	}
}

func signedPolicy(t *testing.T, scheme string) (ServingPolicy, []byte) {
	t.Helper()
	p := *nodeSetPolicy("n1", "n2")
	switch scheme {
	case ServingPolicySchemeEd25519:
		_, key, _ := ed25519.GenerateKey(rand.Reader)
		out, err := SignServingPolicy(key, scheme, p)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		return out, out.SignerSPKI
	default:
		curve := elliptic.P256()
		if scheme == ServingPolicySchemeECDSAP384SHA384 {
			curve = elliptic.P384()
		}
		key, _ := ecdsa.GenerateKey(curve, rand.Reader)
		out, err := SignServingPolicy(key, scheme, p)
		if err != nil {
			t.Fatalf("sign: %v", err)
		}
		return out, out.SignerSPKI
	}
}

var allSchemes = []string{ServingPolicySchemeEd25519, ServingPolicySchemeECDSAP256SHA256, ServingPolicySchemeECDSAP384SHA384}

func TestVerifyServingPolicy_EachSchemeVerifies(t *testing.T) {
	for _, scheme := range allSchemes {
		p, spki := signedPolicy(t, scheme)
		if p.Scheme != scheme {
			t.Fatalf("%s: signed policy carries scheme %q", scheme, p.Scheme)
		}
		if err := VerifyServingPolicy(&p, ServingPolicyAnchors{AllowedSchemes: allSchemes, Signers: [][]byte{spki}}); err != nil {
			t.Fatalf("%s: Verify = %v", scheme, err)
		}
	}
}

func TestVerifyServingPolicy_SchemeOutsideClusterPolicyIsRefused(t *testing.T) {
	p, spki := signedPolicy(t, ServingPolicySchemeEd25519)
	err := VerifyServingPolicy(&p, ServingPolicyAnchors{AllowedSchemes: []string{ServingPolicySchemeECDSAP384SHA384}, Signers: [][]byte{spki}})
	var schemeErr *ServingPolicySchemeError
	if !errors.As(err, &schemeErr) || schemeErr.Scheme != ServingPolicySchemeEd25519 {
		t.Fatalf("Verify = %v, want *ServingPolicySchemeError naming ed25519", err)
	}
}

func TestVerifyServingPolicy_SchemeIsInsideWhatIsSigned(t *testing.T) {
	p, spki := signedPolicy(t, ServingPolicySchemeECDSAP256SHA256)
	// Relabel the scheme: P-256 key, so the mismatch is caught as a key/scheme
	// mismatch; relabelling to a scheme of the same key type must break the
	// signature because the scheme is signed.
	anchors := ServingPolicyAnchors{AllowedSchemes: allSchemes, Signers: [][]byte{spki}}
	relabelled := p
	relabelled.Scheme = ServingPolicySchemeECDSAP384SHA384
	var sigErr *ServingPolicySignatureError
	if err := VerifyServingPolicy(&relabelled, anchors); !errors.As(err, &sigErr) {
		t.Fatalf("relabelled scheme: Verify = %v, want *ServingPolicySignatureError", err)
	}
	if slices.Equal(p.Message(), relabelled.Message()) {
		t.Fatal("Message does not cover the scheme")
	}
}

func TestVerifyServingPolicy_RefusesTamperUntrustedSignerAndUnsigned(t *testing.T) {
	p, spki := signedPolicy(t, ServingPolicySchemeEd25519)
	anchors := ServingPolicyAnchors{AllowedSchemes: allSchemes, Signers: [][]byte{spki}}
	var sigErr *ServingPolicySignatureError

	tampered := p
	tampered.Nodes = append(slices.Clone(p.Nodes), "n3")
	if err := VerifyServingPolicy(&tampered, anchors); !errors.As(err, &sigErr) {
		t.Fatalf("added node: Verify = %v, want *ServingPolicySignatureError", err)
	}
	attest := p
	attest.RequireAttestation = true
	if err := VerifyServingPolicy(&attest, anchors); !errors.As(err, &sigErr) {
		t.Fatalf("flipped attestation: Verify = %v", err)
	}
	other, _ := signedPolicy(t, ServingPolicySchemeEd25519)
	if err := VerifyServingPolicy(&other, anchors); !errors.As(err, &sigErr) {
		t.Fatalf("untrusted signer: Verify = %v", err)
	}
	unsigned := p
	unsigned.Signature = nil
	if err := VerifyServingPolicy(&unsigned, anchors); !errors.As(err, &sigErr) {
		t.Fatalf("unsigned: Verify = %v", err)
	}
	// Reordering a set does not change what is signed.
	reordered := p
	reordered.Nodes = []string{"n2", "n1"}
	if err := VerifyServingPolicy(&reordered, anchors); err != nil {
		t.Fatalf("reordered nodes: Verify = %v", err)
	}
}

func TestSignServingPolicy_RefusesKeyOfAnotherScheme(t *testing.T) {
	key, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	var sigErr *ServingPolicySignatureError
	for _, scheme := range []string{ServingPolicySchemeEd25519, ServingPolicySchemeECDSAP384SHA384, "ml-dsa-65"} {
		if _, err := SignServingPolicy(key, scheme, *nodeSetPolicy("n1")); !errors.As(err, &sigErr) {
			t.Fatalf("%s with a P-256 key: Sign = %v, want *ServingPolicySignatureError", scheme, err)
		}
	}
	if _, err := SignServingPolicy(nil, ServingPolicySchemeEd25519, *nodeSetPolicy("n1")); !errors.As(err, &sigErr) {
		t.Fatalf("nil signer: %v", err)
	}
	// A policy naming a P-256 key under the P-384 scheme is refused at verify.
	p, _ := SignServingPolicy(key, ServingPolicySchemeECDSAP256SHA256, *nodeSetPolicy("n1"))
	spki, _ := x509.MarshalPKIXPublicKey(&key.PublicKey)
	p.Scheme = ServingPolicySchemeEd25519
	if err := VerifyServingPolicy(&p, ServingPolicyAnchors{AllowedSchemes: allSchemes, Signers: [][]byte{spki}}); !errors.As(err, &sigErr) {
		t.Fatalf("scheme/key mismatch: Verify = %v", err)
	}
}

func TestServingSet_CheckSpread(t *testing.T) {
	p := &ServingPolicy{TenantID: "acme", Version: 1, Kind: ServingPolicySelector, Scheme: ServingPolicySchemeEd25519,
		Selector: []AttributeMatch{{Key: NodeAttributeOperator, Values: []string{"op-a"}}}, SpreadKeys: []string{NodeAttributeSite}}
	attrs := attrTable{
		"a1": siteAttrs("fra", true), "a2": siteAttrs("fra", true),
		"b1": siteAttrs("ams", true), "c1": siteAttrs("par", true),
		"x": {Values: map[string]string{NodeAttributeOperator: "op-a"}},
	}
	set := ServingSet{Attributes: attrs, Admission: admitAll()}
	pool := []string{"a1", "a2", "b1", "c1"}
	if err := set.CheckSpread(context.Background(), p, []string{"a1", "b1", "c1"}, pool); err != nil {
		t.Fatalf("one per site: %v", err)
	}
	var spread *SpreadError
	if err := set.CheckSpread(context.Background(), p, []string{"a1", "a2", "b1"}, pool); !errors.As(err, &spread) || spread.Key != NodeAttributeSite {
		t.Fatalf("two in fra, none in par: %v, want *SpreadError on site", err)
	}
	if got := refusedReason(t, set.CheckSpread(context.Background(), p, []string{"a1", "x"}, pool)); got != NodeRefusalNoAttributes {
		t.Fatalf("member without the spread key: reason = %q", got)
	}
	if err := set.CheckSpread(context.Background(), nodeSetPolicy("a1"), []string{"a1", "a2"}, pool); err != nil {
		t.Fatalf("no spread keys: %v", err)
	}
}

func TestPlanServingSetMoves_OneMemberAtATimeNeverBelowQuorum(t *testing.T) {
	admittedSet := []string{"n1", "n4", "n5", "n6"}
	admitted := func(n string) bool { return slices.Contains(admittedSet, n) }
	members := []string{"n1", "n2", "n3"}
	moves, err := PlanServingSetMoves(members, []string{"n2", "n4", "n5", "n6"}, admitted)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	want := []ServingSetMove{{Add: "n4", Remove: "n2"}, {Add: "n5", Remove: "n3"}}
	if !slices.Equal(moves, want) {
		t.Fatalf("moves = %+v, want %+v", moves, want)
	}
	// Replay the plan: each step adds then removes one member, so the group
	// never has fewer than len(members) voters and never loses quorum.
	group := slices.Clone(members)
	quorum := len(members)/2 + 1
	for _, m := range moves {
		group = append(group, m.Add)
		if len(group) != len(members)+1 {
			t.Fatalf("after add %s: %d members", m.Add, len(group))
		}
		group = slices.DeleteFunc(group, func(n string) bool { return n == m.Remove })
		if len(group) < quorum || len(group) != len(members) {
			t.Fatalf("after remove %s: %d members", m.Remove, len(group))
		}
	}
	for _, n := range group {
		if !admitted(n) {
			t.Fatalf("final group %v holds refused node %s", group, n)
		}
	}

	var short *InsufficientNodesError
	if _, err := PlanServingSetMoves(members, []string{"n4"}, admitted); !errors.As(err, &short) {
		t.Fatalf("too few candidates: %v, want *InsufficientNodesError", err)
	}
	none, err := PlanServingSetMoves([]string{"n1", "n4"}, nil, admitted)
	if err != nil || len(none) != 0 {
		t.Fatalf("all admitted: moves=%v err=%v, want none", none, err)
	}
}

type policyTable map[string]*ServingPolicy

func (p policyTable) ServingPolicy(_ context.Context, tenantID string) (*ServingPolicy, bool, error) {
	if tenantID == "broken" {
		return nil, false, errors.New("record unreadable")
	}
	pol, ok := p[tenantID]
	return pol, ok, nil
}

func TestServingSetFilter_SchedulerPlacesOnlyOnAdmittedNodes(t *testing.T) {
	nodes := []NodeLoad{
		{NodeID: "n1", RaftAddr: "n1:1", Bytes: 1, Healthy: true},
		{NodeID: "n2", RaftAddr: "n2:1", Bytes: 2, Healthy: true},
		{NodeID: "n3", RaftAddr: "n3:1", Bytes: 50, Healthy: true},
		{NodeID: "n4", RaftAddr: "n4:1", Bytes: 60, Healthy: true},
	}
	nodeOf := func(addr string) (string, bool) {
		for _, n := range nodes {
			if n.RaftAddr == addr {
				return n.NodeID, true
			}
		}
		return "", false
	}
	filter := ServingSetFilter(policyTable{"acme": nodeSetPolicy("n3", "n4")}, ServingSet{Admission: admitAll()}, nodeOf)
	s, err := NewScheduler(&mockTopology{nodes: nodes}, WithReplicaFilter(filter))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	p, err := s.Place(context.Background(), baseRequest(2))
	if err != nil {
		t.Fatalf("Place: %v", err)
	}
	for _, r := range p.Replicas {
		if r.NodeID != "n3" && r.NodeID != "n4" {
			t.Fatalf("Place chose %s outside acme's serving set: %+v", r.NodeID, p.Replicas)
		}
	}
	var short *InsufficientNodesError
	if _, err := s.Place(context.Background(), baseRequest(3)); !errors.As(err, &short) {
		t.Fatalf("RF 3 over a 2-node set: %v, want *InsufficientNodesError", err)
	}
	if more, err := s.PlaceAdditional(context.Background(), p, 1); !errors.As(err, &short) {
		t.Fatalf("scale past the set: %+v %v, want *InsufficientNodesError", more, err)
	}
	// Create and scale refuse the nodes outside the set with the typed
	// refusal, not only a count.
	for name, err := range map[string]error{
		"create": func() error { _, err := s.Place(context.Background(), baseRequest(3)); return err }(),
		"scale":  func() error { _, err := s.PlaceAdditional(context.Background(), p, 1); return err }(),
	} {
		var refused *NodeRefusedError
		if !errors.Is(err, ErrInsufficientNodes) || !errors.As(err, &refused) || refused.Reason != NodeRefusalNotInSet {
			t.Fatalf("%s: %v, want ErrInsufficientNodes carrying a *NodeRefusedError", name, err)
		}
		if refused.TenantID != "acme" || (refused.NodeID != "n1" && refused.NodeID != "n2") {
			t.Fatalf("%s refused %+v, want n1 or n2 of acme", name, refused)
		}
	}

	if got := refusedReason(t, filter("acme", 1, "n1:1")); got != NodeRefusalNotInSet {
		t.Fatalf("filter(n1) reason = %q", got)
	}
	var unknown *UnknownNodeAddressError
	if err := filter("acme", 1, "ghost:1"); !errors.As(err, &unknown) {
		t.Fatalf("unknown address: %v", err)
	}
	if got := refusedReason(t, filter("broken", 1, "n3:1")); got != NodeRefusalNoPolicy {
		t.Fatalf("unreadable policy: reason = %q", got)
	}
	if err := filter("other", 1, "n1:1"); err != nil {
		t.Fatalf("tenant without a policy: %v", err)
	}
}

func TestServingSetErrors_Text(t *testing.T) {
	for _, err := range []error{
		&NodeRefusedError{TenantID: "acme", NodeID: "n1", Reason: NodeRefusalNotInSet},
		&SelectorMismatchError{Key: "site"},
		&SelectorMismatchError{Key: "site", Value: "nyc", Want: []string{"fra"}},
		&SpreadError{TenantID: "acme", Key: "site", Counts: map[string]int{"fra": 2, "ams": 0}},
		&ServingPolicySchemeError{TenantID: "acme", Scheme: "x", Allowed: []string{"ed25519"}},
		&ServingPolicySignatureError{TenantID: "acme", Reason: "bad", Err: errors.New("cause")},
		&ServingPolicyInvalidError{TenantID: "acme", Field: "Kind", Reason: "bad"},
		&UnknownNodeAddressError{RaftAddr: "a:1"},
	} {
		if err.Error() == "" {
			t.Errorf("%T has empty text", err)
		}
	}
}
