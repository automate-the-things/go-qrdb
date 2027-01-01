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
	"maps"
	"slices"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// NodeAttributeSource returns a node's attested attributes: the values a
// selector policy matches and its spread keys name. go-qrdb appraises
// nothing; the source is the composer's (go-xkms), and it answers for the
// node by its member identity, never by what the node says about itself.
type NodeAttributeSource interface {
	// NodeAttributes returns the attested attributes of the node whose member
	// identity is identity. An error refuses the node.
	NodeAttributes(ctx context.Context, identity string) (map[string]string, error)
}

// NodeAdmission appraises whether a node may serve a tenant now: the
// attestation a policy with RequireAttestation needs, and, when it is set,
// the answer for every tenant group. go-xkms implements it.
type NodeAdmission interface {
	// AdmitNode returns nil when the node whose member identity is identity
	// may serve tenantID. Any error refuses the node.
	AdmitNode(ctx context.Context, tenantID, identity string) error
}

// PolicySource returns a tenant's current policy; *Book is one, and
// Book.Policies another. The Evaluator passes the tenant's Trust, resolved
// from its TrustSource: Book.Current returns a stored policy only once it
// verifies against it, while Book.Policies returns the stored record
// unverified. Either way the Evaluator verifies what it gets before using it,
// so a source that does not verify cannot widen a serving set. When the trust
// cannot be resolved the Evaluator passes the zero Trust, which allows no
// algorithm and so verifies no policy: a verifying source then reports a
// stored policy as an error, and a tenant with none as having none.
type PolicySource interface {
	// Current returns tenant's policy and true, or false when it has none. A
	// source that verifies does so against t.
	Current(ctx context.Context, tenant string, t Trust) (Policy, bool, error)
}

// The Book is the PolicySource placement reads.
var _ PolicySource = (*Book)(nil)

// Policies returns the PolicySource over b's records that does not verify
// them itself. Its Current reads the tenant's stored record and returns it
// unverified -- the Evaluator verifies it against its TrustSource, as
// Book.Current does against a Trust -- and a record that cannot be read or is
// not the tenant's policy is its typed error (*StoreError,
// *CorruptRecordError), which the Evaluator refuses with
// ReasonPolicyUnreadable.
func (b *Book) Policies() PolicySource { return bookPolicies{b} }

// bookPolicies is Book.Policies.
type bookPolicies struct{ book *Book }

func (s bookPolicies) Current(ctx context.Context, tenant string, _ Trust) (Policy, bool, error) {
	p, _, found, err := s.book.load(ctx, tenant)
	return p, found, err
}

// TrustSource returns what a tenant's stored policy is verified against: the
// tenant's barrier signer anchors and the cluster's allowed algorithms, the
// same Trust the Book's Claim and Advance verify a new policy with.
type TrustSource interface {
	// PolicyTrust returns tenant's Trust. An error refuses every node for the
	// tenant while it has a stored policy.
	PolicyTrust(ctx context.Context, tenant string) (Trust, error)
}

// Member is the node a placement step would give a tenant's replica, a key
// or an init statement.
type Member struct {
	// Identity is the member identity committed for the node
	// (service.ResolveMemberIdentity); a policy names identities only.
	Identity string
	// Address is the node's Raft address. It names the node in a refusal and
	// never decides one: an address can be given to another machine.
	Address string
	// Reported is what the node states about itself (its configuration, its
	// join request). Admit never reads it: only the NodeAttributeSource's
	// attested attributes match a selector.
	Reported map[string]string
}

// name is how a refusal names the member.
func (m Member) name() string {
	if m.Identity != "" {
		return m.Identity
	}
	return m.Address
}

// RefusalReason says why a node may not serve a tenant. The values are
// stable: they reach the caller in the error text.
type RefusalReason string

// The reasons Admit refuses a node.
const (
	// ReasonNoIdentity: the node has no member identity, and a policy names
	// identities only.
	ReasonNoIdentity RefusalReason = "node has no member identity"
	// ReasonPolicyUnreadable: the tenant's policy record could not be read.
	ReasonPolicyUnreadable RefusalReason = "placement policy could not be read"
	// ReasonPolicyUnverified: the tenant's stored policy is not its own or
	// does not verify against its trust anchors and the cluster's allowed
	// algorithms, or that trust could not be resolved.
	ReasonPolicyUnverified RefusalReason = "stored placement policy does not verify"
	// ReasonNotInSet: the node is not in the policy's named set.
	ReasonNotInSet RefusalReason = "node is not in the tenant's serving set"
	// ReasonNoAttributeSource: the policy has a selector and the node has no
	// NodeAttributeSource to match it against.
	ReasonNoAttributeSource RefusalReason = "no NodeAttributeSource is set to match the selector"
	// ReasonAttributeSourceFailed: the NodeAttributeSource returned an error.
	ReasonAttributeSourceFailed RefusalReason = "NodeAttributeSource failed"
	// ReasonSelectorMismatch: an attested attribute does not hold the
	// selector's value.
	ReasonSelectorMismatch RefusalReason = "attested attributes do not match the selector"
	// ReasonSpreadKeyMissing: the node has no attested value for a spread
	// key, so it belongs to no spread domain.
	ReasonSpreadKeyMissing RefusalReason = "attested attributes lack a spread key"
	// ReasonNoAdmission: the policy requires attestation and no
	// NodeAdmission is set.
	ReasonNoAdmission RefusalReason = "policy requires attestation and no NodeAdmission is set"
	// ReasonAdmissionRefused: the NodeAdmission refused the node or failed.
	ReasonAdmissionRefused RefusalReason = "NodeAdmission refused the node"
)

// ErrNodeRefused is matched (errors.Is) by every *NodeRefusedError.
var ErrNodeRefused = errors.New("placementpolicy: node refused")

// ErrNoPolicySource is the error of the ReasonPolicyUnreadable refusal of an
// Evaluator built with no PolicySource: it cannot tell a tenant with no policy
// from one whose policy excludes the node, so it admits no node.
var ErrNoPolicySource = errors.New("placementpolicy: no policy source is set")

// ErrNoTrustSource is the error of the ReasonPolicyUnverified refusal of an
// Evaluator built with no TrustSource, for a tenant with a stored policy: an
// unverified record is never used.
var ErrNoTrustSource = errors.New("placementpolicy: no trust source is set")

// NodeRefusedError is Admit's refusal: the tenant, the node and why.
type NodeRefusedError struct {
	Tenant string
	// Node is the member identity, or the Raft address of a node with none.
	Node   string
	Reason RefusalReason
	// Detail names the attribute a selector or spread refusal is about.
	Detail string
	// Err is the seam's or the store's error, when there is one.
	Err error
}

func (e *NodeRefusedError) Error() string {
	msg := "placementpolicy: node " + e.Node + " may not serve tenant " + e.Tenant + ": " + string(e.Reason)
	if e.Detail != "" {
		msg += " (" + e.Detail + ")"
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *NodeRefusedError) Unwrap() error { return e.Err }

// Is matches ErrNodeRefused.
func (e *NodeRefusedError) Is(target error) bool { return target == ErrNodeRefused }

// Evaluator answers whether a node may serve a tenant: the one function every
// path that gives a node a replica, a key or an init statement asks.
type Evaluator struct {
	policies   PolicySource
	trust      TrustSource
	attributes NodeAttributeSource
	admission  NodeAdmission
}

// NewEvaluator returns an Evaluator over the tenants' policies, each verified
// against trust before it is used: a stored record that is not the tenant's
// own signed policy -- corrupted or overwritten -- refuses every node with
// ReasonPolicyUnverified, as does a nil trust (ErrNoTrustSource). attributes
// and admission are the composer's seams; nil is a seam not set, which
// refuses every node a policy needs it for. policies is required: an
// Evaluator with a nil one refuses every node with ReasonPolicyUnreadable
// (ErrNoPolicySource), never treating the tenant as having no policy.
func NewEvaluator(policies PolicySource, trust TrustSource, attributes NodeAttributeSource, admission NodeAdmission) *Evaluator {
	return &Evaluator{policies: policies, trust: trust, attributes: attributes, admission: admission}
}

// AttributeSource returns the NodeAttributeSource the evaluator asks, nil when
// none is set.
func (e *Evaluator) AttributeSource() NodeAttributeSource { return e.attributes }

// Admission returns the NodeAdmission the evaluator asks, nil when none is set.
func (e *Evaluator) Admission() NodeAdmission { return e.admission }

// Admit returns nil when member may serve tenantID, and a *NodeRefusedError
// when it may not. A tenant with no policy keeps today's placement, on nodes
// the NodeAdmission admits when that seam is set, and needs no member
// identity when that seam is not set. A tenant with a policy is
// served by a node in its named set, or whose attested attributes match its
// selector and hold every spread key; with RequireAttestation, only while the
// NodeAdmission admits it. A seam that is missing where the policy needs it,
// or that errors, refuses: go-qrdb appraises nothing itself.
func (e *Evaluator) Admit(ctx context.Context, tenantID string, member Member) error {
	refuse := func(reason RefusalReason, detail string, err error) error {
		return &NodeRefusedError{Tenant: tenantID, Node: member.name(), Reason: reason, Detail: detail, Err: err}
	}
	// Without a source the tenant's policy is unknown, not absent: refusing
	// keeps a stored policy from being bypassed.
	if e.policies == nil {
		return refuse(ReasonPolicyUnreadable, "", ErrNoPolicySource)
	}
	// The trust comes first: a verifying source checks what it returns against
	// it. One that cannot be resolved leaves the zero Trust, which verifies no
	// stored policy, so only a tenant with none goes on.
	t, trustErr := e.policyTrust(ctx, tenantID)
	p, found, err := e.policies.Current(ctx, tenantID, t)
	if err != nil {
		// A record the source read but could not verify is unverified; one it
		// could not read or decode is unreadable.
		var unverified *PolicyError
		if errors.As(err, &unverified) {
			return refuse(ReasonPolicyUnverified, "", errors.Join(trustErr, err))
		}
		return refuse(ReasonPolicyUnreadable, "", err)
	}
	if found {
		if err := verifyStored(tenantID, p, t, trustErr); err != nil {
			return refuse(ReasonPolicyUnverified, "", err)
		}
	}
	// A policy names member identities and the NodeAdmission answers by one,
	// so a member with no identity is refused only where one of them asks: a
	// transport-less host with no policy and no admission seam keeps today's
	// placement.
	if member.Identity == "" && (found || e.admission != nil) {
		return refuse(ReasonNoIdentity, "", nil)
	}
	if found {
		return e.admitUnder(ctx, p, member.Identity, refuse)
	}
	return e.admitBySeam(ctx, tenantID, member.Identity, refuse)
}

// admitUnder checks the node identity against p, a verified policy: its named
// set or selector, then the attestation it requires. Admit asks it of the
// tenant's stored policy, and a Service of a policy submitted to be stored.
func (e *Evaluator) admitUnder(ctx context.Context, p Policy, identity string, refuse func(RefusalReason, string, error) error) error {
	if err := e.admitByPolicy(ctx, p, identity, refuse); err != nil {
		return err
	}
	if e.admission == nil && p.RequireAttestation {
		return refuse(ReasonNoAdmission, "", nil)
	}
	return e.admitBySeam(ctx, p.Tenant, identity, refuse)
}

// admitBySeam asks the NodeAdmission, when one is set.
func (e *Evaluator) admitBySeam(ctx context.Context, tenantID, identity string, refuse func(RefusalReason, string, error) error) error {
	if e.admission == nil {
		return nil
	}
	if err := e.admission.AdmitNode(ctx, tenantID, identity); err != nil {
		return refuse(ReasonAdmissionRefused, "", err)
	}
	return nil
}

// policyTrust returns tenant's Trust from the TrustSource, ErrNoTrustSource
// when none is set.
func (e *Evaluator) policyTrust(ctx context.Context, tenantID string) (Trust, error) {
	if e.trust == nil {
		return Trust{}, ErrNoTrustSource
	}
	t, err := e.trust.PolicyTrust(ctx, tenantID)
	if err != nil {
		return Trust{}, err
	}
	return t, nil
}

// verifyStored checks that p, the stored record for tenantID, is the tenant's
// own policy signed through its barrier's signer chain with an allowed
// algorithm under t -- what the Book checked when it was written -- so a
// corrupted or overwritten record cannot widen the serving set or drop the
// attestation requirement. trustErr is why t could not be resolved; a policy
// is never used without its trust.
func verifyStored(tenantID string, p Policy, t Trust, trustErr error) error {
	if trustErr != nil {
		return trustErr
	}
	if p.Tenant != tenantID {
		return p.refuse(barrierinit.ReasonMalformed, nil)
	}
	return Verify(p, t)
}

// admitByPolicy checks the named set or, a verified policy having exactly one
// of the two, the selector and spread keys.
func (e *Evaluator) admitByPolicy(ctx context.Context, p Policy, identity string, refuse func(RefusalReason, string, error) error) error {
	if len(p.Nodes) > 0 {
		if !slices.Contains(p.Nodes, identity) {
			return refuse(ReasonNotInSet, "", nil)
		}
		return nil
	}
	if e.attributes == nil {
		return refuse(ReasonNoAttributeSource, "", nil)
	}
	attested, err := e.attributes.NodeAttributes(ctx, identity)
	if err != nil {
		return refuse(ReasonAttributeSourceFailed, "", err)
	}
	for _, key := range slices.Sorted(maps.Keys(p.Selector)) {
		if got, ok := attested[key]; !ok || got != p.Selector[key] {
			return refuse(ReasonSelectorMismatch, key, nil)
		}
	}
	for _, key := range p.Spread {
		if attested[key] == "" {
			return refuse(ReasonSpreadKeyMissing, key, nil)
		}
	}
	return nil
}
