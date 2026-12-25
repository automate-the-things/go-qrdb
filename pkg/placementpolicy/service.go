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
	"crypto"
	"errors"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// MinNodes is the fewest admitted nodes a policy may leave a tenant: one
// group needs at least one replica. The replica count itself stays the
// system owner's quota, cut to the number of admitted nodes.
const MinNodes = 1

// AnchorSource returns the signer anchors a tenant's policies verify
// against: its barrier's, with the time to verify at.
type AnchorSource func(ctx context.Context, tenant string) (barrierinit.Anchors, error)

// MemberSource returns the member identities of the cluster's nodes.
type MemberSource func(ctx context.Context) ([]string, error)

// Servicer is the placement policy service every transport serves
// SetTenantPlacementPolicy and GetTenantPlacementPolicy from. *Service
// satisfies it.
type Servicer interface {
	Set(ctx context.Context, p Policy) (Policy, error)
	Get(ctx context.Context, tenant string) (Policy, bool, error)
}

var _ Servicer = (*Service)(nil)

// TooFewNodesError is returned when a policy admits fewer of the cluster's
// nodes than one group needs.
type TooFewNodesError struct {
	Tenant string
	Epoch  uint64
	// Admitted is the number of the cluster's nodes the policy admits.
	Admitted int
	// Needed is the fewest one group needs.
	Needed int
}

func (e *TooFewNodesError) Error() string {
	return "placementpolicy: policy for tenant " + e.Tenant + " epoch " + strconv.FormatUint(e.Epoch, 10) +
		" admits " + strconv.Itoa(e.Admitted) + " of the cluster's nodes; a group needs " + strconv.Itoa(e.Needed)
}

// TenantMismatchError is returned when a policy submitted with a tenant's
// create names another tenant.
type TenantMismatchError struct {
	Tenant string
	Policy string
}

func (e *TenantMismatchError) Error() string {
	return "placementpolicy: policy names tenant " + e.Policy + ", not " + e.Tenant
}

// Service is what every transport sets and reads a tenant's policy through:
// a Book, the tenant's signer anchors, the cluster's allowed algorithms, its
// members and the seams that say which of them a policy admits.
type Service struct {
	book       *Book
	anchors    AnchorSource
	algorithms []Algorithm
	members    MemberSource
	evaluator  *Evaluator
	now        func() time.Time
}

// NewService returns a Service over book. A policy is accepted only when it
// admits MinNodes of members, judged as an Evaluator over the same attributes
// and admission judges the stored policy: a nil seam admits no node to a
// policy that needs it. A nil members leaves the count unchecked. now is the
// time a policy submitted with its tenant's create is verified at; nil is the
// real clock.
func NewService(book *Book, anchors AnchorSource, algorithms []Algorithm, members MemberSource, attributes NodeAttributeSource, admission NodeAdmission, now func() time.Time) *Service {
	if now == nil {
		now = time.Now
	}
	return &Service{
		book: book, anchors: anchors, algorithms: algorithms, members: members, now: now,
		evaluator: NewEvaluator(book, nil, attributes, admission),
	}
}

// Set records p as its tenant's policy: epoch 1 when the tenant has none, or
// the epoch after the current one. A policy for an epoch already recorded,
// the first among them, is an *EpochConflictError; one the tenant's signer did
// not sign a *PolicyError; one that admits too few nodes a
// *TooFewNodesError. Nothing is written for a refused policy.
//
// It returns the record stored: p, or, for a retry of a policy already
// recorded and signed again, the stored policy with its own signature and
// issue time, which is what Get then returns. A retry is recognised before
// the checks of a new write: the nodes p names are not counted again, so a
// retry whose first answer was lost is acknowledged however the cluster's
// membership has changed since.
func (s *Service) Set(ctx context.Context, p Policy) (Policy, error) {
	if err := s.book.checkActive(); err != nil {
		return Policy{}, err
	}
	a, err := s.anchors(ctx, p.Tenant)
	if err != nil {
		return Policy{}, err
	}
	t := Trust{Anchors: a, Algorithms: s.algorithms}
	if err := Verify(p, t); err != nil {
		return Policy{}, err
	}
	if stored, ok, err := s.book.retried(ctx, p, t); err != nil || ok {
		return stored, err
	}
	if err := s.admissible(ctx, p, t); err != nil {
		return Policy{}, err
	}
	if p.Epoch != 1 {
		return s.book.advanceRecord(ctx, p, t)
	}
	return s.claim(ctx, p, t)
}

// Get returns tenant's current policy, and false when it has none. The
// stored policy is verified against the tenant's anchors: one that does not
// verify is a *CorruptRecordError, never returned as the tenant's policy.
func (s *Service) Get(ctx context.Context, tenant string) (Policy, bool, error) {
	a, err := s.anchors(ctx, tenant)
	if err != nil {
		return Policy{}, false, err
	}
	return s.book.Current(ctx, tenant, Trust{Anchors: a, Algorithms: s.algorithms})
}

// Created is a policy CheckCreate admitted, for Claim before its tenant's
// first placement decision.
type Created struct {
	policy Policy
	trust  Trust
}

// CheckCreate checks raw, the policy submitted with tenant's create, before
// anything is created: it must be tenant's epoch 1, signed by admin, the
// first admin's key, and admit enough nodes.
func (s *Service) CheckCreate(ctx context.Context, tenant string, raw []byte, admin crypto.PublicKey) (*Created, error) {
	if err := s.book.checkActive(); err != nil {
		return nil, err
	}
	p, err := Parse(raw)
	if err != nil {
		return nil, err
	}
	if p.Tenant != tenant {
		return nil, &TenantMismatchError{Tenant: tenant, Policy: p.Tenant}
	}
	if p.Epoch != 1 {
		return nil, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch}
	}
	tp, err := user.PublicKeySPKIThumbprint(admin)
	if err != nil {
		return nil, p.refuse(barrierinit.ReasonMalformedKey, err)
	}
	t := Trust{Anchors: barrierinit.Anchors{FirstAdmin: tp, At: s.now()}, Algorithms: s.algorithms}
	if err := s.admissible(ctx, p, t); err != nil {
		return nil, err
	}
	return &Created{policy: p, trust: t}, nil
}

// Claim records the policy CheckCreate admitted, before anything is placed
// for its tenant.
func (s *Service) Claim(ctx context.Context, c *Created) error {
	_, err := s.claim(ctx, c.policy, c.trust)
	return err
}

// CheckCreatePolicy is CheckCreate for a caller that keeps no policy type:
// it returns the claim to run before the tenant's first placement decision,
// and the release that takes the claimed record back when the create is
// undone.
func (s *Service) CheckCreatePolicy(ctx context.Context, tenant string, raw []byte, admin crypto.PublicKey) (claim, release func(context.Context) error, err error) {
	c, err := s.CheckCreate(ctx, tenant, raw, admin)
	if err != nil {
		return nil, nil, err
	}
	claim = func(ctx context.Context) error { return s.Claim(ctx, c) }
	release = func(ctx context.Context) error { return s.book.release(ctx, c.policy) }
	return claim, release, nil
}

// claim records p at epoch 1, reporting a tenant that already has a policy
// as the epoch conflict it is.
func (s *Service) claim(ctx context.Context, p Policy, t Trust) (Policy, error) {
	stored, err := s.book.claimRecord(ctx, p, t)
	if _, ok := errors.AsType[*PolicyExistsError](err); !ok {
		return stored, err
	}
	current, _, cerr := s.book.Current(ctx, p.Tenant, t)
	if cerr != nil {
		return Policy{}, cerr
	}
	return Policy{}, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch, Current: current.Epoch}
}

// admissible verifies p against t and counts the cluster's nodes it admits,
// by the selector, spread keys, named set and admission placement would judge
// them by once p is stored.
func (s *Service) admissible(ctx context.Context, p Policy, t Trust) error {
	if err := Verify(p, t); err != nil {
		return err
	}
	if s.members == nil {
		return nil
	}
	members, err := s.members(ctx)
	if err != nil {
		return err
	}
	admitted := 0
	for _, m := range members {
		refuse := func(reason RefusalReason, detail string, err error) error {
			return &NodeRefusedError{Tenant: p.Tenant, Node: m, Reason: reason, Detail: detail, Err: err}
		}
		if s.evaluator.admitUnder(ctx, p, m, refuse) == nil {
			admitted++
		}
	}
	// A seam asked with a dead context refuses every node: that is the
	// caller's deadline, not the policy.
	if err := ctx.Err(); err != nil {
		return err
	}
	if admitted < MinNodes {
		return &TooFewNodesError{Tenant: p.Tenant, Epoch: p.Epoch, Admitted: admitted, Needed: MinNodes}
	}
	return nil
}
