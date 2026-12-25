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
	"encoding/json"

	"github.com/jeremyhahn/go-qrdb/pkg/barrierinit"
)

// Prefix is where policy records live in the system store, one per tenant:
// Prefix + tenant. Like the barrier init records beside it, a record holds
// only public fields. "__sys:" is an owner-enumerated namespace.
const Prefix = "__sys:cluster/placement-policy/"

// KV is the slice of the system store a Book needs: the replicated system
// shard, or the standalone node's own store. It is the barrier init Book's
// KV: Get must be a linearizable read and PutIf the existing guarded write,
// evaluated by the state machine, so two writers racing on one key cannot
// both win.
type KV = barrierinit.KV

// Book records tenants' placement policies. The record holds the current
// policy only: each epoch verifies on its own against the tenant's anchors,
// and the record's exact bytes are what a replica add is guarded on.
type Book struct {
	kv       KV
	required func() error
}

// NewBook returns a Book over kv. required returns nil once
// featuregate.ServingSetPlacement is activated and the refusal (the
// composer's *feature.NotActiveError) before; nil is a node that gates
// nothing -- a standalone node -- and is active from the start.
func NewBook(kv KV, required func() error) *Book {
	return &Book{kv: kv, required: required}
}

func (b *Book) checkActive() error {
	if b.required == nil {
		return nil
	}
	return b.required()
}

func recordKey(tenant string) string { return Prefix + tenant }

// Claim records p as its tenant's first policy, with a guarded
// create-if-absent: of two concurrent claims exactly one is stored, and the
// other gets *PolicyExistsError. p must verify against t at its issue time
// (Verify). A retry of the stored policy succeeds, however it was signed
// again and whenever it is retried; only a policy not yet stored must also
// have its signer certificate valid at t's acceptance time (verifyNew).
func (b *Book) Claim(ctx context.Context, p Policy, t Trust) error {
	_, err := b.claimRecord(ctx, p, t)
	return err
}

// claimRecord is Claim returning the record it stored or matched: on a
// retry signed again, the stored policy, with its own signature and issue
// time, not p.
func (b *Book) claimRecord(ctx context.Context, p Policy, t Trust) (Policy, error) {
	if err := b.checkActive(); err != nil {
		return Policy{}, err
	}
	if p.Epoch != 1 {
		return Policy{}, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch}
	}
	if err := Verify(p, t); err != nil {
		return Policy{}, err
	}
	if handled, current, err := b.claimed(ctx, p, t); handled {
		return current, err
	}
	if err := verifyNew(p, t); err != nil {
		return Policy{}, err
	}
	// Verify has bounded the encoding; Marshal refuses it again, as
	// *PolicyError, before the guarded write.
	raw, err := p.Marshal()
	if err != nil {
		return Policy{}, err
	}
	stored, err := b.kv.PutIf(ctx, recordKey(p.Tenant), nil, raw)
	if err != nil {
		return Policy{}, &StoreError{Op: "claim policy record", Err: err}
	}
	if stored {
		return p, nil
	}
	// Lost a race: succeed if the winner was this policy.
	if handled, current, err := b.claimed(ctx, p, t); handled {
		return current, err
	}
	return Policy{}, &PolicyExistsError{Tenant: p.Tenant}
}

// claimed reports whether p's tenant already has a policy, and Claim's
// answer when it does: the stored policy when it is p (storedMatch), else
// *PolicyExistsError or the read's error.
func (b *Book) claimed(ctx context.Context, p Policy, t Trust) (bool, Policy, error) {
	current, _, found, err := b.load(ctx, p.Tenant)
	if err != nil {
		return true, Policy{}, err
	}
	if !found {
		return false, Policy{}, nil
	}
	if match, err := storedMatch(current, p, t); err != nil || match {
		if err != nil {
			return true, Policy{}, err
		}
		return true, current, nil
	}
	return true, Policy{}, &PolicyExistsError{Tenant: p.Tenant}
}

// retried returns the stored policy when it is p, signed again
// (storedMatch), and true: a retry of a write already committed, which
// needs none of a new write's checks.
func (b *Book) retried(ctx context.Context, p Policy, t Trust) (Policy, bool, error) {
	current, _, found, err := b.load(ctx, p.Tenant)
	if err != nil || !found {
		return Policy{}, false, err
	}
	match, err := storedMatch(current, p, t)
	if err != nil || !match {
		return Policy{}, false, err
	}
	return current, true, nil
}

// Advance records p as the policy after its tenant's current one, with a
// guarded compare-and-set over the record read: a policy for any other epoch
// -- an older one among them -- or one that lost a race to a rival for the
// same epoch gets *EpochConflictError. p must verify against t at its issue
// time (Verify). A retry of the stored policy succeeds, however it was signed
// again and whenever it is retried; only a policy not yet stored must also
// have its signer certificate valid at t's acceptance time (verifyNew).
func (b *Book) Advance(ctx context.Context, p Policy, t Trust) error {
	_, err := b.advanceRecord(ctx, p, t)
	return err
}

// advanceRecord is Advance returning the record it stored or matched: on a
// retry signed again, the stored policy, not p.
func (b *Book) advanceRecord(ctx context.Context, p Policy, t Trust) (Policy, error) {
	if err := b.checkActive(); err != nil {
		return Policy{}, err
	}
	if p.Epoch < 2 {
		return Policy{}, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch}
	}
	if err := Verify(p, t); err != nil {
		return Policy{}, err
	}
	current, raw, found, err := b.load(ctx, p.Tenant)
	if err != nil {
		return Policy{}, err
	}
	if found {
		if match, err := storedMatch(current, p, t); err != nil || match {
			return matched(current, err)
		}
	}
	if !found || current.Epoch != p.Epoch-1 {
		return Policy{}, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch, Current: current.Epoch}
	}
	if err := verifyNew(p, t); err != nil {
		return Policy{}, err
	}
	next, err := p.Marshal()
	if err != nil {
		return Policy{}, err
	}
	stored, err := b.kv.PutIf(ctx, recordKey(p.Tenant), raw, next)
	if err != nil {
		return Policy{}, &StoreError{Op: "advance policy record", Err: err}
	}
	if stored {
		return p, nil
	}
	// Lost a race: report the epoch that won, or succeed if it was this one.
	if current, _, _, err = b.load(ctx, p.Tenant); err != nil {
		return Policy{}, err
	}
	if match, err := storedMatch(current, p, t); err != nil || match {
		return matched(current, err)
	}
	return Policy{}, &EpochConflictError{Tenant: p.Tenant, Epoch: p.Epoch, Current: current.Epoch}
}

// matched is storedMatch's answer as a write's: the stored record, or the
// error.
func matched(stored Policy, err error) (Policy, error) {
	if err != nil {
		return Policy{}, err
	}
	return stored, nil
}

// Current returns tenant's recorded policy, and false when the tenant has
// none: it keeps today's placement. The record is verified against t, the
// tenant's trust, at its issue time (Verify) before it is returned: a record
// whose node set, signer or signature was changed in the store, or whose
// algorithm the cluster no longer allows, is *CorruptRecordError wrapping
// the *PolicyError, never a policy placement follows.
func (b *Book) Current(ctx context.Context, tenant string, t Trust) (Policy, bool, error) {
	p, _, found, err := b.load(ctx, tenant)
	if err != nil || !found {
		return Policy{}, false, err
	}
	if err := Verify(p, t); err != nil {
		return Policy{}, false, &CorruptRecordError{Key: recordKey(tenant), Reason: "stored policy does not verify", Err: err}
	}
	return p, true, nil
}

// release takes back the record of p, the policy a tenant's create claimed,
// when that create is undone: the tenant's id may be created again, with
// another policy. A record that is not p, signed with p's signature, is left
// as it is.
func (b *Book) release(ctx context.Context, p Policy) error {
	current, raw, found, err := b.load(ctx, p.Tenant)
	if err != nil || !found {
		return err
	}
	if !samePolicy(current, p) || !bytes.Equal(current.Signature, p.Signature) {
		return nil
	}
	if _, err := b.kv.PutIf(ctx, recordKey(p.Tenant), raw, nil); err != nil {
		return &StoreError{Op: "release policy record", Err: err}
	}
	return nil
}

// load reads tenant's record: its policy and its exact stored bytes.
func (b *Book) load(ctx context.Context, tenant string) (Policy, []byte, bool, error) {
	key := recordKey(tenant)
	raw, found, err := b.kv.Get(ctx, key)
	if err != nil {
		return Policy{}, nil, false, &StoreError{Op: "read policy record", Err: err}
	}
	// An empty value is a released record (release): the guarded write reads
	// it as an absent key, so the tenant can claim again.
	if !found || len(raw) == 0 {
		return Policy{}, nil, false, nil
	}
	var p Policy
	if err := json.Unmarshal(raw, &p); err != nil {
		return Policy{}, nil, false, &CorruptRecordError{Key: key, Err: err}
	}
	if p.Tenant != tenant || p.Epoch == 0 {
		return Policy{}, nil, false, &CorruptRecordError{Key: key, Reason: "record is not the tenant's policy"}
	}
	return p, raw, true, nil
}

// samePolicy reports whether a and b state the same thing: every signed
// field, the signer's key and certificate among them, but the issue time,
// which records when a retry signed it again. The signature is not compared
// -- an ECDSA signer signs the same policy differently every call -- so both
// must already have verified (storedMatch).
func samePolicy(a, b Policy) bool {
	a.IssuedAt, b.IssuedAt = 0, 0
	return bytes.Equal(a.Message(), b.Message())
}

// storedMatch reports whether the stored policy is p, signed again: the same
// epoch and policy (samePolicy), with its own signature verifying against t.
// samePolicy ignores the signature, so a matching record whose signature does
// not verify is *CorruptRecordError: every reader refuses it, and a retry
// must not acknowledge it as stored.
func storedMatch(stored, p Policy, t Trust) (bool, error) {
	if stored.Epoch != p.Epoch || !samePolicy(stored, p) {
		return false, nil
	}
	if err := Verify(stored, t); err != nil {
		return false, &CorruptRecordError{Key: recordKey(p.Tenant), Reason: "stored policy does not verify", Err: err}
	}
	return true, nil
}
