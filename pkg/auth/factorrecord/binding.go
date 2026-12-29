// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

package factorrecord

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// bindingIDPrefix starts the ID of a factor a certificate binding wrote; the
// binding's thumbprint is the rest, so one key has one factor ID.
const bindingIDPrefix = "mtls-"

// MTLSBinding is a certificate binding whose key is to sign in by mtls.
type MTLSBinding struct {
	// Thumbprint is the unpadded base64url SHA-256 of the key's
	// SubjectPublicKeyInfo.
	Thumbprint string
	// NotAfter is when the binding expires; zero means it does not.
	NotAfter time.Time
}

// BindingsPlan is the factor side of one change of an account's certificate
// bindings: guards and writes for the batch that commits the change.
type BindingsPlan struct {
	// Guards names every record a decision of the plan was taken on, as read.
	Guards []kvstore.Guard
	// Writes is what the batch writes. It is empty when every factor the
	// change needs is already stored as it should be.
	Writes []kvstore.KV
	// Enrolled holds each factor the plan writes, new or with a new ExpiresAt.
	Enrolled []*auth.AuthFactor
	// Removed holds each factor the plan deletes.
	Removed []*auth.AuthFactor
}

// PlanMTLSBindings plans the mtls factors of userID for one change of its
// certificate bindings: each ensure binding has one active factor that expires
// with it, and each withdraw thumbprint has none. No thumbprint may be in both.
// The plan holds one guard on the factor set as read and, when it writes or
// deletes a factor, one write of the set one version later. It is nil when
// there is nothing to guard and nothing to write.
//
// A factor that already has the binding's expiry is guarded and not written; one
// with another expiry is rewritten with only ExpiresAt changed, whether or not
// it has expired at now. A withdrawn factor is deleted whether it is active,
// expired or revoked, and the last factor of the account is no exception: the
// binding's owner decides that, not the plan.
//
// The call returns *auth.FactorAlreadyExistsError when another account's or a
// revoked factor holds an ensured key, *auth.InvalidFactorError for a
// thumbprint in any form but MTLSBinding's, and *SetSealedError when the plan
// would write a sealed set.
func PlanMTLSBindings(ctx context.Context, r Reader, userID uint64, ensure []MTLSBinding, withdraw []string, now time.Time) (*BindingsPlan, error) {
	for {
		p := &bindingsPlanner{r: r, userID: userID, now: now, read: map[string][]byte{}, guarded: map[string]bool{}, planned: map[string]kvstore.KV{}}
		plan, err := p.run(ctx, ensure, withdraw)
		if !errors.Is(err, auth.ErrFactorAlreadyExists) {
			return plan, err
		}
		// The keys were read one after another and no batch will guard a
		// refusal, so it stands only when all of them held at one time: a
		// commit in between may have enrolled the account's own factor.
		moved, readErr := p.moved(ctx)
		if readErr != nil {
			return nil, readErr
		}
		if !moved {
			return nil, err
		}
	}
}

// run plans the whole change from the store as p reads it.
func (p *bindingsPlanner) run(ctx context.Context, ensure []MTLSBinding, withdraw []string) (*BindingsPlan, error) {
	for _, thumbprint := range withdraw {
		if err := p.withdraw(ctx, thumbprint); err != nil {
			return nil, err
		}
	}
	for _, b := range ensure {
		if err := p.ensure(ctx, b); err != nil {
			return nil, err
		}
	}
	return p.finish(ctx)
}

// bindingsPlanner builds one BindingsPlan. It reads each key once, guards it at
// most once on the value read, and reads its own planned writes back, so a key
// freed by a withdrawal is free for an enrollment of the same change.
type bindingsPlanner struct {
	r       Reader
	userID  uint64
	now     time.Time
	plan    BindingsPlan
	read    map[string][]byte
	guarded map[string]bool
	planned map[string]kvstore.KV
	order   []string
}

// get returns the value key will hold when the plan so far has been applied,
// or nil when it will hold none.
func (p *bindingsPlanner) get(ctx context.Context, key string) ([]byte, error) {
	if w, ok := p.planned[key]; ok {
		return w.Value, nil
	}
	if value, ok := p.read[key]; ok {
		return value, nil
	}
	value, err := p.r.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if len(value) == 0 {
		value = nil
	}
	p.read[key] = value
	return value, nil
}

// moved reports whether a key the planner read now holds another value.
func (p *bindingsPlanner) moved(ctx context.Context) (bool, error) {
	for key, was := range p.read {
		value, err := p.r.Get(ctx, key)
		if err != nil {
			return false, err
		}
		if !bytes.Equal(value, was) {
			return true, nil
		}
	}
	return false, nil
}

// guard reads key as get does and guards it on the value the store holds.
func (p *bindingsPlanner) guard(ctx context.Context, key string) ([]byte, error) {
	value, err := p.get(ctx, key)
	if err != nil {
		return nil, err
	}
	if !p.guarded[key] {
		p.guarded[key] = true
		p.plan.Guards = append(p.plan.Guards, kvstore.Guard{Key: key, Value: p.read[key]})
	}
	return value, nil
}

func (p *bindingsPlanner) write(w kvstore.KV) {
	if _, ok := p.planned[w.Key]; !ok {
		p.order = append(p.order, w.Key)
	}
	p.planned[w.Key] = w
}

// factor returns the factor stored under id, or nil when there is none.
func (p *bindingsPlanner) factor(ctx context.Context, id string) (*auth.AuthFactor, error) {
	key := PrimaryKey(id)
	raw, err := p.get(ctx, key)
	if err != nil || raw == nil {
		return nil, err
	}
	f := &auth.AuthFactor{}
	if err := json.Unmarshal(raw, f); err != nil {
		return nil, &SetDecodeError{Key: key, Err: err}
	}
	return f, nil
}

// withdraw plans the hard delete of the account's mtls factors for the key of
// thumbprint: the one the credential lookup names and the one a binding wrote.
func (p *bindingsPlanner) withdraw(ctx context.Context, thumbprint string) error {
	digest, err := spkiDigest(thumbprint)
	if err != nil {
		return err
	}
	owner, err := p.lookup(ctx, digest)
	if err != nil {
		return err
	}
	ids := []string{bindingIDPrefix + thumbprint}
	if owner != "" && owner != ids[0] {
		ids = append(ids, owner)
	}
	for _, id := range ids {
		f, err := p.factor(ctx, id)
		if err != nil {
			return err
		}
		if f == nil || !p.holds(f, digest) {
			continue
		}
		if _, err := p.guard(ctx, PrimaryKey(id)); err != nil {
			return err
		}
		p.write(kvstore.KV{Key: PrimaryKey(id), Delete: true})
		for _, key := range IndexKeys(f) {
			value, err := p.guard(ctx, key)
			if err != nil {
				return err
			}
			if string(value) == id {
				p.write(kvstore.KV{Key: key, Delete: true})
			}
		}
		p.plan.Removed = append(p.plan.Removed, f)
	}
	return nil
}

// ensure plans the factor of b: written when there is none, rewritten when it
// expires at another time than b.
func (p *bindingsPlanner) ensure(ctx context.Context, b MTLSBinding) error {
	digest, err := spkiDigest(b.Thumbprint)
	if err != nil {
		return err
	}
	var expires *time.Time
	if !b.NotAfter.IsZero() {
		at := b.NotAfter.UTC()
		expires = &at
	}
	owner, err := p.lookup(ctx, digest)
	if err != nil {
		return err
	}
	if owner != "" {
		f, err := p.factor(ctx, owner)
		if err != nil {
			return err
		}
		if f == nil || !p.holds(f, digest) || !f.IsActive() {
			return &auth.FactorAlreadyExistsError{Type: auth.AuthFactorMTLS, FactorID: owner}
		}
		if _, err := p.guard(ctx, PrimaryKey(owner)); err != nil {
			return err
		}
		if sameExpiry(f.ExpiresAt, expires) {
			return nil
		}
		// The index entries stay as they are, so they are guarded and not
		// written.
		for _, key := range IndexKeys(f) {
			if _, err := p.guard(ctx, key); err != nil {
				return err
			}
		}
		f.ExpiresAt = expires
		return p.enroll(f)
	}

	f := &auth.AuthFactor{
		ID:             bindingIDPrefix + b.Thumbprint,
		UserID:         p.userID,
		Type:           auth.AuthFactorMTLS,
		Credential:     digest,
		SPKICredential: digest,
		RegisteredAt:   p.now.UTC(),
		ExpiresAt:      expires,
	}
	for _, key := range append([]string{PrimaryKey(f.ID)}, IndexKeys(f)...) {
		value, err := p.guard(ctx, key)
		if err != nil {
			return err
		}
		if value != nil {
			return &auth.FactorAlreadyExistsError{Type: f.Type, FactorID: f.ID}
		}
	}
	if err := p.enroll(f); err != nil {
		return err
	}
	for _, key := range IndexKeys(f) {
		p.write(kvstore.KV{Key: key, Value: []byte(f.ID)})
	}
	return nil
}

// enroll writes f's primary record.
func (p *bindingsPlanner) enroll(f *auth.AuthFactor) error {
	data, err := json.Marshal(f)
	if err != nil {
		return &auth.InvalidFactorError{Reason: "marshal: " + err.Error()}
	}
	p.write(kvstore.KV{Key: PrimaryKey(f.ID), Value: data})
	p.plan.Enrolled = append(p.plan.Enrolled, f)
	return nil
}

// lookup returns the ID of the factor the mtls credential lookup names for
// digest, or "" when it names none.
func (p *bindingsPlanner) lookup(ctx context.Context, digest []byte) (string, error) {
	owner, err := p.get(ctx, LookupKey(auth.AuthFactorMTLS, digest))
	return string(owner), err
}

// holds reports whether f is an mtls factor of the account for digest's key.
func (p *bindingsPlanner) holds(f *auth.AuthFactor, digest []byte) bool {
	return f.UserID == p.userID && f.Type == auth.AuthFactorMTLS &&
		(bytes.Equal(f.SPKICredential, digest) || bytes.Equal(f.Credential, digest))
}

// finish adds the factor set to the plan: guarded as read and, when a factor
// key is written or deleted, written one version later.
func (p *bindingsPlanner) finish(ctx context.Context) (*BindingsPlan, error) {
	if len(p.plan.Guards) == 0 {
		return nil, nil
	}
	set, raw, err := ReadSet(ctx, p.r, p.userID)
	if err != nil {
		return nil, err
	}
	p.plan.Guards = append(p.plan.Guards, kvstore.Guard{Key: SetKey(p.userID), Value: raw})
	if len(p.order) == 0 {
		return &p.plan, nil
	}
	if set.Sealed {
		return nil, &SetSealedError{UserID: p.userID}
	}
	if err := LiveSet(ctx, p.r, p.userID, set, p.now); err != nil {
		return nil, err
	}
	for _, f := range p.plan.Removed {
		delete(set.Active, f.ID)
	}
	for _, f := range p.plan.Enrolled {
		set.Active[f.ID] = f.Type
	}
	next, err := advance(set)
	if err != nil {
		return nil, err
	}
	for _, key := range p.order {
		p.plan.Writes = append(p.plan.Writes, p.planned[key])
	}
	p.plan.Writes = append(p.plan.Writes, kvstore.KV{Key: SetKey(p.userID), Value: next})
	return &p.plan, nil
}

// sameExpiry reports whether two optional expiries are the same instant.
func sameExpiry(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.Equal(*b)
}

// spkiDigest decodes the thumbprint of a binding into the key's raw digest.
// Any spelling but the canonical one is refused, so two of them never plan two
// factors for one key.
func spkiDigest(thumbprint string) ([]byte, error) {
	digest, err := base64.RawURLEncoding.DecodeString(thumbprint)
	if err != nil || len(digest) != sha256.Size || base64.RawURLEncoding.EncodeToString(digest) != thumbprint {
		return nil, &auth.InvalidFactorError{Reason: "binding thumbprint is not an unpadded base64url SHA-256 digest"}
	}
	return digest, nil
}
