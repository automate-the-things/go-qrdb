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

package service

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/factorrecord"
	"github.com/jeremyhahn/go-qrdb/pkg/dao"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// expiryHarness is a user store and a factor service over one store, the
// service reading the time from clock.
type expiryHarness struct {
	t     *testing.T
	kv    *kvstoretest.GuardedMemoryStore
	users user.UserServicer
	svc   *userAuthFactorService
	state *recordingUserState
	clock time.Time
}

func newExpiryHarness(t *testing.T) *expiryHarness {
	t.Helper()
	h := &expiryHarness{
		t:     t,
		kv:    kvstoretest.NewGuardedMemoryStore(),
		state: &recordingUserState{},
		clock: time.Now().UTC(),
	}
	users, err := user.NewStore(h.kv, dao.NewAtomicIncrementGenerator(1))
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	h.users = users
	svc, err := newUserAuthFactorService(UserAuthFactorServiceConfig{KV: h.kv, UserStateUpdater: h.state})
	if err != nil {
		t.Fatalf("newUserAuthFactorService: %v", err)
	}
	svc.nowFunc = func() time.Time { return h.clock }
	h.svc = svc
	return h
}

// bound creates an account whose certificate key, named after it, is bound
// until notAfter. It returns the account and the factor of the binding.
func (h *expiryHarness) bound(name string, notAfter time.Time) (uint64, *auth.AuthFactor) {
	h.t.Helper()
	u, err := h.users.CreateUser(h.t.Context(), &user.CreateUserRequest{Username: name, Email: name + "@example.com", TenantID: "acme"})
	if err != nil {
		h.t.Fatalf("CreateUser(%s): %v", name, err)
	}
	sum := sha256.Sum256([]byte(name))
	thumbprint := base64.RawURLEncoding.EncodeToString(sum[:])
	if _, err := h.users.AddCertBinding(h.t.Context(), u.ID, thumbprint, notAfter.Unix()); err != nil {
		h.t.Fatalf("AddCertBinding(%s): %v", name, err)
	}
	return u.ID, &auth.AuthFactor{ID: "mtls-" + thumbprint, UserID: u.ID, Type: auth.AuthFactorMTLS, Credential: sum[:], SPKICredential: sum[:]}
}

func (h *expiryHarness) enrollPIV(id string, userID uint64) {
	h.t.Helper()
	if err := h.svc.Add(h.t.Context(), userID, pivFactor(id, userID, []byte("piv-"+id))); err != nil {
		h.t.Fatalf("Add %s: %v", id, err)
	}
}

func sortedFactorIDs(factors []*auth.AuthFactor) []string {
	ids := make([]string, 0, len(factors))
	for _, f := range factors {
		ids = append(ids, f.ID)
	}
	slices.Sort(ids)
	return ids
}

// wantListed fails unless both listings of the account are exactly ids.
func (h *expiryHarness) wantListed(userID uint64, ids ...string) {
	h.t.Helper()
	slices.Sort(ids)
	strict, err := h.svc.ListStrict(h.t.Context(), userID)
	if err != nil || !slices.Equal(sortedFactorIDs(strict), ids) {
		h.t.Fatalf("ListStrict = %v, %v, want %v", sortedFactorIDs(strict), err, ids)
	}
	listed, err := h.svc.List(h.t.Context(), userID)
	if err != nil || !slices.Equal(sortedFactorIDs(listed), ids) {
		h.t.Fatalf("List = %v, %v, want %v", sortedFactorIDs(listed), err, ids)
	}
}

func (h *expiryHarness) wantActive(userID uint64, want bool) {
	h.t.Helper()
	got, err := h.svc.HasActiveFactor(h.t.Context(), userID)
	if err != nil || got != want {
		h.t.Fatalf("HasActiveFactor = %v, %v, want %v", got, err, want)
	}
}

func (h *expiryHarness) wantStored(factor *auth.AuthFactor, want bool) {
	h.t.Helper()
	keys := append([]string{factorrecord.PrimaryKey(factor.ID)}, factorrecord.IndexKeys(factor)...)
	for _, key := range keys {
		raw, err := h.kv.Get(h.t.Context(), key)
		if err != nil {
			h.t.Fatalf("Get %s: %v", key, err)
		}
		if got := len(raw) > 0; got != want {
			h.t.Fatalf("%s stored = %v, want %v", key, got, want)
		}
	}
}

// Expiry is a property of the record at the time of the call: nothing removes
// the factor, and every verb but Purge treats it as absent.
func TestFactorExpiry_ExpiredCertificateFactorIsAbsent(t *testing.T) {
	h := newExpiryHarness(t)
	ctx := t.Context()
	notAfter := time.Unix(h.clock.Add(time.Hour).Unix(), 0).UTC()
	a, certA := h.bound("a", notAfter)
	b, certB := h.bound("b", notAfter)
	h.enrollPIV("piv-a", a)

	h.wantListed(a, "piv-a", certA.ID)
	h.wantActive(b, true)

	h.clock = notAfter
	h.wantListed(a, "piv-a")

	for name, call := range map[string]func() error{
		"Get": func() error { _, err := h.svc.Get(ctx, certA.ID); return err },
		"LookupByCredentialKey": func() error {
			_, err := h.svc.LookupByCredentialKey(ctx, auth.AuthFactorMTLS, certA.SPKICredential)
			return err
		},
		"MarkUsed": func() error { return h.svc.MarkUsed(ctx, certA.ID, h.clock) },
		"Relabel":  func() error { return h.svc.Relabel(ctx, certA.ID, "laptop") },
		"Remove":   func() error { return h.svc.Remove(ctx, certA.ID, true) },
		"Delete":   func() error { return h.svc.Delete(ctx, certA.ID, true) },
		"Rotate":   func() error { return h.svc.Rotate(ctx, certA.ID, mtlsFactor("next", a, []byte("next"))) },
	} {
		var notFound *auth.FactorNotFoundError
		if err := call(); !errors.As(err, &notFound) {
			t.Errorf("%s of an expired factor = %v, want *auth.FactorNotFoundError", name, err)
		}
	}
	h.wantStored(certA, true)
	h.wantActive(b, false)

	var last *auth.LastFactorError
	if err := h.svc.Delete(ctx, "piv-a", false); !errors.As(err, &last) {
		t.Fatalf("Delete of the only factor left = %v, want *auth.LastFactorError", err)
	}
	next := mtlsFactor("second", a, []byte("second"))
	next.SPKICredential = []byte("spki-second")
	if _, err := h.svc.AddConditional(ctx, a, next, auth.FactorAddCondition{NoActiveOfType: true}); err != nil {
		t.Fatalf("AddConditional with no active mtls factor: %v", err)
	}
	h.wantListed(a, "piv-a", "second")
	h.wantStored(certA, true)

	if _, err := h.svc.Purge(ctx, b); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	h.wantStored(certB, false)
	if len(h.state.calls) != 0 {
		t.Fatalf("SetUserActive calls = %v, want none", h.state.calls)
	}
}

// Only a certificate binding dates a factor; the enrollment verbs refuse a
// caller's date and store nothing.
func TestFactorExpiry_EnrollmentTakesNoExpiry(t *testing.T) {
	h := newExpiryHarness(t)
	h.enrollPIV("piv", recordUser)
	at := h.clock.Add(time.Hour)
	dated := mtlsFactor("dated", recordUser, []byte("dated"))
	dated.ExpiresAt = &at
	for name, call := range map[string]func(context.Context) error{
		"Add":    func(ctx context.Context) error { return h.svc.Add(ctx, recordUser, dated) },
		"Rotate": func(ctx context.Context) error { return h.svc.Rotate(ctx, "piv", dated) },
	} {
		var invalid *auth.InvalidFactorError
		if err := call(t.Context()); !errors.As(err, &invalid) {
			t.Errorf("%s with an expiry = %v, want *auth.InvalidFactorError", name, err)
		}
	}
	h.wantListed(recordUser, "piv")
	keys, err := h.kv.List(t.Context(), "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if slices.ContainsFunc(keys, func(k string) bool { return strings.Contains(k, "dated") }) {
		t.Fatalf("a refused factor is stored: %v", keys)
	}
}

// The clock decides at each read and leaves no trace: a listing after the
// expiry does not withdraw the factor from one before it.
func TestFactorExpiry_ReadLeavesFactorStored(t *testing.T) {
	h := newExpiryHarness(t)
	start := h.clock
	notAfter := time.Unix(start.Add(time.Hour).Unix(), 0).UTC()
	c, cert := h.bound("c", notAfter)
	h.clock = notAfter
	h.wantListed(c)
	h.wantActive(c, false)
	h.clock = start
	h.wantListed(c, cert.ID)
	h.wantActive(c, true)
}

// A rotation reads the time more than once. A factor that expires between two
// of those reads is refused as absent, and nothing is replaced.
func TestFactorExpiry_FactorExpiresDuringRotation(t *testing.T) {
	const maxReads = 20
	for before := range maxReads {
		h := newExpiryHarness(t)
		start := h.clock
		notAfter := time.Unix(start.Add(time.Hour).Unix(), 0).UTC()
		a, cert := h.bound("a", notAfter)
		reads := 0
		h.svc.nowFunc = func() time.Time {
			reads++
			if reads > before {
				return notAfter
			}
			return start
		}
		next := mtlsFactor("next", a, []byte("next"))
		next.SPKICredential = []byte("spki-next")
		err := h.svc.Rotate(t.Context(), cert.ID, next)
		if err == nil {
			if before < 2 {
				t.Fatalf("Rotate succeeded with the factor expired at time read %d", before+1)
			}
			h.svc.nowFunc = func() time.Time { return start }
			old, err := h.svc.Get(t.Context(), cert.ID)
			if err != nil || old.RevokedAt == nil {
				t.Fatalf("the rotated factor = %+v, %v, want it revoked", old, err)
			}
			h.wantStored(next, true)
			return
		}
		var notFound *auth.FactorNotFoundError
		if !errors.As(err, &notFound) || notFound.FactorID != cert.ID {
			t.Fatalf("Rotate, expired at time read %d = %v, want *auth.FactorNotFoundError for %s", before+1, err, cert.ID)
		}
		h.wantStored(cert, true)
		h.wantStored(next, false)
	}
	t.Fatalf("Rotate still refused with %d time reads before the expiry", maxReads)
}
