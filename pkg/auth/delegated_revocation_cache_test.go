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

package auth_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
)

// revocationStore is the replicated revocation state a node reads: a set of
// revoked serials. It answers only IsRevoked; the cache never asks it for
// anything else.
type revocationStore struct {
	cert.CertProvider

	mu      sync.Mutex
	revoked map[string]bool
}

func (s *revocationStore) IsRevoked(_ context.Context, serial string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.revoked[serial], nil
}

func (s *revocationStore) revoke(serial string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.revoked[serial] = true
}

// TestDelegation_RevocationRefusesNextCallUnderDefaultCacheTTL: with the
// production revocation cache at its default TTL, a delegation that has
// already authenticated -- so a not-revoked answer for its serial sits in
// the cache -- is refused on the very next call once its serial is revoked.
// An ordinary certificate keeps the cache window: the same cache still
// answers a cached not-revoked for it.
func TestDelegation_RevocationRefusesNextCallUnderDefaultCacheTTL(t *testing.T) {
	ctx := context.Background()
	store := &revocationStore{revoked: map[string]bool{}}
	cache := cert.NewRevocationCache(store, cert.DefaultRevocationCacheTTL)
	if cache.TTL() <= 0 {
		t.Fatalf("default revocation cache TTL = %v, want the nonzero default", cache.TTL())
	}

	d := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: "svc-billing", Scope: []string{string(permission.KVGet)}})
	a := d.NewAuthenticator(auth.WithRevocationChecker(cache))

	if _, err := a.Authenticate(d.Context(ctx)); err != nil {
		t.Fatalf("first call: %v", err)
	}
	serial := cert.FormatSerial(d.Certificate.SerialNumber)
	store.revoke(serial)

	// The cache still holds the not-revoked answer the first call stored:
	// the ordinary-certificate path would admit it inside the TTL.
	if revoked, err := cache.IsCertRevoked(ctx, d.Certificate); err != nil || revoked {
		t.Fatalf("cached answer = %v, %v; want the stale not-revoked answer the TTL keeps", revoked, err)
	}

	if _, err := a.Authenticate(d.Context(ctx)); !errors.Is(err, auth.ErrCertificateRevoked) {
		t.Fatalf("next call after revoke = %v, want ErrCertificateRevoked", err)
	}
	if _, err := a.VerifyDelegation(ctx, d.Certificate.Raw); !errors.Is(err, auth.ErrCertificateRevoked) {
		t.Fatalf("forwarded delegation after revoke = %v, want ErrCertificateRevoked", err)
	}
}

// embeddedChecker wraps a checker by embedding auth.RevocationChecker, which
// promotes IsCertRevoked only: the wrapped checker's IsCertRevokedUncached is
// hidden, so the wrapper can answer only from the cache.
type embeddedChecker struct {
	auth.RevocationChecker
}

// TestDelegation_WrappedCheckerWithoutUncachedIsRefused: a checker that
// cannot answer uncached is refused outright, even while its cached answer
// says not revoked and a fresh read says revoked; it never falls back to the
// cached answer. The unwrapped cache over the same store refuses the revoked
// serial on its next call.
func TestDelegation_WrappedCheckerWithoutUncachedIsRefused(t *testing.T) {
	ctx := context.Background()
	store := &revocationStore{revoked: map[string]bool{}}
	cache := cert.NewRevocationCache(store, cert.DefaultRevocationCacheTTL)
	d := authtest.NewDelegation(t, delegation.Grant{Tenant: "acme", Principal: "svc-billing", Scope: []string{string(permission.KVGet)}})

	// Warm the cache with a not-revoked answer, then revoke behind it.
	if revoked, err := cache.IsCertRevoked(ctx, d.Certificate); err != nil || revoked {
		t.Fatalf("warm cache = %v, %v; want not revoked", revoked, err)
	}
	store.revoke(cert.FormatSerial(d.Certificate.SerialNumber))
	if revoked, err := cache.IsCertRevoked(ctx, d.Certificate); err != nil || revoked {
		t.Fatalf("cached answer = %v, %v; want the stale not-revoked answer", revoked, err)
	}

	wrapped := d.NewAuthenticator(auth.WithRevocationChecker(embeddedChecker{cache}))
	for name, call := range map[string]func() (*auth.Identity, error){
		"presented": func() (*auth.Identity, error) { return wrapped.Authenticate(d.Context(ctx)) },
		"forwarded": func() (*auth.Identity, error) { return wrapped.VerifyDelegation(ctx, d.Certificate.Raw) },
	} {
		id, err := call()
		if id != nil {
			t.Fatalf("%s through the wrapper: identity = %+v, want nil", name, id)
		}
		var refused *auth.DelegationRefusedError
		if !errors.As(err, &refused) || refused.Reason != "revocation checker cannot answer uncached" {
			t.Fatalf("%s through the wrapper: err = %v, want DelegationRefusedError for a checker that cannot answer uncached", name, err)
		}
	}

	direct := d.NewAuthenticator(auth.WithRevocationChecker(cache))
	if _, err := direct.Authenticate(d.Context(ctx)); !errors.Is(err, auth.ErrCertificateRevoked) {
		t.Fatalf("unwrapped cache after revoke = %v, want ErrCertificateRevoked", err)
	}
}
