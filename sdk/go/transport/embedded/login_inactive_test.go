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

package embedded

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// countingVerifier accepts every proof and counts how often it was asked.
type countingVerifier struct {
	typ   transport.FactorType
	calls *atomic.Int32
}

func (v countingVerifier) Type() transport.FactorType { return v.typ }

func (v countingVerifier) Verify(context.Context, *auth.AuthFactor, transport.VerifyChallenge) (*transport.FactorUsage, error) {
	v.calls.Add(1)
	return &transport.FactorUsage{}, nil
}

// newInactiveLoginFixture enrols one fido2 factor for user 7 whose
// principal carries the given lifecycle and Active flag, with a verifier
// that would accept any proof.
func newInactiveLoginFixture(t *testing.T, lifecycle string, active bool) (*failClosedFixture, []byte, *atomic.Int32) {
	t.Helper()
	cred := sha256.Sum256([]byte("inactive-credential-" + lifecycle))
	factorSvc := newMemUserAuthFactorService()
	if err := factorSvc.Add(context.Background(), 7, &auth.AuthFactor{
		ID:         "factor-inactive",
		UserID:     7,
		Type:       auth.AuthFactorFIDO2,
		Credential: cred[:],
	}); err != nil {
		t.Fatalf("Add factor: %v", err)
	}
	lookup := &memUserLookup{principals: map[uint64]*auth.Principal{
		7: {ID: 7, Username: "alice", TenantID: "tenant-a", Active: active, Lifecycle: lifecycle},
	}}
	calls := &atomic.Int32{}
	issuer := newMemSessionIssuer()
	tr, err := New(newMockKVService(), &mockAdminService{},
		WithUserAuthFactorService(factorSvc),
		WithUserService(lookupUserService(lookup)),
		WithLoginResolver(auth.NewLoginResolver(factorSvc, lookup)),
		WithSessionIssuer(issuer),
		WithRoleService(newLoginRoleStore(t)),
		WithFactorVerifier(countingVerifier{typ: transport.FactorTypeFIDO2, calls: calls}),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return &failClosedFixture{tr: tr, issuer: issuer}, cred[:], calls
}

// TestFinishLogin_InactivePrincipal_Refused: a principal whose lifecycle
// does not permit a login is refused with the middleware's typed
// *authmw.UserDisabledError, before its proof is verified and before the
// session issuer is called, even with a valid factor and an accepting
// verifier (#1803).
func TestFinishLogin_InactivePrincipal_Refused(t *testing.T) {
	for _, lc := range []string{"disabled", "suspended", "pending", "deleting"} {
		t.Run(lc, func(t *testing.T) {
			f, cred, calls := newInactiveLoginFixture(t, lc, false)
			fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, testLoginProof)
			f.requireNoSession(t, fin, err)
			var disabled *authmw.UserDisabledError
			if !errors.As(err, &disabled) {
				t.Fatalf("err = %T %v, want *authmw.UserDisabledError", err, err)
			}
			if disabled.Lifecycle != lc || disabled.Username != "alice" || disabled.TenantID != "tenant-a" {
				t.Fatalf("UserDisabledError = %+v, want lifecycle %q for alice in tenant-a", disabled, lc)
			}
			if n := calls.Load(); n != 0 {
				t.Fatalf("verifier called %d time(s) for an inactive principal", n)
			}
		})
	}
}

// TestFinishLogin_ActivePrincipal_Issues is the control: the same fixture
// with an active principal issues a session.
func TestFinishLogin_ActivePrincipal_Issues(t *testing.T) {
	f, cred, calls := newInactiveLoginFixture(t, "active", true)
	fin, err := f.login(t, context.Background(), transport.FactorTypeFIDO2, cred, testLoginProof)
	if err != nil || fin == nil || fin.Bearer == "" {
		t.Fatalf("active principal login: fin=%+v err=%v", fin, err)
	}
	if n := calls.Load(); n != 1 {
		t.Fatalf("verifier called %d time(s), want 1", n)
	}
}
