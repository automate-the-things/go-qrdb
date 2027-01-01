// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package middleware

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

const (
	openPerm       = permission.KVPut
	openMethod     = "/test.v1.Enroll/Renew"
	closedMethod   = "/test.v1.Enroll/Other"
	openVerbBurst  = 2
	staleRefusalTx = "evidence age 6m0s exceeds 5m0s"
)

// slowPolicy admits burst calls and refills too slowly for a test to see.
func slowPolicy(burst int) ratelimit.Policy {
	return ratelimit.Policy{RatePerSecond: 0.0001, Burst: burst}
}

// standingFixture is a gateFixture whose middleware also holds a standing
// registry, with openPerm and openMethod open.
type standingFixture struct {
	*gateFixture
	standing   *peerstanding.Registry
	thumbprint string
}

func newStandingFixture(t *testing.T) *standingFixture {
	t.Helper()
	f := &standingFixture{gateFixture: newGateFixture(t), standing: peerstanding.NewRegistry()}
	f.thumbprint = user.ComputeSPKIThumbprint(f.cert.cert)
	open := ratelimit.NewRegistry()
	open.Register(openPerm, slowPolicy(openVerbBurst))
	open.RegisterMethod(openMethod, slowPolicy(openVerbBurst))
	limiter := ratelimit.NewTokenBucketLimiter()
	t.Cleanup(func() { _ = limiter.Close() })
	WithRateLimiter(limiter)(f.m)
	WithPeerStanding(f.standing, open)(f.m)
	return f
}

// loseStanding records a stale-evidence refusal for the fixture's peer.
func (f *standingFixture) loseStanding() {
	f.standing.SetStanding(f.thumbprint, &peerstanding.Refusal{Reason: peerstanding.ReasonEvidenceStale, Detail: staleRefusalTx})
}

func requireOpenVerbLimited(t *testing.T, err error, subject, tenantID, method string) {
	t.Helper()
	var limited *RateLimitedError
	if !errors.As(err, &limited) {
		t.Fatalf("err = %T(%v), want *RateLimitedError", err, err)
	}
	if limited.Subject != subject || limited.TenantID != tenantID || limited.Method != method || limited.RetryAfter <= 0 {
		t.Fatalf("limited = %+v, want %s/%s method %q with a retry delay", limited, tenantID, subject, method)
	}
}

// auditActions counts the recorded entries of one action and result.
func (f *standingFixture) auditActions(action, result string) int {
	n := 0
	for _, e := range f.audit.entries {
		if e.Action == action && string(e.Result) == result {
			n++
		}
	}
	return n
}

func TestAuthorize_PeerWithoutStanding_OpenVerbUpToItsLimit(t *testing.T) {
	t.Run("by permission, per identity", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		for i := range openVerbBurst {
			if err := f.m.authorize(f.ctx, f.identity, openPerm); err != nil {
				t.Fatalf("open verb, call %d: %v", i, err)
			}
		}
		requireOpenVerbLimited(t, f.m.authorize(f.ctx, f.identity, openPerm), f.subject, "acme", "")

		other := *f.identity
		other.Subject = "someone-else"
		if err := f.m.authorize(f.ctx, &other, openPerm); err != nil {
			t.Fatalf("another identity shares the exhausted bucket: %v", err)
		}
		if f.verifier.callCount() != 0 {
			t.Fatal("the open-verbs check asked the verifier")
		}
	})

	t.Run("by method", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		call := Call{Method: openMethod, Transport: TransportGRPC, Permission: permission.KVDelete}
		for i := range openVerbBurst {
			if err := f.m.Admit(f.ctx, call); err != nil {
				t.Fatalf("open method, call %d: %v", i, err)
			}
		}
		requireOpenVerbLimited(t, f.m.Admit(f.ctx, call), f.subject, "acme", openMethod)
	})

	t.Run("in buckets of their own", func(t *testing.T) {
		f := newStandingFixture(t)
		ordinary := ratelimit.NewRegistry()
		ordinary.Register(openPerm, slowPolicy(2*openVerbBurst))
		WithRateLimitPolicies(ordinary)(f.m)
		// Spent with standing, these leave the open-verb bucket full.
		for range openVerbBurst {
			if err := f.m.authorize(f.ctx, f.identity, openPerm); err != nil {
				t.Fatalf("with standing: %v", err)
			}
		}
		f.loseStanding()
		for i := range openVerbBurst {
			if err := f.m.authorize(f.ctx, f.identity, openPerm); err != nil {
				t.Fatalf("without standing, call %d: %v", i, err)
			}
		}
	})

	t.Run("a verb the decision denies is not opened", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		f.authz.err = auth.ErrUnauthorized
		if err := f.m.authorize(f.ctx, f.identity, openPerm); !errors.Is(err, auth.ErrUnauthorized) {
			t.Fatalf("err = %v, want ErrUnauthorized", err)
		}
	})

	t.Run("a guarded verb still needs the gate's verdict", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		open := ratelimit.NewRegistry()
		open.Register(gatedPerm, slowPolicy(openVerbBurst))
		WithPeerStanding(f.standing, open)(f.m)
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, gatedPerm), f.subject, PeerAttestationNoEvidence, false)
	})
}

func TestAuthorize_PeerWithoutStanding_OtherVerbRefused(t *testing.T) {
	t.Run("with the reason of the last verdict, audited", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		refusal := requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, permission.KVDelete), f.subject, PeerAttestationEvidenceStale, false)
		if refusal.Detail != staleRefusalTx {
			t.Fatalf("detail = %q, want the last verdict's", refusal.Detail)
		}
		if n := f.auditActions(peerAttestationAuditAction, string(audit.ResultDenied)); n != 1 {
			t.Fatalf("%d denied %s records, want 1", n, peerAttestationAuditAction)
		}
	})

	t.Run("a security-relevant refusal stays one", func(t *testing.T) {
		f := newStandingFixture(t)
		f.standing.SetStanding(f.thumbprint, &peerstanding.Refusal{Reason: peerstanding.ReasonStateRejected, SecurityRelevant: true})
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, permission.KVDelete), f.subject, PeerAttestationStateRejected, true)
	})

	t.Run("a method no rule names", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		err := f.m.Admit(f.ctx, Call{Method: closedMethod, Transport: TransportGRPC, Permission: permission.KVDelete})
		requirePeerRefusal(t, err, f.subject, PeerAttestationEvidenceStale, false)
	})

	t.Run("a verb behind the identity sentinel", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, permission.IdentityGated), f.subject, PeerAttestationEvidenceStale, false)
		if f.verifier.callCount() != 0 {
			t.Fatal("the verifier was asked about a peer already refused")
		}
	})

	t.Run("a request the peer forwards for someone else", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		forwarded := *f.identity
		forwarded.Metadata = map[string]string{authSourceMetadataKey: authSourceOnBehalf}
		requirePeerRefusal(t, f.m.authorize(f.ctx, &forwarded, permission.KVDelete), f.subject, PeerAttestationEvidenceStale, false)
	})

	t.Run("every verb when none can be limited", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		WithRateLimiter(nil)(f.m)
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, openPerm), f.subject, PeerAttestationEvidenceStale, false)
	})

	t.Run("every verb when none is named", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		WithPeerStanding(f.standing, nil)(f.m)
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, openPerm), f.subject, PeerAttestationEvidenceStale, false)
	})

	t.Run("a refusal that cannot be recorded", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		f.audit.err = errors.New("audit sink down")
		var gateErr *audit.GateError
		if err := f.m.authorize(f.ctx, f.identity, permission.KVDelete); !errors.As(err, &gateErr) {
			t.Fatalf("err = %T(%v), want *audit.GateError", err, err)
		}
	})
}

func TestAuthorize_PeerWithStanding_Unchanged(t *testing.T) {
	// More calls than an open verb's limit admits, on an open and a closed verb.
	admitsAll := func(t *testing.T, f *standingFixture, ctx context.Context) {
		t.Helper()
		for range openVerbBurst + 1 {
			for _, perm := range []permission.Permission{openPerm, permission.KVDelete} {
				if err := f.m.authorize(ctx, f.identity, perm); err != nil {
					t.Fatalf("authorize %s: %v", perm, err)
				}
			}
		}
		if n := f.auditActions(peerAttestationAuditAction, string(audit.ResultDenied)); n != 0 {
			t.Fatalf("%d attestation refusals recorded, want none", n)
		}
	}

	t.Run("a peer never judged", func(t *testing.T) {
		f := newStandingFixture(t)
		admitsAll(t, f, f.ctx)
	})
	t.Run("a peer whose standing returned", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		f.standing.SetStanding(f.thumbprint, nil)
		admitsAll(t, f, f.ctx)
	})
	t.Run("another peer without standing", func(t *testing.T) {
		f := newStandingFixture(t)
		f.standing.SetStanding("another-peer", &peerstanding.Refusal{Reason: peerstanding.ReasonNoEvidence})
		admitsAll(t, f, f.ctx)
	})
	t.Run("a connection with no peer certificate", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		admitsAll(t, f, auth.WithTLSState(f.ctx, nil))
	})
	t.Run("no registry given", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		WithPeerStanding(nil, nil)(f.m)
		admitsAll(t, f, f.ctx)
	})
	t.Run("the request gate still judges", func(t *testing.T) {
		f := newStandingFixture(t)
		requirePeerRefusal(t, f.m.authorize(f.ctx, f.identity, gatedPerm), f.subject, PeerAttestationNoEvidence, false)
		f.attest()
		if err := f.m.authorize(f.ctx, f.identity, gatedPerm); err != nil {
			t.Fatalf("attested peer refused: %v", err)
		}
	})
}

func TestAdmit_PeerWithoutStanding_PublicVerb(t *testing.T) {
	// A public call carries the connection's peer and no identity.
	public := func(method string, perm permission.Permission, source string) Call {
		return Call{Method: method, Transport: TransportGRPC, Permission: perm, Public: true, Source: source}
	}

	t.Run("open, counted per peer and not per source", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		ctx := mtlsContext(f.cert)
		for _, source := range []string{"192.0.2.1:1000", "192.0.2.2:1000"} {
			if err := f.m.Admit(ctx, public(openMethod, "", source)); err != nil {
				t.Fatalf("open public verb from %s: %v", source, err)
			}
		}
		err := f.m.Admit(ctx, public(openMethod, "", "192.0.2.3:1000"))
		requireOpenVerbLimited(t, err, f.thumbprint, tenantid.System, openMethod)
	})

	t.Run("open by its permission", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		if err := f.m.Admit(mtlsContext(f.cert), public(closedMethod, openPerm, "192.0.2.1:1000")); err != nil {
			t.Fatalf("open public verb: %v", err)
		}
	})

	t.Run("not open", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		err := f.m.Admit(mtlsContext(f.cert), public(closedMethod, permission.AdminHealth, "192.0.2.1:1000"))
		var refusal *PeerAttestationRefusedError
		if !errors.As(err, &refusal) {
			t.Fatalf("err = %T(%v), want *PeerAttestationRefusedError", err, err)
		}
		if refusal.Reason != PeerAttestationEvidenceStale || refusal.Subject != f.thumbprint {
			t.Fatalf("refusal = %+v, want the last verdict's reason for the peer", refusal)
		}
		if n := f.auditActions(peerAttestationAuditAction, string(audit.ResultDenied)); n != 1 {
			t.Fatalf("%d denied %s records, want 1", n, peerAttestationAuditAction)
		}
	})

	t.Run("a refusal that cannot be recorded", func(t *testing.T) {
		f := newStandingFixture(t)
		f.loseStanding()
		f.audit.err = errors.New("audit sink down")
		var gateErr *audit.GateError
		if err := f.m.Admit(mtlsContext(f.cert), public(closedMethod, permission.AdminHealth, "192.0.2.1:1000")); !errors.As(err, &gateErr) {
			t.Fatalf("err = %T(%v), want *audit.GateError", err, err)
		}
	})

	t.Run("a peer with standing, and a caller with no certificate", func(t *testing.T) {
		f := newStandingFixture(t)
		if err := f.m.Admit(mtlsContext(f.cert), public(closedMethod, permission.AdminHealth, "192.0.2.1:1000")); err != nil {
			t.Fatalf("peer with standing: %v", err)
		}
		f.loseStanding()
		if err := f.m.Admit(context.Background(), public(closedMethod, permission.AdminHealth, "192.0.2.1:1000")); err != nil {
			t.Fatalf("no certificate: %v", err)
		}
	})
}
