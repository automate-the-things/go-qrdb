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
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/internal/peerstanding"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// openVerbKeyPrefix starts every bucket key of the open verbs. No other key of
// the shared limiter starts with a NUL: rateLimitKey and methodRateLimitKey
// start with a normalized tenant, which is never empty.
const openVerbKeyPrefix = "\x00open-verb\x00"

// WithPeerStanding restricts a peer that standing holds as without standing to
// the open verbs: the permissions and methods openVerbs names, each up to its
// Policy. The limits are counted by the limiter WithRateLimiter installs, in
// buckets of their own. Without a limiter, or with a nil openVerbs, no verb is
// open. A nil standing, the default, restricts no one.
func WithPeerStanding(standing *peerstanding.Registry, openVerbs *ratelimit.Registry) Option {
	return func(m *AuthMiddleware) {
		m.peerStanding = standing
		m.openVerbs = openVerbs
	}
}

// peerWithoutStanding returns the thumbprint of the peer on ctx's connection
// and the refusal of its last judgment, when the registry holds one. A
// connection with no client certificate has no peer to hold.
//
// The peer is whoever is on the connection. For a forwarded request that is
// the forwarding node, whatever subject the request is made for.
func (m *AuthMiddleware) peerWithoutStanding(ctx context.Context) (string, peerstanding.Refusal, bool) {
	if m.peerStanding == nil {
		return "", peerstanding.Refusal{}, false
	}
	cert, err := verifiedPeerCertificate(auth.TLSStateFromContext(ctx))
	if err != nil || cert == nil {
		return "", peerstanding.Refusal{}, false
	}
	thumbprint := user.ComputeSPKIThumbprint(cert)
	refusal, without := m.peerStanding.WithoutStanding(thumbprint)
	return thumbprint, refusal, without
}

// checkPeerStanding is the open-verbs check of an authorized request. It asks
// no verifier: it reads the peer's last judgment. The caller has established
// that the decision granted the request.
func (m *AuthMiddleware) checkPeerStanding(ctx context.Context, identity *auth.Identity, perm permission.Permission) error {
	thumbprint, refusal, without := m.peerWithoutStanding(ctx)
	if !without {
		return nil
	}
	if identity == nil {
		identity = &auth.Identity{Subject: thumbprint}
	}
	return m.checkOpenVerb(ctx, rateLimitIdentity(identity), perm, refusal)
}

// checkPublicPeerStanding is the open-verbs check of a public call the source
// throttle admitted. The call was not authenticated, so the peer is counted,
// and a refusal audited, under its certificate's thumbprint: a source address
// would give a peer that moves a fresh bucket.
func (m *AuthMiddleware) checkPublicPeerStanding(ctx context.Context, perm permission.Permission) error {
	thumbprint, refusal, without := m.peerWithoutStanding(ctx)
	if !without {
		return nil
	}
	identity := &auth.Identity{Subject: thumbprint, TenantID: tenantid.Normalize("")}
	err := m.checkOpenVerb(ctx, identity, perm, refusal)
	if err == nil {
		return nil
	}
	if auditErr := m.auditDecision(ctx, identity, perm, err); auditErr != nil {
		return auditErr
	}
	return err
}

// checkOpenVerb admits a request of a peer without standing when a rule of the
// open verbs names its method or its permission. When both do, both limits
// apply, as they do for the ordinary rate limits. Over a limit it returns a
// *RateLimitedError; for any other verb it returns a
// *PeerAttestationRefusedError with the reason of the peer's last judgment.
// identity's tenant is normalized.
func (m *AuthMiddleware) checkOpenVerb(ctx context.Context, identity *auth.Identity, perm permission.Permission, refusal peerstanding.Refusal) error {
	// Only a call Admit is deciding carries its method.
	call, _ := admittedCall(ctx)
	methodPolicy, byMethod := m.openVerbs.LookupMethod(call.Method)
	permPolicy, byPermission := m.openVerbs.Lookup(perm)
	if m.limiter == nil || (!byMethod && !byPermission) {
		return m.refusePeerWithoutStanding(ctx, identity, perm, refusal)
	}
	if byMethod {
		key := openVerbKeyPrefix + methodRateLimitKey(identity.TenantID, identity.Subject, call.Method)
		if allowed, retryAfter := m.limiter.Allow(key, methodPolicy); !allowed {
			return &RateLimitedError{
				Permission: perm,
				Method:     call.Method,
				Subject:    identity.Subject,
				TenantID:   identity.TenantID,
				RetryAfter: retryAfter,
			}
		}
	}
	if byPermission {
		if allowed, retryAfter := m.limiter.Allow(openVerbKeyPrefix+rateLimitKey(identity, perm), permPolicy); !allowed {
			return &RateLimitedError{
				Permission: perm,
				Subject:    identity.Subject,
				TenantID:   identity.TenantID,
				RetryAfter: retryAfter,
			}
		}
	}
	return nil
}

// refusePeerWithoutStanding returns the refusal of a verb that is not open,
// logged and recorded as the attested-caller gate records its own. When the
// record cannot be written under a fail-closed audit policy it returns the
// *audit.GateError instead.
func (m *AuthMiddleware) refusePeerWithoutStanding(ctx context.Context, identity *auth.Identity, perm permission.Permission, refusal peerstanding.Refusal) error {
	refused := &PeerAttestationRefusedError{
		Subject:          identity.Subject,
		TenantID:         identity.TenantID,
		Permission:       perm,
		Reason:           PeerAttestationReason(refusal.Reason),
		SecurityRelevant: refusal.SecurityRelevant,
		Detail:           refusal.Detail,
	}
	level := slog.LevelWarn
	if refused.SecurityRelevant {
		level = slog.LevelError
	}
	slog.Log(ctx, level, "auth/middleware: peer without standing refused",
		"subject", refused.Subject,
		"tenant", refused.TenantID,
		"permission", perm.String(),
		"reason", string(refused.Reason),
		"security_relevant", refused.SecurityRelevant,
		"detail", refused.Detail,
	)
	if auditErr := m.auditPeerAttestation(ctx, refused); auditErr != nil {
		return auditErr
	}
	return refused
}
