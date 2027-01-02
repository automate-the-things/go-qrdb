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
	"crypto/rand"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// MissingLoginResolverError is returned when LoginClient is invoked
// without an injected auth.LoginResolver.
type MissingLoginResolverError struct{}

// Error returns a human-readable description.
func (e *MissingLoginResolverError) Error() string {
	return "embedded: login resolver is not configured"
}

// MissingUserServiceError is returned by LoginClient when the embedded
// transport was constructed without WithUserService: FinishLogin cannot decide
// the account's authentication-method policy without it, and BeginLogin cannot
// resolve the hint of a login whose challenge needs the account's factors.
type MissingUserServiceError struct{}

// Error returns a human-readable description.
func (e *MissingUserServiceError) Error() string {
	return "embedded: user service is not configured"
}

// MissingSessionIssuerError is returned when LoginClient.FinishLogin,
// LoginClient.Refresh, LoginClient.ResolveIdentity, LoginClient.Logout or
// SessionClient is invoked without an injected SessionIssuer.
type MissingSessionIssuerError struct{}

// Error returns a human-readable description.
func (e *MissingSessionIssuerError) Error() string {
	return "embedded: session issuer is not configured"
}

// HydratorTenantOwnerMismatchError refuses a login whose configured
// IdentityHydrator set auth.Identity.TenantOwner to a value role.IsTenantOwner
// does not decide for the identity it returned. Either the hydrator breaks the
// IdentityHydrator contract, or the principal's roles changed between its read
// and FinishLogin's; a new login is decided afresh.
type HydratorTenantOwnerMismatchError struct {
	TenantID string
	Hydrated bool
}

// Error returns a human-readable description.
func (e *HydratorTenantOwnerMismatchError) Error() string {
	return "embedded: identity hydrator set TenantOwner " + strconv.FormatBool(e.Hydrated) +
		" for tenant " + strconv.Quote(e.TenantID) + "; the role store decides " + strconv.FormatBool(!e.Hydrated)
}

// SessionIssuer mints, refreshes, resolves, and revokes sessions. The
// issuer owns the sessions and their refresh credentials: qrdb itself has
// no session store and no refresh store; the issuer typically lives in the
// surrounding daemon (quicbaas in production, an in-mem stub in tests).
//
// Implementations MUST be safe for concurrent use and MUST treat
// missing / expired bearers and refresh tokens as InvalidBearerError.
type SessionIssuer interface {
	// Issue mints a session for the given identity. A nil error comes with
	// a non-nil session whose Bearer is not empty; RefreshToken is
	// optional.
	Issue(ctx context.Context, identity *auth.Identity) (*transport.Session, error)

	// Refresh returns the new session for a refresh token this issuer
	// minted, under the same contract as Issue, or
	// transport.InvalidBearerError when the token is unknown / expired /
	// revoked. An issuer that mints no refresh credentials returns that
	// error for every token. Whether the old bearer and the old refresh
	// token stay valid is the issuer's policy: qrdb neither reads nor
	// records it.
	Refresh(ctx context.Context, refreshToken string) (*transport.Session, error)

	// Resolve returns the identity bound to the given bearer or
	// transport.InvalidBearerError when the bearer is unknown / expired
	// / revoked.
	Resolve(ctx context.Context, bearer string) (*auth.Identity, error)

	// Revoke invalidates the bearer.
	Revoke(ctx context.Context, bearer string) error
}

// IdentityHydrator translates a resolved auth.Principal + auth.AuthFactor
// pair into a full auth.Identity ready to be issued as a bearer. The
// hydrator is responsible for assembling the role set and any
// implementation-specific metadata. It does not name the account: once it
// returns, FinishLogin binds the identity to the resolved principal with
// auth.Identity.BindUser, so the Subject is always the immutable user id
// whatever the hydrator set. A default implementation (the principal's
// Roles and factor metadata) is supplied when none is configured — see
// defaultIdentityHydrator.
//
// Every implementation sets auth.Identity.TenantOwner, and sets it only
// from role.IsTenantOwner over the identity it returns, after its role set
// and TenantID are final; it returns IsTenantOwner's error rather than
// guess. FinishLogin enforces this for a hydrator given by
// WithIdentityHydrator: it decides role.IsTenantOwner again over the
// transport's role service (WithRoleService) and refuses the login, with
// that call's error or a *HydratorTenantOwnerMismatchError, unless the two
// agree. The value reaches the caller as transport.Identity.TenantOwner. It
// must never be derived from Metadata, a role name, or anything the caller
// supplied.
type IdentityHydrator interface {
	// Hydrate produces an *auth.Identity ready to be wrapped in a
	// bearer. Implementations may return a typed error to abort login
	// (e.g. principal lacks any roles).
	Hydrate(ctx context.Context, principal *auth.Principal, factor *auth.AuthFactor) (*auth.Identity, error)
}

// defaultIdentityHydrator is the trivial fallback that builds an
// Identity directly from the principal's fields. It is used when the
// embedded transport is constructed without WithIdentityHydrator.
//
// roles is the role store TenantOwner is resolved against (the transport's
// WithRoleService). Without one the hydrator refuses rather than issue an
// identity whose TenantOwner it could not decide.
type defaultIdentityHydrator struct {
	roles role.NameResolver
}

// Hydrate implements IdentityHydrator using the principal's own fields,
// deciding TenantOwner through role.IsTenantOwner.
func (d *defaultIdentityHydrator) Hydrate(ctx context.Context, principal *auth.Principal, factor *auth.AuthFactor) (*auth.Identity, error) {
	if principal == nil {
		return nil, &auth.InvalidFactorError{Reason: "principal is nil"}
	}
	roles := append([]string(nil), principal.Roles...)
	meta := map[string]string{}
	if factor != nil {
		meta["factor_id"] = factor.ID
		meta["factor_type"] = string(factor.Type)
	}
	identity := &auth.Identity{
		TenantID: principal.TenantID,
		Roles:    roles,
		Metadata: meta,
	}
	owner, err := role.IsTenantOwner(ctx, d.roles, identity)
	if err != nil {
		return nil, err
	}
	identity.TenantOwner = owner
	return identity, nil
}

// loginSessionStore tracks open BeginLogin attempts so FinishLogin can
// validate the SessionID + Nonce pair. The store is process-local and
// in-memory — login sessions are short-lived (default 5 min) and don't
// need cross-process replication.
// checkHydratedTenantOwner enforces the IdentityHydrator contract on the
// identity a configured hydrator returned: its TenantOwner must be what
// role.IsTenantOwner decides over the transport's role service. A role-store
// error, a missing role service included, is returned as is; a mismatch is a
// *HydratorTenantOwnerMismatchError. Either refuses the login, so no bearer
// carries an ownership the role store does not grant, or lacks one it does.
func checkHydratedTenantOwner(ctx context.Context, roles role.NameResolver, identity *auth.Identity) error {
	owner, err := role.IsTenantOwner(ctx, roles, identity)
	if err != nil {
		return err
	}
	if owner != identity.TenantOwner {
		return &HydratorTenantOwnerMismatchError{TenantID: identity.TenantID, Hydrated: identity.TenantOwner}
	}
	return nil
}

type loginSessionStore struct {
	mu       sync.Mutex
	sessions map[string]*loginSessionEntry
}

// loginSessionEntry is one open login attempt.
type loginSessionEntry struct {
	id        string
	factorTyp transport.FactorType
	nonce     []byte
	hint      string
	tenantID  string
	metadata  map[string]string
	expiresAt time.Time
}

func newLoginSessionStore() *loginSessionStore {
	return &loginSessionStore{sessions: make(map[string]*loginSessionEntry)}
}

func (s *loginSessionStore) put(entry *loginSessionEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sessions[entry.id] = entry
}

// take removes and returns the entry; returns nil when absent.
func (s *loginSessionStore) take(id string) *loginSessionEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.sessions[id]
	if !ok {
		return nil
	}
	delete(s.sessions, id)
	return e
}

// loginNonceLen is the length of the BeginLogin server nonce. 32 bytes
// matches the canonical lookup key length for mtls/piv factors and
// gives 256 bits of randomness — adequate for replay defence.
const loginNonceLen = 32

// loginSessionTTL is the default validity window for an open login
// attempt. Five minutes is the convention used elsewhere in qrdb's
// challenge / verify dance.
const loginSessionTTL = 5 * time.Minute

// loginClient is the embedded implementation of transport.LoginClient.
type loginClient struct {
	transport *Transport
}

// Compile-time interface assertion.
var _ transport.LoginClient = (*loginClient)(nil)

// identityToTransport projects the domain Identity into the SDK shape.
func identityToTransport(id *auth.Identity) *transport.Identity {
	if id == nil {
		return nil
	}
	roles := append([]string(nil), id.Roles...)
	var meta map[string]string
	if len(id.Metadata) > 0 {
		meta = make(map[string]string, len(id.Metadata))
		for k, v := range id.Metadata {
			meta[k] = v
		}
	}
	return &transport.Identity{
		Subject:     id.Subject,
		TenantID:    id.TenantID,
		Roles:       roles,
		TenantOwner: id.TenantOwner,
		Metadata:    meta,
	}
}

// mergeLoginMetadata combines the challenge metadata stored at BeginLogin
// with the per-request metadata supplied at FinishLogin. Request values win
// on key conflicts so the client supplies the live proof data (assertion,
// client data) while the server-issued challenge context (e.g. a WebAuthn
// session id) is preserved.
func mergeLoginMetadata(stored, req map[string]string) map[string]string {
	if len(stored) == 0 && len(req) == 0 {
		return nil
	}
	out := make(map[string]string, len(stored)+len(req))
	for k, v := range stored {
		out[k] = v
	}
	for k, v := range req {
		out[k] = v
	}
	return out
}

// ResolveIdentity returns the identity bound to the given session
// token. Delegates to the configured SessionIssuer.
func (c *loginClient) ResolveIdentity(ctx context.Context, sessionToken string) (*transport.Identity, error) {
	if err := c.transport.admitLogin(ctx, "LoginClient.ResolveIdentity"); err != nil {
		return nil, err
	}
	if c.transport.sessionIssuer == nil {
		return nil, &MissingSessionIssuerError{}
	}
	if sessionToken == "" {
		return nil, &transport.InvalidBearerError{Reason: "empty bearer"}
	}
	id, err := c.transport.sessionIssuer.Resolve(ctx, sessionToken)
	if err != nil {
		return nil, err
	}
	return identityToTransport(id), nil
}

// BeginLogin opens a login attempt and returns a server-issued nonce.
func (c *loginClient) BeginLogin(ctx context.Context, req transport.BeginLoginRequest) (*transport.BeginLoginResponse, error) {
	if err := c.transport.admitLogin(ctx, "LoginClient.BeginLogin"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !req.Type.IsValid() {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(req.Type)}
	}
	// A TENANT-WIDE throttle, not a per-hint one: req.Hint is
	// caller-supplied and unverified at this point (BeginLogin runs before
	// any proof is checked), so keying on it would let an attacker pick a
	// fresh, unthrottled bucket for every nonce request by varying the
	// hint. "begin-login" is a fixed principal shared by every attempt in
	// the tenant, which is what makes this a defense against RAW
	// volumetric nonce/challenge-issuance spam -- FinishLogin's own check,
	// keyed by the RESOLVED principal, remains the defense against
	// repeated guesses against one account.
	//
	// permission.LoginBeginAttempt, not UserAuthFactorsLogin: the two
	// throttles are different threat models (volumetric challenge-issuance
	// spam here vs. per-account brute force at FinishLogin) that need
	// independently tunable ratelimit.Policy values. Sharing one Permission
	// key would force one Policy to govern both bucket shapes; see
	// permission.LoginBeginAttempt's doc comment for the collision that
	// surfaced when this used UserAuthFactorsLogin.
	if c.transport.authMW != nil {
		if err := c.transport.authMW.CheckLoginRateLimit(ctx, req.TenantID, "begin-login", permission.LoginBeginAttempt); err != nil {
			return nil, err
		}
	}
	now := c.transport.nowFunc()

	var (
		challenge []byte
		metadata  map[string]string
		expiresAt = now.Add(loginSessionTTL)
	)
	// When the registered authenticator can issue a method-specific,
	// tenant-scoped challenge (e.g. a WebAuthn RP-bound options blob), use
	// it; otherwise fall back to a generic random server nonce.
	if v := c.transport.factorVerifier(req.Type); v != nil {
		if ch, ok := v.(FactorChallenger); ok {
			factors, err := c.challengeFactors(ctx, req)
			if err != nil {
				return nil, err
			}
			issued, meta, exp, err := ch.BeginChallenge(ctx, transport.LoginChallengeRequest{
				TenantID: req.TenantID,
				Type:     req.Type,
				Hint:     req.Hint,
				Factors:  factors,
			})
			if err != nil {
				return nil, err
			}
			challenge, metadata = issued, meta
			if !exp.IsZero() {
				expiresAt = exp
			}
		}
	}
	if challenge == nil {
		challenge = make([]byte, loginNonceLen)
		if _, err := rand.Read(challenge); err != nil {
			return nil, err
		}
	}

	entry := &loginSessionEntry{
		id:        uuid.NewString(),
		factorTyp: req.Type,
		nonce:     challenge,
		hint:      req.Hint,
		tenantID:  req.TenantID,
		metadata:  metadata,
		expiresAt: expiresAt,
	}
	c.transport.loginSessions.put(entry)
	return &transport.BeginLoginResponse{
		SessionID:         entry.id,
		Nonce:             append([]byte(nil), challenge...),
		ChallengeMetadata: metadata,
		ExpiresAt:         entry.expiresAt,
	}, nil
}

// challengeFactors returns the active factors of req.Type the account req.Hint
// names holds in req.TenantID, for the challenger of that type.
//
// The list is empty in exactly these cases: no hint, a hint that names no
// account, an account that may not authenticate, no active factor of the type.
// Every other outcome is an error, returned as it is: an account or a factor
// set that could not be read must never look like an account without factors.
// For the same reason the listing is the strict one, which fails on a record it
// cannot read or decode instead of leaving it out.
func (c *loginClient) challengeFactors(ctx context.Context, req transport.BeginLoginRequest) ([]transport.Factor, error) {
	if req.Hint == "" {
		return nil, nil
	}
	// Both services are checked before the first read, so a transport that is
	// missing one refuses every hint alike.
	users := c.transport.userSvc
	if users == nil {
		return nil, &MissingUserServiceError{}
	}
	lister, ok := c.transport.userAuthFactorSvc.(service.StrictUserAuthFactorLister)
	if !ok {
		return nil, &MissingUserAuthFactorServiceError{}
	}

	// The login's own tenant, never one the caller's context carries: the
	// endpoint is unauthenticated. An empty one binds the system tenant, as
	// it does in FinishLogin.
	tctx := sdk.ContextWithTenant(ctx, req.TenantID)
	tenantID := tenant.FromContext(tctx)
	account, err := users.GetUserByEmail(tctx, tenantID, req.Hint)
	var notFound *user.UserNotFoundError
	if errors.As(err, &notFound) {
		account, err = users.GetUserByUsername(tctx, tenantID, req.Hint)
	}
	if errors.As(err, &notFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !account.CanAuthenticate() {
		return nil, nil
	}

	enrolled, err := lister.ListStrict(tctx, account.ID)
	if err != nil {
		return nil, err
	}
	want := factorTypeToDomain(req.Type)
	var out []transport.Factor
	for _, f := range enrolled {
		if f.IsActive() && f.Type == want {
			out = append(out, factorToTransport(f))
		}
	}
	return out, nil
}

// loginAuthMethods maps a login factor type to the method token an account's
// authentication-method policy (user.User.AuthMethods) names it by.
var loginAuthMethods = map[transport.FactorType]string{
	transport.FactorTypeMTLS:   auth.MethodMTLS,
	transport.FactorTypePIV:    auth.MethodPIV,
	transport.FactorTypeFIDO2:  auth.MethodWebAuthn,
	transport.FactorTypePKCS11: auth.MethodPKCS11,
}

// checkLoginMethod refuses the login of the account userID when its
// authentication-method policy does not permit the method factorType is
// presented through. It is the rule the auth middleware applies to a request
// (authmw.CheckAuthMethod), so *authmw.AuthMethodNotPermittedError is the
// refusal of both. An account that cannot be read refuses the login with that
// error: the policy is then unknown, not empty.
func (c *loginClient) checkLoginMethod(ctx context.Context, userID uint64, factorType transport.FactorType) error {
	if c.transport.userSvc == nil {
		return &MissingUserServiceError{}
	}
	account, err := c.transport.userSvc.GetUser(ctx, userID)
	if err != nil {
		return err
	}
	if account == nil {
		return &user.UserNotFoundError{ID: userID}
	}
	return authmw.CheckAuthMethod(account, loginAuthMethods[factorType])
}

// FinishLogin consumes the open login attempt, resolves the (Type,
// LookupKey) tuple to a user, verifies the proof, holds the account to its
// authentication-method policy, mints a bearer, and returns the resolved
// identity.
func (c *loginClient) FinishLogin(ctx context.Context, req transport.FinishLoginRequest) (*transport.FinishLoginResponse, error) {
	if err := c.transport.admitLogin(ctx, "LoginClient.FinishLogin"); err != nil {
		return nil, err
	}
	if c.transport.loginResolver == nil {
		return nil, &MissingLoginResolverError{}
	}
	if c.transport.sessionIssuer == nil {
		return nil, &MissingSessionIssuerError{}
	}
	if !req.Type.IsValid() {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(req.Type)}
	}

	entry := c.transport.loginSessions.take(req.SessionID)
	if entry == nil {
		return nil, &transport.LoginSessionNotFoundError{SessionID: req.SessionID}
	}
	if c.transport.nowFunc().After(entry.expiresAt) {
		return nil, &transport.LoginSessionExpiredError{SessionID: req.SessionID}
	}
	if entry.factorTyp != req.Type {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(req.Type)}
	}

	// Login fails closed (#1803): a factor type with no registered
	// verifier is refused, and so is a request without the proof its type
	// requires. Both are decided here, BEFORE the lookup key is resolved,
	// so an enrolled and an unenrolled key get the same error and the
	// endpoint is no enrollment oracle. mtls is verified by go-qrdb's
	// built-in verifier against the peer certificate of the current
	// connection; fido2, piv and pkcs11 need a verifier the embedding host
	// registered and a signature over the challenge.
	verifier := c.transport.factorVerifier(req.Type)
	if verifier == nil {
		return nil, &transport.FactorTypeUnsupportedError{Type: string(req.Type)}
	}
	if req.Type != transport.FactorTypeMTLS && len(req.Signature) == 0 {
		return nil, &transport.FactorVerificationError{Reason: "a " + string(req.Type) + " login requires a signature over the challenge"}
	}

	domainType := factorTypeToDomain(req.Type)
	// Resolve LookupKey first, then any ordered fallback keys. The
	// fallback must happen here — the login session was consumed above,
	// so a client-side retry with a different key is impossible. The
	// canonical pairing is SPKI key first (renewal-stable), legacy
	// SHA-256(cert) key second (pre-SPKI enrolments).
	lookupKeys := append([][]byte{req.LookupKey}, req.AltLookupKeys...)
	// Resolve on the login SESSION's tenant (entry.tenantID, captured from
	// BeginLoginRequest.TenantID above), never the caller's own ctx: this
	// endpoint is unauthenticated, so ctx carries no tenant of its own, and
	// resolving on it let a credential enrolled for tenant A complete a
	// ceremony begun as tenant B (go-qrdb#303). An empty entry.tenantID
	// binds the system tenant, matching BeginLogin's own default. This
	// mirrors, at the resolve step, the explicit tenant the verifier below
	// has always received.
	resolveCtx := sdk.ContextWithTenant(ctx, entry.tenantID)
	principal, factor, err := c.transport.loginResolver.ResolveFirst(resolveCtx, domainType, lookupKeys...)
	if err != nil {
		return nil, mapFactorError(err)
	}
	// The issued Subject is the principal's immutable user id, so a
	// principal without one names no account and cannot log in.
	if principal == nil || principal.ID == 0 {
		return nil, &auth.InvalidFactorError{Reason: "resolved principal has no user id"}
	}
	// A principal whose lifecycle does not permit a login (pending,
	// suspended, locked, disabled, deleting) is refused here, before any
	// proof is verified and before the session issuer is called: the same
	// *authmw.UserDisabledError the network auth middleware returns for
	// such an account, so the embedded ceremony mints no bearer the
	// network transports would refuse (#1803).
	if !principal.Active {
		return nil, &authmw.UserDisabledError{
			Username:  principal.Username,
			TenantID:  principal.TenantID,
			Lifecycle: principal.Lifecycle,
		}
	}
	// So is an account whose tenant is not active (suspended, disabled or
	// provisioning), with the *authmw.TenantNotActiveError its next request
	// would get. The system tenant is never gated; a nil authMW enforces
	// nothing.
	if c.transport.authMW != nil {
		if err := c.transport.authMW.AdmitTenant(ctx, principal.TenantID); err != nil {
			return nil, err
		}
	}

	// Charged to the RESOLVED principal, never the caller-supplied
	// LookupKey/hint: the lookup key is attacker-controlled before any
	// proof is checked, so throttling by it would let repeated guesses
	// against the SAME account each pick a fresh bucket by varying an
	// irrelevant byte of the key. permission.UserAuthFactorsLogin is the
	// same permission the network transports' login-factor verb carries,
	// so this remains the per-account brute-force defense; BeginLogin's
	// own throttle above is deliberately a separate Permission
	// (permission.LoginBeginAttempt) so the two bucket shapes can be
	// tuned independently. The bucket is keyed by the user id, the Subject
	// the network transports charge, so a rename never resets it. A nil
	// t.authMW or no declared policy is a no-op.
	if c.transport.authMW != nil {
		if err := c.transport.authMW.CheckLoginRateLimit(ctx, principal.TenantID, auth.UserSubject(principal.ID), permission.UserAuthFactorsLogin); err != nil {
			return nil, err
		}
	}

	// Verify the proof-of-possession BEFORE issuing a bearer. The
	// resolution step above only maps the (type, lookupKey) to a user; it
	// does NOT prove the caller holds the credential.
	fid := ""
	if factor != nil {
		fid = factor.ID
	}
	tenantID := entry.tenantID
	if tenantID == "" {
		tenantID = principal.TenantID
	}
	vc := transport.VerifyChallenge{
		Type:           req.Type,
		FactorID:       fid,
		Nonce:          entry.nonce,
		Signature:      req.Signature,
		MethodMetadata: mergeLoginMetadata(entry.metadata, req.MethodMetadata),
	}
	usage, vErr := verifyFactor(ctx, tenantID, verifier, factor, vc)
	if vErr != nil {
		return nil, &transport.FactorVerificationError{FactorID: fid, Reason: vErr.Error()}
	}
	// The policy is decided after the proof, so its refusal, which names what
	// the account permits, reaches only a caller who holds the credential.
	if err := c.checkLoginMethod(resolveCtx, principal.ID, req.Type); err != nil {
		return nil, err
	}
	// A passkey's counter is written before the session exists, on the tenant
	// the factor was resolved in. It stays written when the login fails after
	// this point: the assertion was consumed and must not verify again.
	if domainType == auth.AuthFactorFIDO2 {
		if err := c.transport.recordPasskeyUsage(resolveCtx, factor, usage, c.transport.nowFunc().UTC()); err != nil {
			return nil, err
		}
	}

	hydrator := c.transport.identityHydrator
	if hydrator == nil {
		hydrator = &defaultIdentityHydrator{roles: c.transport.roleSvc}
	}
	identity, err := hydrator.Hydrate(ctx, principal, factor)
	if err != nil {
		return nil, err
	}
	if identity == nil {
		return nil, &auth.InvalidFactorError{Reason: "identity hydrator returned no identity"}
	}
	identity.BindUser(principal.ID, principal.Username)
	// A configured hydrator is held to the IdentityHydrator contract here,
	// before a bearer exists; the default hydrator decides TenantOwner itself.
	if c.transport.identityHydrator != nil {
		if err := checkHydratedTenantOwner(ctx, c.transport.roleSvc, identity); err != nil {
			return nil, err
		}
	}

	session, err := c.transport.sessionIssuer.Issue(ctx, identity)
	if err != nil {
		return nil, err
	}
	if session == nil || session.Bearer == "" {
		return nil, &auth.InvalidFactorError{Reason: "session issuer returned no session"}
	}
	// The factor is marked used only now, after its proof was verified and
	// a session issued: a refused login records no use (#1803). Resolved
	// on the same tenant as the factor, so the tenant-routed store finds it.
	// A passkey's last use was written with its counter above.
	if domainType != auth.AuthFactorFIDO2 {
		c.transport.loginResolver.MarkUsed(resolveCtx, fid)
	}

	resp := sessionResponse(session)
	resp.Identity = identityToTransport(identity)
	if factor != nil {
		resp.FactorID = factor.ID
	}
	return resp, nil
}

// Refresh exchanges a refresh token for a new session. The token is opaque
// here: the SessionIssuer that minted it decides whether it still refreshes.
func (c *loginClient) Refresh(ctx context.Context, refreshToken string) (*transport.FinishLoginResponse, error) {
	if err := c.transport.admitLogin(ctx, "LoginClient.Refresh"); err != nil {
		return nil, err
	}
	if c.transport.sessionIssuer == nil {
		return nil, &MissingSessionIssuerError{}
	}
	if refreshToken == "" {
		return nil, &transport.InvalidBearerError{Reason: "empty refresh token"}
	}
	session, err := c.transport.sessionIssuer.Refresh(ctx, refreshToken)
	if err != nil {
		return nil, err
	}
	if session == nil || session.Bearer == "" {
		return nil, &transport.InvalidBearerError{Reason: "session issuer returned no session"}
	}
	return sessionResponse(session), nil
}

// sessionResponse copies the issuer's session into a login response with no
// identity and no factor.
func sessionResponse(session *transport.Session) *transport.FinishLoginResponse {
	return &transport.FinishLoginResponse{
		Bearer:           session.Bearer,
		ExpiresAt:        session.ExpiresAt,
		RefreshToken:     session.RefreshToken,
		RefreshExpiresAt: session.RefreshExpiresAt,
	}
}

// Logout invalidates the given bearer.
func (c *loginClient) Logout(ctx context.Context, sessionToken string) error {
	if err := c.transport.admitLogin(ctx, "LoginClient.Logout"); err != nil {
		return err
	}
	if c.transport.sessionIssuer == nil {
		return &MissingSessionIssuerError{}
	}
	if sessionToken == "" {
		return &transport.InvalidBearerError{Reason: "empty bearer"}
	}
	return c.transport.sessionIssuer.Revoke(ctx, sessionToken)
}

// LoginClient returns the embedded login client projection.
func (t *Transport) LoginClient() transport.LoginClient {
	return &loginClient{transport: t}
}

// WithLoginResolver injects the qrdb auth.LoginResolver into the
// embedded transport.
func WithLoginResolver(r *auth.LoginResolver) Option {
	return func(t *Transport) {
		t.loginResolver = r
	}
}

// WithSessionIssuer injects the SessionIssuer into the embedded
// transport.
func WithSessionIssuer(s SessionIssuer) Option {
	return func(t *Transport) {
		t.sessionIssuer = s
	}
}

// WithIdentityHydrator injects a custom IdentityHydrator into the
// embedded transport. When unset, a default hydrator that maps the
// principal's fields directly is used. Either way the issued identity's
// Subject is the principal's immutable user id.
func WithIdentityHydrator(h IdentityHydrator) Option {
	return func(t *Transport) {
		t.identityHydrator = h
	}
}
