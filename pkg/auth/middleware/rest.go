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

package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/internal/publicpath"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// RESTMiddleware returns an http.Handler that wraps the given handler with
// authentication and authorization. Per-route permissions come from the
// RESTRouteRegistry the REST server populates at route-registration time —
// the single source of truth that replaced the old static permission tables.
//
// The middleware injects TLS state, short-circuits the small
// pre-authentication public allowlist, authenticates the caller (mTLS, or a
// verified on-behalf-of assertion for forwarded writes), resolves the
// matched route's registered permission via the registry's chi matcher, and
// authorizes the action. On failure it returns a JSON error response with
// the appropriate HTTP status code.
//
// DEFAULT-DENY: a request whose path belongs to the registered API surface
// but whose method+path resolves to no registered permission is rejected
// rather than treated as public. Requests outside the registered surface
// (the embedded web UI / static assets served as the router's fallback) pass
// through after authentication.
//
// The middleware never wraps the ResponseWriter, so streaming handlers
// (the SSE /watch endpoint) keep their http.Flusher.
func (m *AuthMiddleware) RESTMiddleware(routes *RESTRouteRegistry, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()

		// The caller's remote address (go-qrdb#560 review C), injected
		// unconditionally and before the public-allowlist short-circuit
		// below: an unauthenticated SO PIN check -- ceremony-initialize's
		// admin-credential retry is on the public allowlist -- still needs
		// a per-source identity for auth.CallerPrincipal's lockout, or
		// every anonymous caller on this transport would share one lockout
		// bucket regardless of which remote address is actually guessing.
		ctx = auth.WithRemoteAddr(ctx, r.RemoteAddr)

		// Inject TLS connection state into context so the mTLS
		// authenticator can extract peer certificate identity.
		if r.TLS != nil {
			ctx = auth.WithTLSState(ctx, r.TLS)
			ctx = auth.WithPeerChainVerifier(ctx, m.IssuerVerifier())
		}
		// Carry the raw Authorization header for embedder-supplied
		// credential authenticators (e.g. an OAuth 2.1 bearer validator
		// registered via wiring.AuthMiddlewareConfig.ExtraAuthenticators);
		// qrdb ships no token-validating authenticator itself.
		ctx = auth.WithHTTPAuthorization(ctx, r.Header.Get("Authorization"))
		// And the RFC 9449 DPoP proof with the method and target URI it
		// must be bound to; verification is the embedder's authenticator.
		ctx = auth.WithDPoPFromHTTP(ctx, r)

		// A small set of endpoints is public -- skip authentication entirely.
		// The no-login client verbs (publicverbs.Table: /health, invitation
		// redemption) are not here: they are RESTRoutePublic in the registry,
		// which the lookup below honours. /v1/ca/bootstrap lets joining
		// nodes fetch the trust anchor before they have credentials; /v1/config/initialized lets the
		// first-boot setup wizard check provisioning state before any user or
		// certificate exists; the two /v1/cluster/ key-transport routes are the
		// cluster peer plane — authorized by node identity (peer cert SPIFFE SAN)
		// and the placement table inside the handler itself, not by user RBAC.
		//
		// The cluster paths are matched EXACTLY (not by prefix) so that a future
		// handler accidentally mounted under /v1/cluster/ is not silently left
		// unauthenticated; each exact path here is a route that self-authorizes.
		// The same routes are registered as RESTRoutePublic in the registry so
		// the server's default-deny startup assertion accounts for them.
		if publicpath.Is(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		// Module-registered PUBLIC routes short-circuit BEFORE
		// authentication, exactly like the built-in allowlist above: a
		// capability module's first-contact surfaces (WebAuthn
		// registration/login ceremonies, OIDC discovery, trust bootstrap)
		// are anonymous BY DECLARATION at the registration site
		// (HandlePublic → RESTRoutePublic), and demanding a peer
		// certificate for them would break every anonymous login ceremony
		// the moment client_auth is enabled. The registry lookup resolves
		// through chi's own trie, so templated public routes match here
		// too. Authenticated/permission routes proceed to authentication
		// below unchanged.
		//
		// A module-registered OPTIONAL route (HandleOptional →
		// RESTRouteOptional) short-circuits here too, but only for a
		// request that presents no credential at all: it reaches the
		// handler anonymous, with no identity on its context. A request
		// that presents one falls through to the same authentication as
		// every other route, so an invalid credential is refused exactly
		// as it would be on an authenticated route, never downgraded to
		// anonymous.
		//
		// A route that serves a module method is throttled by source address
		// first, under the rules that name the method and its permission. A
		// built-in no-login verb draws its bucket in the REST server, which
		// also serves it on the sealed-window paths that skip this
		// middleware.
		if entry, ok := routes.lookupEntry(r.Method, r.URL.Path); ok &&
			(entry.kind == RESTRoutePublic || (entry.kind == RESTRouteOptional && !presentsCredential(r))) {
			if err := m.admitRESTBySource(ctx, r, entry); err != nil {
				writeAdmissionRefusal(w, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// Authenticate the caller. A forwarded write from a cluster peer
		// carries a signed on-behalf-of assertion of the ORIGINAL caller;
		// when present it is verified (peer must be a cluster node, signature
		// and request-binding must hold) and the request is authorized AS THE
		// CALLER with roles re-resolved from this node's own store -- never as
		// the forwarding node, and never trusting asserted roles. When absent,
		// normal mTLS authentication runs unchanged.
		var (
			identity *auth.Identity
			authnErr error
		)
		if hasOnBehalfAssertion(r) {
			ctx, identity, authnErr = m.authenticateOnBehalf(ctx, w, r)
		} else {
			ctx, identity, authnErr = m.authenticate(ctx)
		}
		if authnErr != nil {
			// A forward from a node across a release gap is refused with the
			// typed gap (409), never handed to a module fallback and never
			// collapsed to the opaque 401: the assertion verified, and the
			// forwarder needs both releases to see why it was refused.
			var gap *release.GapError
			if errors.As(authnErr, &gap) {
				WriteJSONError(w, http.StatusConflict, gap.Error())
				return
			}
			// A forward whose signed assertion names a forwarding wire
			// version this node does not speak (or none) is refused with
			// 426 Upgrade Required naming the channel and both sides'
			// versions -- never the module fallback, never the opaque 401
			// that would blame the caller's credentials.
			var wire *clusterkeys.WireVersionError
			if errors.As(authnErr, &wire) {
				WriteJSONError(w, http.StatusUpgradeRequired, wire.Error())
				return
			}
			// qrdb's own authenticators produced no identity. If the matched
			// route belongs to a capability module that registered an
			// authentication fallback (a session-token plane qrdb does not
			// speak — e.g. the JWT pairs xkms's FIDO2/PIV logins mint), give
			// the OWNING module one chance to authenticate the request. The
			// fallback identity then flows through finalizeIdentity — the
			// SAME store-resolved role enrichment and disabled-user check as
			// an mTLS identity — and on to the one authorizer below; the
			// fallback only ever replaces the "who is this" step, never the
			// authorization decision. Routes without a fallback keep the
			// original failure verbatim.
			//
			// When the METHOD matched no route, FallbackFor widens to the
			// path's owning module (go-qrdb#211): a module owns the path's
			// auth plane, not one verb of it, and a caller it can
			// authenticate deserves the 405 below rather than a 401 that
			// blames its credentials for a wrong verb. That widened case
			// provably cannot reach a handler -- Lookup misses the same
			// (method, path) a few lines down -- so the identity it
			// establishes only ever decides 405 versus 401.
			fb := routes.FallbackFor(r.Method, r.URL.Path)
			if fb == nil {
				code := mapHTTPAuthError(authnErr)
				writeRefusal(w, code, authnErr)
				return
			}
			fbIdentity, fbErr := fb.AuthenticateHTTP(r.WithContext(ctx))
			if fbErr != nil || fbIdentity == nil {
				code := mapHTTPAuthError(authnErr)
				if fbErr != nil {
					code = mapHTTPAuthError(fbErr)
					writeRefusal(w, code, fbErr)
					return
				}
				writeRefusal(w, code, authnErr)
				return
			}
			// No auth method: this identity came from a capability module's own
			// session-token plane (the JWT pairs xkms's FIDO2/PIV logins mint),
			// a ceremony qrdb does not speak and cannot name. The module that
			// ran it enforces the permitted-method policy there.
			ctx, identity, authnErr = m.finalizeIdentity(ctx, fbIdentity, unknownMethod())
			if authnErr != nil {
				code := mapHTTPAuthError(authnErr)
				writeRefusal(w, code, authnErr)
				return
			}
		}

		// Resolve the route's registered authorization contract. The registry
		// matches with chi's own trie, so templated routes ("/users/{id}") and
		// most-specific-wins resolution come from the router, not a parallel
		// pattern table.
		entry, ok := routes.lookupEntry(r.Method, r.URL.Path)
		if !ok {
			// DEFAULT-DENY: the path belongs to a registered API route but the
			// method carries no registered permission (e.g. a wrong-method
			// request). Reject rather than fall through to the router.
			//
			// 405, NOT 403 (go-qrdb#185). Failing closed is right and has not
			// changed -- the handler is still never reached. What changed is
			// the claim the response makes. A 403 "route not authorized"
			// asserts an AUTHORIZATION decision about a route that was never
			// registered, and tells the caller their credentials or grants are
			// at fault when the VERB is. That misdirection has a measured
			// cost: an operator probing with PUT (the API's write verb is
			// POST) read it as a permissions defect and filed
			// go-quicbaas#270 against the frozen route-permission table -- a
			// fix that would have been inert, because that table only
			// decorates routes that exist. The whole investigation was spent
			// disproving a diagnosis this message supplied.
			//
			// The Allow header is mandatory on a 405 (RFC 9110 §15.5.6), and
			// it is safe here: this branch is downstream of authentication, so
			// only an authenticated caller ever sees which verbs a path
			// serves. The authenticated-but-unauthorized case below keeps 403
			// and its wording.
			if allowed := routes.MethodsForPath(r.URL.Path); len(allowed) > 0 {
				allow := strings.Join(allowed, ", ")
				w.Header().Set("Allow", allow)
				WriteJSONError(w, http.StatusMethodNotAllowed,
					"method not allowed: "+r.Method+" is not supported for "+
						r.URL.Path+" (supported: "+allow+")")
				return
			}
			// Under a subtree a capability module claimed, an unmatched path
			// is refused rather than passed on: nothing but the module's
			// registered routes may answer there (go-qrdb#194). 404, because
			// no route exists -- the caller has already authenticated.
			if routes.UnderModulePrefix(r.URL.Path) {
				WriteJSONError(w, http.StatusNotFound,
					"not found: "+r.URL.Path+" matches no registered route under a module-owned prefix")
				return
			}
			// Outside the registered API surface: the embedded web UI /
			// static assets served as the router's fallback.
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		switch entry.kind {
		case RESTRoutePublic, RESTRouteAuthenticated, RESTRouteOptional:
			// Public routes normally short-circuit above; authenticated-only
			// routes (/metrics), and optional routes whose caller presented
			// a credential, require no specific permission -- EXCEPT a
			// holder certificate (go-qrdb#560 review), which carries no
			// roles by design and is admitted only for the specific
			// IdentityGated verbs its ceremony enrolment grants. Those
			// verbs are RESTRoutePermission routes checked below, never
			// RESTRouteAuthenticated ones, so a holder identity reaching
			// this branch at all has no business here.
			if auth.IsHolderIdentity(identity) {
				err := &HolderIdentityNotPermittedError{Method: r.Method, Path: r.URL.Path}
				writeRefusal(w, mapHTTPAuthError(err), err)
				return
			}
			if err := m.admitRESTBySource(ctx, r, entry); err != nil {
				writeAdmissionRefusal(w, err)
				return
			}
			next.ServeHTTP(w, r.WithContext(ctx))
			return
		}

		// Admit the call (permission.IdentityGated short-circuits inside
		// Admit: possession of an authenticated identity is the middleware
		// requirement and the handler enforces the real binding check). It is
		// authorized in the caller's own tenant; a route that acts on a tenant
		// its request names re-checks there itself (AuthorizeTenantTarget).
		if err := m.Admit(ctx, Call{
			Method:     entry.callMethod(r.Method),
			Transport:  TransportREST,
			Permission: entry.perm,
		}); err != nil {
			writeAdmissionRefusal(w, err)
			return
		}

		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// presentsCredential reports whether r carries anything an authenticator
// could act on: a TLS peer certificate, an Authorization value, a DPoP proof,
// or either half of a forwarded on-behalf-of assertion. A half-presented
// assertion counts, so a request that is malformed rather than absent is
// authenticated (and refused) instead of admitted anonymous. A module's own
// session cookie is not a credential here: the module reads it in its handler.
func presentsCredential(r *http.Request) bool {
	return (r.TLS != nil && len(r.TLS.PeerCertificates) > 0) ||
		r.Header.Get("Authorization") != "" ||
		r.Header.Get("DPoP") != "" ||
		r.Header.Get(forward.HeaderAssertion) != "" ||
		r.Header.Get(forward.HeaderSignature) != ""
}

// mapHTTPAuthError maps auth errors to HTTP status codes for the REST auth
// middleware.
//
// The per-type reasoning now lives once in failure_class.go, reached by every
// transport rather than restated by each. This wrapper supplies the ONE thing
// that is specific to this call site: an unrecognised failure here means 401,
// because this middleware runs authentication as well as authorization and a
// caller it cannot classify most likely never established who it was. A
// handler-level gate running after authentication passes 403 instead.
func mapHTTPAuthError(err error) int {
	return HTTPStatus(err, http.StatusUnauthorized)
}

// setRetryAfterHeader sets the standard Retry-After header (RFC 9110
// §10.2.3, delay-seconds form) when err names a delay (RetryAfter: a
// RateLimitedError, a tenant SO PIN lockout), so a caller refused with 429
// does not have to parse the JSON body to learn how long to wait. It is a
// no-op for every other error. The caller must set it before the response
// status is written -- net/http silently drops headers set after WriteHeader.
func setRetryAfterHeader(w http.ResponseWriter, err error) {
	delay, ok := RetryAfter(err)
	if !ok {
		return
	}
	w.Header().Set("Retry-After", strconv.FormatInt(RetryAfterSeconds(delay), 10))
}

// admitRESTBySource admits a request on a route that declares no permission.
// One that serves a module method is throttled by source address, under the
// rules that name the method and its permission, whether or not the caller
// presented a credential: a rule on the method is never silently ignored. Any
// other route is admitted.
func (m *AuthMiddleware) admitRESTBySource(ctx context.Context, r *http.Request, entry restRouteEntry) error {
	if entry.rpcMethod == "" {
		return nil
	}
	return m.Admit(ctx, Call{
		Method:     entry.rpcMethod,
		Transport:  TransportREST,
		Permission: entry.publicPolicy,
		Public:     true,
		Source:     r.RemoteAddr,
	})
}

// writeAdmissionRefusal answers a request Admit refused: the refusal's HTTP
// status, a Retry-After header when it names a delay, and the JSON error body.
// The header goes first: net/http silently drops one set after the status.
func writeAdmissionRefusal(w http.ResponseWriter, err error) {
	setRetryAfterHeader(w, err)
	writeRefusal(w, mapHTTPAuthError(err), err)
}

// restErrorResponse is the JSON payload for auth error responses.
type restErrorResponse struct {
	Error string `json:"error"`
	// Code is the refusal's stable reason, in the field every REST refusal
	// carries it in; absent when the refusal has none.
	Code string `json:"code,omitempty"`
}

// writeRefusal is WriteJSONError for a refusal: its message, and its reason
// when it has one (refusalReason).
func writeRefusal(w http.ResponseWriter, statusCode int, err error) {
	writeErrorBody(w, statusCode, restErrorResponse{Error: err.Error(), Code: refusalReason(err)})
}

// WriteJSONError writes a JSON error response with the given HTTP
// status code and message: the body every HTTP transport's auth chain
// refuses with, REST's and MCP's alike, so a client decodes one shape.
func WriteJSONError(w http.ResponseWriter, statusCode int, message string) {
	writeErrorBody(w, statusCode, restErrorResponse{Error: message})
}

// writeErrorBody writes body as the JSON answer with the given status.
func writeErrorBody(w http.ResponseWriter, statusCode int, body restErrorResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		slog.Error("auth/middleware: JSON encode error", "error", err)
	}
}
