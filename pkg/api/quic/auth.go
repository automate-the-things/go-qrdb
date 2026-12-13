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

package quic

import (
	"context"
	"errors"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/errclass"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	authmw "github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// withConnectionState injects the QUIC connection's TLS state into the
// context for the auth middleware, along with the connection's remote
// address (go-qrdb#560 review C) for auth.CallerPrincipal's anonymous
// fallback. Both are injected here, UNCONDITIONALLY, before the
// awaiting-admin-credential gate in server.go's request dispatch -- the one
// gate that skips authentication entirely for a method it allows, which is
// exactly the caller CallerPrincipal would otherwise classify as the one
// shared "" anonymous principal, letting one peer's wrong guesses lock out
// every other peer's legitimate attempts on this listener.
//
// The chain verifier v (the auth middleware's, nil without one) is bound
// with the TLS state, so a handler reading the caller's verified certificate
// (service.VerifiedClientCertThumbprint) resolves it through the trust pool.
func withConnectionState(ctx context.Context, conn *quicgo.Conn, v auth.IssuerVerifier) context.Context {
	tlsState := conn.ConnectionState().TLS
	ctx = auth.WithTLSState(ctx, &tlsState)
	ctx = auth.WithPeerChainVerifier(ctx, v)
	if addr := conn.RemoteAddr(); addr != nil {
		ctx = auth.WithRemoteAddr(ctx, addr.String())
	}
	return ctx
}

// authenticate extracts the TLS peer certificate from the QUIC connection
// and authenticates the caller via the auth middleware.
func (s *Server) authenticate(ctx context.Context, conn *quicgo.Conn) (context.Context, error) {
	tlsState := conn.ConnectionState().TLS
	if len(tlsState.PeerCertificates) == 0 {
		return ctx, &AuthenticationError{Reason: "no client certificate provided"}
	}

	ctx = auth.WithTLSState(ctx, &tlsState)

	authCtx, err := s.authMW.AuthenticateQUIC(ctx)
	if err != nil {
		return ctx, &AuthenticationError{Reason: err.Error(), Err: err}
	}

	return authCtx, nil
}

// authenticateOnBehalf authenticates a request a cluster peer forwarded on a
// caller's behalf: the connection's peer must be a cluster node, and the
// envelope's assertion must be bound to method and payload.
func (s *Server) authenticateOnBehalf(ctx context.Context, conn *quicgo.Conn, method string, payload []byte, env *wire.OnBehalf) (context.Context, error) {
	tlsState := conn.ConnectionState().TLS
	ctx = auth.WithTLSState(ctx, &tlsState)
	authCtx, err := s.authMW.AuthenticateQUICOnBehalf(ctx, method, payload, env.Assertion, env.Signature)
	if err != nil {
		return ctx, &AuthenticationError{Reason: err.Error(), Err: err}
	}
	return authCtx, nil
}

// authorize checks whether the authenticated caller has permission for
// the given QUIC method, resolving the required permission from the
// registration-site methodPerms registry (DEFAULT-DENY for unregistered
// methods).
//
// The permission is authorized in the caller's own tenant, the tenant the
// authenticated context is bound to. An operation that acts on a tenant its
// request names re-checks there itself (authmw.AuthorizeTenantTarget).
func (s *Server) authorize(ctx context.Context, method string) error {
	if err := s.authMW.AuthorizeQUIC(ctx, s.methodPerms, method); err != nil {
		// Err carries the middleware's own typed error. Without it the
		// wrapper ERASED the distinction between "you may not" and "this node
		// could not answer" -- errors.As could see nothing through it, so the
		// frame said permission-denied for every refusal including a failed
		// audit write (go-qrdb#335).
		return &AuthorizationError{Method: method, Reason: err.Error(), Err: err}
	}
	return nil
}

// AuthenticationError is returned when QUIC authentication fails.
type AuthenticationError struct {
	Reason string

	// Err is the underlying middleware error, so errors.As reaches the typed
	// cause and authnStatus can answer the class of the refusal rather than
	// calling every one unauthenticated. Nil when no credential was presented.
	Err error
}

// Error returns a human-readable description.
func (e *AuthenticationError) Error() string {
	return "quic: authentication failed: " + e.Reason
}

// Unwrap returns the underlying middleware error.
func (e *AuthenticationError) Unwrap() error { return e.Err }

// AuthorizationError is returned when QUIC authorization fails.
type AuthorizationError struct {
	Method     string
	Permission permission.Permission
	Reason     string

	// Err is the underlying middleware error, so errors.As reaches the
	// typed cause and Status can tell a denial apart from a node-side
	// fault. Nil only for a value built by a caller that had no cause.
	Err error
}

// Error returns a human-readable description.
//
// The wording follows the CLASS of the failure, because "permission denied"
// is not merely imprecise for a retryable fault -- it is the sentence that
// sends an operator to fix permissions that were never the problem. A full
// audit disk refusing an unseal is not a permission problem, and this is the
// only channel MCP-style readers of the message have.
func (e *AuthorizationError) Error() string {
	if authmw.ClassifyAuthError(e.Err).Retryable() {
		return "quic: cannot authorize " + e.Method + ": " + e.Reason
	}
	return "quic: permission denied for " + e.Method + ": " + e.Reason
}

// Unwrap returns the underlying middleware error.
func (e *AuthorizationError) Unwrap() error { return e.Err }

// quicStatusByClass maps a classified auth failure onto the QUIC wire status.
//
// A rate-limited caller answers StatusResourceExhausted.
//
// This carried a NAMED PROTOCOL EXCLUSION until go-qrdb#437 (PR #461) landed:
// the wire declared six statuses and none of them meant "quota", so
// AuthFailureRateLimited rode StatusUnavailable -- right instruction (retry),
// coarser reason. #461 added the status, which made the exclusion false, so it
// is removed rather than left standing: an exclusion that outlives its cause
// reads as a decision someone made about the current protocol.
//
// Recorded because the merge that made it stale did not conflict here. The two
// changes touched different files, so nothing forced a reader to revisit this
// clause -- it would have kept mapping quota to Unavailable, correct-looking
// and wrong, with its own comment explaining why.
// statusWireVersion answers a forward refused because the two nodes share no
// wire version on its channel (*clusterkeys.WireVersionError). The QUIC wire
// has no Upgrade Required code; like gRPC it is FAILED_PRECONDITION, and the
// error frame carries the WireVersionError text naming the channel and the
// versions each side speaks.
const statusWireVersion = wire.StatusFailedPrecondition

var quicStatusByClass = map[authmw.AuthFailureClass]uint16{
	authmw.AuthFailureUnauthenticated:  wire.StatusUnauthenticated,
	authmw.AuthFailureUnauthorized:     wire.StatusPermissionDenied,
	authmw.AuthFailureUnavailable:      wire.StatusUnavailable,
	authmw.AuthFailureRateLimited:      wire.StatusResourceExhausted,
	authmw.AuthFailureAuditUnavailable: wire.StatusUnavailable,
}

// authzStatus returns the wire status for a failed authorization gate.
//
// PermissionDenied is the fallback, not StatusError: these gates run after
// authentication, and it keeps the frame identical to what this path sent
// before for anything the middleware does not classify. It mirrors
// writeAuthzErrorJSON on REST and authzError on gRPC, all three over the same
// middleware.ClassifyAuthError.
func authzStatus(err error) uint16 {
	if st, ok := quicStatusByClass[authmw.ClassifyAuthError(err)]; ok {
		return st
	}
	// Not an authorization outcome at all -- the request's own payload could
	// not be read to find the tenant it acts on. The one classification
	// table every transport renders answers it (a bad request), so QUIC says
	// the same as REST and gRPC rather than calling it a denial.
	if errclass.Classify(err) != errclass.Unclassified {
		return ServiceErrorStatus(err)
	}
	return wire.StatusPermissionDenied
}

// authnStatus returns the wire status for a request the auth chain refused.
//
// Unauthenticated is the fallback, as it is for REST's 401 and gRPC's
// codes.Unauthenticated: a refusal the middleware does not classify most likely
// never established who the caller was. A classified one answers its class --
// a disabled account or a tenant out of service is a denial of a caller the
// chain did identify, and a store it could not reach is a fault to retry --
// so QUIC tells the caller what REST, gRPC and MCP tell it.
func authnStatus(err error) uint16 {
	// A forward from a node across a release gap is a precondition the
	// cluster does not meet, not a failed authentication: the typed
	// *release.GapError answers FAILED_PRECONDITION, as on gRPC.
	var gap *release.GapError
	if errors.As(err, &gap) {
		return wire.StatusFailedPrecondition
	}
	// A forward whose signed assertion names a forwarding wire version this
	// node does not speak, or none, answers the wire-version status with the
	// *clusterkeys.WireVersionError text naming the channel and versions,
	// never StatusUnauthenticated.
	var werr *clusterkeys.WireVersionError
	if errors.As(err, &werr) {
		return statusWireVersion
	}
	if st, ok := quicStatusByClass[authmw.ClassifyAuthError(err)]; ok {
		return st
	}
	return wire.StatusUnauthenticated
}
