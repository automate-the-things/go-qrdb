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
	"crypto/tls"
	"errors"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/jeremyhahn/go-qrdb/internal/requestpath"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// PublicGRPCPolicy returns the rate-limit policy a public gRPC method draws
// on, keyed by the caller's source address, and whether it knows the method.
// An empty policy for a known method means the method throttles itself. The
// TCP gRPC and Unix servers supply the built-in operations' policies; a
// method it does not know, a module's own, draws on the permission its proto
// descriptor declares, if any.
type PublicGRPCPolicy func(fullMethod string) (permission.Permission, bool)

// UnaryInterceptor is UnaryInterceptorOn for the TCP gRPC listener, with no
// built-in public policies: a public method is throttled under the permission
// its proto descriptor declares. qrdb's own servers pass UnaryInterceptorOn a
// PublicGRPCPolicy instead, under which a built-in public method draws on the
// permission its service is throttled by on every transport, or on none when
// it throttles itself. An embedder that chains this interceptor directly and
// serves built-in public methods therefore charges them differently.
func (m *AuthMiddleware) UnaryInterceptor() grpc.UnaryServerInterceptor {
	return UnaryInterceptorOn(m, TransportGRPC, nil)
}

// StreamInterceptor is StreamInterceptorOn for the TCP gRPC listener, with no
// built-in public policies: a public method is throttled under the permission
// its proto descriptor declares. qrdb's own servers pass StreamInterceptorOn a
// PublicGRPCPolicy instead, under which a built-in public method draws on the
// permission its service is throttled by on every transport, or on none when
// it throttles itself. An embedder that chains this interceptor directly and
// serves built-in public methods therefore charges them differently.
func (m *AuthMiddleware) StreamInterceptor() grpc.StreamServerInterceptor {
	return StreamInterceptorOn(m, TransportGRPC, nil)
}

// grpcCall describes the RPC fullMethod to Admit. An infrastructure method
// (isPublicGRPCMethod) or one declared through RegisterPublicGRPCMethods is
// public: it carries the peer's address and the policy it is throttled under.
// Any other method carries the permission its proto descriptor's
// (qrdb.v1.permission) option declares, and none when it declares none:
// Admit denies such a call, so a newly added RPC cannot silently become
// unauthorized.
func (m *AuthMiddleware) grpcCall(ctx context.Context, transport Transport, publicPolicy PublicGRPCPolicy, fullMethod string) Call {
	call := Call{Method: fullMethod, Transport: transport}
	call.Permission, _ = LookupGRPCFromDescriptor(fullMethod)
	if !isPublicGRPCMethod(fullMethod) && !m.isRegisteredPublicGRPCMethod(fullMethod) {
		return call
	}
	call.Public = true
	call.Source, _ = auth.RemoteAddrFromContext(InjectGRPCRemoteAddr(ctx))
	if publicPolicy != nil {
		if policy, ok := publicPolicy(fullMethod); ok {
			call.Permission = policy
		}
	}
	return call
}

// UnaryInterceptorOn returns the grpc.UnaryServerInterceptor through which m
// admits each unary RPC of the listener transport names. It authenticates the
// caller and hands the call to Admit, which holds every admission step. A public method
// (an infrastructure service, or one declared through
// RegisterPublicGRPCMethods) is not authenticated, so a caller with no
// credentials at all can reach it; Admit throttles it by the peer's address,
// under publicPolicy when it knows the method.
func UnaryInterceptorOn(m *AuthMiddleware, transport Transport, publicPolicy PublicGRPCPolicy) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		call := m.grpcCall(ctx, transport, publicPolicy, info.FullMethod)
		if !call.Public {
			// Inject TLS state from gRPC peer info so the mTLS
			// authenticator can extract peer certificate identity, and the
			// caller's authorization metadata so an embedder's bearer
			// authenticator sees it exactly as it does on REST and MCP.
			ctx = InjectGRPCPeerTLS(ctx, m.IssuerVerifier())
			ctx = injectAuthorization(ctx)
			ctx = injectDPoP(ctx, info.FullMethod)

			// Authenticate the caller: the ORIGINAL caller of a request a
			// cluster peer forwarded on its behalf, otherwise whoever
			// presented credentials here.
			var authnErr error
			if assertion, sig, forwarded := GRPCOnBehalfAssertion(ctx); forwarded {
				ctx, _, authnErr = m.authenticateGRPCOnBehalf(ctx, info.FullMethod, req, assertion, sig)
			} else {
				ctx, _, authnErr = m.authenticate(ctx)
			}
			if authnErr != nil {
				return nil, mapGRPCAuthError(authnErr)
			}
		}

		// Admit authorizes the action in the caller's own tenant. A method
		// that acts on a tenant its request names re-checks there itself
		// (AuthorizeTenantTarget).
		if err := m.Admit(ctx, call); err != nil {
			return nil, mapGRPCAuthError(err)
		}
		return handler(ctx, req)
	}
}

// isPublicGRPCMethod reports whether a gRPC full method belongs to the one
// infrastructure service intentionally reachable without credentials: health
// checking, which reports liveness and nothing else. Application services
// (QRDBService, TenantBarrierService) are NOT public — every method must
// carry a permission mapping, or be declared public by a capability module
// via RegisterPublicGRPCMethods, or it is denied.
//
// Server reflection is deliberately NOT exempt. It answers with the node's
// whole schema -- every service, method and message -- so a composer that
// registers it and wants it anonymous must declare that explicitly through
// RegisterPublicGRPCMethods.
func isPublicGRPCMethod(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, "/grpc.health.v1.Health/")
}

// RegisterPublicGRPCMethods declares gRPC full method names that must be
// reachable without authentication or authorization, on top of the built-in
// infrastructure services isPublicGRPCMethod already exempts. It is how a
// capability module's apimodule.GRPCPublicMethodLister declaration reaches
// the interceptors: the unified server's gRPC and unix transports call this
// once per qualifying module during Start, before the server accepts
// connections, symmetric with HTTPRegistrar.HandlePublic on REST.
//
// Each method must be a full gRPC method name in the "/package.Service/
// Method" form gRPC hands the interceptors via info.FullMethod; a malformed
// name is rejected with InvalidPublicGRPCMethodError so a typo in a module's
// declaration fails server startup loudly instead of silently leaving the
// intended RPC auth-gated. len(methods) == 0 is a no-op, not an error, so a
// module without any public RPCs can still implement the interface trivially.
//
// Safe to call more than once (e.g. once per transport sharing the same
// AuthMiddleware instance, or with a second module's declarations): the
// method set only grows. Safe to call concurrently with in-flight requests —
// the underlying set is replaced with a new map in one atomic store, so an
// interceptor already serving traffic observes either the pre- or
// post-registration set, never a partially-populated one.
func (m *AuthMiddleware) RegisterPublicGRPCMethods(methods []string) error {
	if len(methods) == 0 {
		return nil
	}
	for _, method := range methods {
		if !isValidGRPCMethodName(method) {
			return &InvalidPublicGRPCMethodError{Method: method}
		}
	}

	next := make(map[string]struct{}, len(methods))
	if existing := m.publicGRPCMethods.Load(); existing != nil {
		for method := range *existing {
			next[method] = struct{}{}
		}
	}
	for _, method := range methods {
		next[method] = struct{}{}
	}
	m.publicGRPCMethods.Store(&next)
	return nil
}

// isValidGRPCMethodName reports whether method has the full gRPC method name
// shape ("/package.Service/Method") that grpc.UnaryServerInfo.FullMethod and
// grpc.StreamServerInfo.FullMethod use: a leading slash, a non-empty service
// component, a separating slash, and a non-empty method component.
func isValidGRPCMethodName(method string) bool {
	if !strings.HasPrefix(method, "/") {
		return false
	}
	rest := strings.TrimPrefix(method, "/")
	idx := strings.LastIndex(rest, "/")
	return idx > 0 && idx < len(rest)-1
}

// isRegisteredPublicGRPCMethod reports whether fullMethod was declared
// public by a capability module via RegisterPublicGRPCMethods.
func (m *AuthMiddleware) isRegisteredPublicGRPCMethod(fullMethod string) bool {
	methods := m.publicGRPCMethods.Load()
	if methods == nil {
		return false
	}
	_, ok := (*methods)[fullMethod]
	return ok
}

// StreamInterceptorOn is UnaryInterceptorOn for streaming RPCs. A stream is
// admitted once, when it opens; one a service principal opened is admitted
// again as it goes on (HoldStream). The enriched context with the caller's
// identity is propagated to the stream via a wrapped ServerStream.
func StreamInterceptorOn(m *AuthMiddleware, transport Transport, publicPolicy PublicGRPCPolicy) grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		ctx := ss.Context()
		call := m.grpcCall(ctx, transport, publicPolicy, info.FullMethod)
		if call.Public {
			if err := m.Admit(ctx, call); err != nil {
				return mapGRPCAuthError(err)
			}
			return handler(srv, ss)
		}

		// Inject TLS state from gRPC peer info so the mTLS
		// authenticator can extract peer certificate identity, and the
		// caller's authorization metadata so an embedder's bearer
		// authenticator sees it exactly as it does on REST and MCP.
		ctx = InjectGRPCPeerTLS(ctx, m.IssuerVerifier())
		ctx = injectAuthorization(ctx)
		ctx = injectDPoP(ctx, info.FullMethod)

		ctx, _, authnErr := m.authenticate(ctx)
		if authnErr != nil {
			return mapGRPCAuthError(authnErr)
		}
		if err := m.Admit(ctx, call); err != nil {
			return mapGRPCAuthError(err)
		}
		return m.ServeHeld(srv, &wrappedStream{ServerStream: ss, ctx: ctx}, handler)
	}
}

// wrappedStream wraps a grpc.ServerStream to override its Context with
// one that contains the authenticated identity.
type wrappedStream struct {
	grpc.ServerStream
	ctx context.Context
}

// Context returns the enriched context containing the authenticated identity.
func (w *wrappedStream) Context() context.Context {
	return w.ctx
}

// InjectGRPCRemoteAddr carries the gRPC peer's network address into ctx
// through auth.WithRemoteAddr, the per-source fallback auth.CallerPrincipal
// uses for an SO PIN check made by a caller neither authenticated nor
// presenting a TLS-verified certificate (go-qrdb#560 review C). Unix shares
// this helper, so a Unix domain socket peer's address (a constant pseudo-
// address Go's net package reports for every unnamed client socket, since a
// unix socket carries no routable per-connection identity) is injected the
// same way -- distinct from every OTHER transport's own address format, if
// not from one Unix connection to the next.
func InjectGRPCRemoteAddr(ctx context.Context) context.Context {
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return ctx
	}
	return auth.WithRemoteAddr(ctx, p.Addr.String())
}

// RemoteAddrUnaryInterceptor is InjectGRPCRemoteAddr as a
// grpc.UnaryServerInterceptor, installed UNCONDITIONALLY -- regardless of
// whether AuthMiddleware itself is configured -- at the front of both the
// gRPC and Unix transports' own interceptor chains (go-qrdb#560 review C).
// A node with auth entirely disabled still runs the SO PIN gate on
// ceremony-initialize's admin-credential retry, and that gate is exactly
// the case this fixes: with no AuthMiddleware there is no UnaryInterceptor
// to carry the injection, so without this standalone interceptor such a
// node's anonymous callers would silently fall back to sharing ONE lockout
// bucket again.
func RemoteAddrUnaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	return handler(InjectGRPCRemoteAddr(ctx), req)
}

// InjectGRPCPeerTLS carries the gRPC peer's TLS connection state and v, the
// listener's chain verifier, into ctx through auth.WithTLSState and
// auth.WithPeerChainVerifier. A nil v binds the state alone, so only a chain
// crypto/tls verified counts (auth.ResolveVerifiedChains).
func InjectGRPCPeerTLS(ctx context.Context, v auth.IssuerVerifier) context.Context {
	return auth.WithPeerChainVerifier(injectTLSState(ctx), v)
}

// PeerTLSUnaryInterceptor is InjectGRPCPeerTLS as a
// grpc.UnaryServerInterceptor. A transport installs it OUTSIDE its whole
// admission chain, independent of AuthMiddleware, so a handler that binds the
// caller's verified client certificate (auth.VerifiedPeerCertificate) resolves
// it on every path: the authenticated chain, the boot-time sealed window,
// which has no authentication, and a re-sealed node's sealed-window dispatch.
func PeerTLSUnaryInterceptor(v auth.IssuerVerifier) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		return handler(InjectGRPCPeerTLS(ctx, v), req)
	}
}

// PeerTLSStreamInterceptor is PeerTLSUnaryInterceptor for streaming RPCs.
func PeerTLSStreamInterceptor(v auth.IssuerVerifier) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, &wrappedStream{ServerStream: ss, ctx: InjectGRPCPeerTLS(ss.Context(), v)})
	}
}

func injectTLSState(ctx context.Context) context.Context {
	p, ok := peer.FromContext(ctx)
	if !ok {
		return ctx
	}
	tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return ctx
	}
	return auth.WithTLSState(ctx, &tlsInfo.State)
}

// GRPCOnBehalfAssertion returns the on-behalf assertion and signature a
// forwarded request carries in its metadata. A request carrying only one of
// the two is treated as not forwarded, and authenticates as itself.
func GRPCOnBehalfAssertion(ctx context.Context) (assertion, sig string, ok bool) {
	a := metadata.ValueFromIncomingContext(ctx, forward.MetadataAssertion)
	s := metadata.ValueFromIncomingContext(ctx, forward.MetadataSignature)
	if len(a) == 0 || len(s) == 0 || a[0] == "" || s[0] == "" {
		return "", "", false
	}
	return a[0], s[0], true
}

// authenticateGRPCOnBehalf authenticates a gRPC request a cluster peer
// forwarded on a caller's behalf. The peer must present a verified cluster
// node certificate (onBehalfPeerGate), and the assertion must be bound to
// this method and this request message, serialized deterministically -- the
// form the forwarding node signed.
func (m *AuthMiddleware) authenticateGRPCOnBehalf(ctx context.Context, fullMethod string, req any, assertion, sig string) (context.Context, *auth.Identity, error) {
	var state *tls.ConnectionState
	if p, ok := peer.FromContext(ctx); ok {
		if tlsInfo, ok := p.AuthInfo.(credentials.TLSInfo); ok {
			state = &tlsInfo.State
		}
	}
	chains, err := auth.ResolveVerifiedChains(ctx, state, m.issuerVerifier)
	if err != nil {
		return ctx, nil, err
	}
	if gerr := m.onBehalfPeerGate(ctx, chains); gerr != nil {
		return ctx, nil, gerr
	}
	peerCert := chains[0][0]
	msg, ok := req.(proto.Message)
	if !ok {
		return ctx, nil, &auth.AuthError{Code: "unauthorized", Message: "on-behalf assertion rejected"}
	}
	payload, merr := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if merr != nil {
		return ctx, nil, &auth.AuthError{Code: "unauthorized", Message: "on-behalf assertion rejected"}
	}
	return m.authenticateOnBehalfBinding(ctx, peerCert, assertion, sig, forward.RPCBinding("grpc", fullMethod, payload))
}

// injectAuthorization carries the caller's "authorization" metadata into ctx
// through auth.WithHTTPAuthorization, the carrier the REST and MCP transports
// fill from the Authorization header. An embedder's credential authenticator
// (node.WithAuthenticators) reads auth.HTTPAuthorizationFromContext and so
// works unchanged on gRPC and Unix. gRPC lower-cases metadata keys, so the
// header a client sets as "Authorization" arrives here as "authorization".
//
// The FIRST value is carried, as net/http's Header.Get does for REST, so the
// two transports hand an authenticator the same value for the same request.
// Absent metadata stores nothing.
func injectAuthorization(ctx context.Context) context.Context {
	values := metadata.ValueFromIncomingContext(ctx, "authorization")
	if len(values) == 0 {
		return ctx
	}
	return auth.WithHTTPAuthorization(ctx, values[0])
}

// injectDPoP carries the caller's "dpop" metadata with the HTTP method and
// target URI of the call into ctx through auth.WithDPoPRequest, the carrier
// REST and MCP fill from the HTTP request. A gRPC call is always an HTTP/2
// POST to /<service>/<method>, so the method is "POST" and the URI is the
// ":authority" the client addressed plus fullMethod, https when the
// connection carries TLS state (call injectTLSState first). For a gRPC-Web
// call the path is the one the browser sent, /grpc-web/ included, which the
// gRPC-Web handler left in ctx; no metadata can set it. Absent "dpop" metadata
// stores nothing.
func injectDPoP(ctx context.Context, fullMethod string) context.Context {
	proofs := metadata.ValueFromIncomingContext(ctx, "dpop")
	if len(proofs) == 0 {
		return ctx
	}
	scheme := "http"
	if auth.TLSStateFromContext(ctx) != nil {
		scheme = "https"
	}
	var authority string
	if values := metadata.ValueFromIncomingContext(ctx, ":authority"); len(values) > 0 {
		authority = values[0]
	}
	path, ok := requestpath.Sent(ctx)
	if !ok {
		path = fullMethod
	}
	return auth.WithDPoPRequest(ctx, auth.DPoPRequest{
		Proof:  proofs[0],
		Method: "POST",
		URI:    scheme + "://" + authority + path,
	})
}

// mapGRPCAuthError converts authentication/authorization errors to gRPC
// status codes for the gRPC auth interceptors.
//
// The per-type reasoning lives once in failure_class.go; this wrapper supplies
// the fallback specific to this call site. codes.Unauthenticated for an
// unrecognised failure, for the same reason mapHTTPAuthError answers 401: the
// interceptors authenticate as well as authorize.
func mapGRPCAuthError(err error) error {
	// A forward from a node across a release gap is a precondition the
	// cluster does not meet, not a failed authentication: answer
	// FAILED_PRECONDITION with the gap naming both releases.
	var gap *release.GapError
	if errors.As(err, &gap) {
		return status.Error(codes.FailedPrecondition, gap.Error())
	}
	// A forward whose signed assertion names a forwarding wire version this
	// node does not speak (or none) is a precondition too: the two nodes
	// share no wire format on the channel, the caller's credentials are not
	// at fault.
	var wire *clusterkeys.WireVersionError
	if errors.As(err, &wire) {
		return status.Error(codes.FailedPrecondition, wire.Error())
	}
	return GRPCError(err, codes.Unauthenticated)
}
