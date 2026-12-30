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
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/holderprofile"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// releaseChannelReplicaForwarding names the replica-forwarding channel in a
// release gap refusal (release.GapError.Channel).
const releaseChannelReplicaForwarding = "replica-forwarding"

// authSourceMetadataKey / authSourceOnBehalf mark an identity that arrived as
// a forwarded on-behalf assertion rather than from a credential presented on
// this connection. The attested-caller gate reads the mark: the certificate on
// such a connection is the forwarding node's, not the subject's.
const (
	authSourceMetadataKey = "auth_source"
	authSourceOnBehalf    = "on_behalf"
)

// isOnBehalfIdentity reports whether identity was built from a forwarded
// on-behalf assertion.
func isOnBehalfIdentity(identity *auth.Identity) bool {
	return identity != nil && identity.Metadata[authSourceMetadataKey] == authSourceOnBehalf
}

// IsOnBehalf reports whether identity is the original caller of a request a
// cluster peer forwarded on its behalf. Such a request is never forwarded
// again.
func IsOnBehalf(identity *auth.Identity) bool { return isOnBehalfIdentity(identity) }

// AuthenticateHTTP authenticates an HTTP request served outside the REST
// middleware -- the MCP endpoint: as the original caller of a request a
// cluster peer forwarded on its behalf (the same verification REST applies),
// otherwise through the authenticator chain. ctx must carry the request's
// credentials (WithTLSState, WithHTTPAuthorization).
func (m *AuthMiddleware) AuthenticateHTTP(ctx context.Context, w http.ResponseWriter, r *http.Request) (context.Context, *auth.Identity, error) {
	if hasOnBehalfAssertion(r) {
		return m.authenticateOnBehalf(ctx, w, r)
	}
	return m.Authenticate(ctx)
}

// hasOnBehalfAssertion reports whether the request carries both on-behalf
// headers (assertion + signature). A request carrying only one is treated as
// not present; verification of the pair fails closed if it is malformed.
func hasOnBehalfAssertion(r *http.Request) bool {
	return r.Header.Get(forward.HeaderAssertion) != "" &&
		r.Header.Get(forward.HeaderSignature) != ""
}

// authenticateOnBehalf verifies a signed on-behalf-of assertion presented by a
// cluster peer (a follower forwarding a write to this leader) and returns a
// context carrying the ORIGINAL caller's identity, with roles re-resolved from
// this node's own authorization store.
//
// The flow is fail-closed at every step:
//
//   - The mTLS peer must present a verified certificate; a request without a
//     peer certificate can never carry an honored assertion.
//   - That peer certificate must not be REVOKED. This path bypasses the
//     authenticator chain, so it applies auth.EnforceRevocation itself rather
//     than inheriting the mTLS authenticator's check.
//   - The peer certificate must be a cluster node's (forward.ClusterPeer),
//     checked BEFORE the body is read: a user or service certificate that
//     chains to the cluster CA can never present an honored assertion, so it
//     must not be able to make this node read anything.
//   - The body is read under forward.MaxBodyBytes, the largest body a node
//     forwards, because its digest is needed for the binding check below.
//   - forward.Verify requires that peer certificate to be a cluster-node SPIFFE
//     certificate, verifies the assertion signature against it, and checks the
//     assertion is unexpired and bound to THIS request (method, path, and body
//     digest). A user/service certificate presenting an assertion, a forged or
//     tampered signature, an expired assertion, or a body/path/method swap are
//     all rejected here.
//   - The verified assertion carries IDENTITY ONLY. Roles are re-resolved via
//     finalizeIdentity from the user store -- the asserted identity is never
//     trusted to carry authorization data.
//
// The request body is buffered to compute its digest for binding verification
// and then restored on r so the downstream handler reads the identical bytes.
func (m *AuthMiddleware) authenticateOnBehalf(ctx context.Context, w http.ResponseWriter, r *http.Request) (context.Context, *auth.Identity, error) {
	chains, err := auth.ResolveVerifiedChains(ctx, r.TLS, m.issuerVerifier)
	if err != nil {
		return ctx, nil, err
	}
	if gerr := m.onBehalfPeerGate(ctx, chains); gerr != nil {
		return ctx, nil, gerr
	}

	// Rolling-upgrades clause (2): the wire version rides in the signed
	// assertion and an unspoken one is refused before the body is read. The
	// assertion's signature is verified first, so the refusal names only
	// versions this cluster peer signed; any other failure falls through to
	// the full verification below and its opaque refusal.
	assertionB64, sigB64 := r.Header.Get(forward.HeaderAssertion), r.Header.Get(forward.HeaderSignature)
	if wireV, relV, ok := forward.SignedVersions(assertionB64, sigB64, chains[0][0]); ok && !forward.SpeaksWireVersion(wireV) {
		return ctx, nil, forwardWireRefusal(wireV, relV, "")
	}

	body, err := drainAndRestoreBody(w, r, forward.MaxBodyBytes)
	if err != nil {
		return ctx, nil, &auth.AuthError{Code: "unauthorized", Message: "cannot read request body for on-behalf binding"}
	}

	return m.authenticateOnBehalfBinding(ctx, chains[0][0],
		assertionB64, sigB64,
		forward.HTTPBinding(r.Method, r.URL.RequestURI(), body))
}

// onBehalfPeerGate admits only a peer that may present an on-behalf assertion
// at all, BEFORE anything the request carries is read. chains are the peer's
// verified certificate chains (auth.ResolveVerifiedChains), leaf first:
//
//   - the leaf must not be revoked. This path never runs the authenticator
//     chain, so it does not inherit the mTLS authenticator's revocation check
//     and applies the same policy itself -- auth.EnforceRevocation is that
//     policy, defined once;
//   - the leaf must be a cluster node's (forward.ClusterPeer). A user or
//     service certificate can never present an honored assertion, so it must
//     not be able to make this node read anything;
//   - with an issuer verifier wired, a chain must have been issued by the
//     cluster CA (IssuerVerifier.IsClusterCA) -- on a node with operator-
//     supplied TLS, the operator's peer CA. forward.ClusterPeer checks only
//     the SPIFFE SAN's shape, and every tenant's Key B CA is trusted on the
//     same listener (pkg/clienttrust), so a Key B leaf carrying a forged node
//     SAN would otherwise present an honored assertion AS THE CLUSTER, up to
//     acting as system admin (go-qrdb#560 review, B2-1). Unknown fails closed.
//
// Every refusal but revocation's is the same opaque error as every
// verification failure. REST, gRPC, the Unix socket and QUIC all pass through
// it.
func (m *AuthMiddleware) onBehalfPeerGate(ctx context.Context, chains [][]*x509.Certificate) error {
	if len(chains) == 0 || len(chains[0]) == 0 {
		return auth.ErrNoPeerCertificate
	}
	peerCert := chains[0][0]
	if rerr := auth.EnforceRevocation(ctx, m.revocation, peerCert); rerr != nil {
		return rerr
	}
	if _, perr := forward.ClusterPeer(peerCert, ""); perr != nil {
		return errOnBehalfRejected
	}
	if m.issuerVerifier == nil {
		return nil
	}
	for _, c := range chains {
		if len(c) >= 2 && m.issuerVerifier.IsClusterCA(ctx, c[1]) {
			return nil
		}
	}
	return errOnBehalfRejected
}

// errOnBehalfRejected is the one opaque refusal of an on-behalf assertion:
// it never says which check failed (a reconnaissance oracle).
var errOnBehalfRejected = &auth.AuthError{Code: "unauthorized", Message: "on-behalf assertion rejected"}

// authenticateOnBehalfBinding verifies an on-behalf assertion, presented by
// peerCert (which onBehalfPeerGate has admitted), against the request binding
// b, and returns a context carrying the ORIGINAL caller's identity with roles
// re-resolved from this node's own authorization store. It is the
// transport-independent half of on-behalf authentication: REST binds the HTTP
// request, gRPC and QUIC bind the protocol, method and payload.
func (m *AuthMiddleware) authenticateOnBehalfBinding(ctx context.Context, peerCert *x509.Certificate, assertionB64, sigB64 string, b forward.Binding) (context.Context, *auth.Identity, error) {
	assertion, verr := forward.VerifyBinding(
		assertionB64,
		sigB64,
		peerCert,
		"", // trust-domain pin: the issuer check above (when m.issuerVerifier
		// is wired) already confirmed the peer chains to the cluster CA, not
		// merely that TLS verified SOME chain; node-SAN presence + signature
		// binding + node-id match establish cluster-peer trust without a
		// separate pin here.
		time.Now(),
		b,
	)
	if verr != nil {
		// Collapse every verification failure to a single opaque
		// unauthorized error: never fall back to node-identity auth, and
		// never leak which check failed (reconnaissance oracle).
		return ctx, nil, &auth.AuthError{Code: "unauthorized", Message: "on-behalf assertion rejected"}
	}

	// Rolling-upgrades clauses (2) and (3) on the replica-forwarding channel:
	// the forwarder negotiates its wire version inside the signed assertion
	// (REST, gRPC and MCP listeners negotiate h2 / http/1.1 by ALPN, so the
	// handshake cannot carry it). A wire version this node does not speak,
	// or none, is refused with the same typed wire-version refusal key
	// delivery returns, before the release check and before any handler:
	// the two releases may be adjacent while the channel shares no wire
	// version. Like the release check, it runs only after the signature,
	// binding, peer and node-id checks passed.
	if !forward.SpeaksWireVersion(assertion.WireVersion) {
		return ctx, nil, forwardWireRefusal(assertion.WireVersion, assertion.ReleaseVersion, assertion.ForwarderNodeID)
	}

	// The forwarder announced its release inside the signed assertion, and a
	// release that is not adjacent to this node's is refused with the typed
	// gap rather than served. This runs only after the signature, binding,
	// peer and node-id checks all passed, so naming both releases is no
	// reconnaissance oracle.
	if err := release.Check(releaseChannelReplicaForwarding, assertion.ReleaseVersion); err != nil {
		slog.Warn("auth/middleware: refused a forward across a release gap",
			"local_release", release.Version(),
			"peer_release", assertion.ReleaseVersion,
			"forwarder_node_id", assertion.ForwarderNodeID)
		return ctx, nil, err
	}

	// A caller that authenticated as a service principal is rebuilt from the
	// principal's own record, read again on this node.
	if assertion.ServicePrincipalID != "" || assertion.ServiceCredentialID != "" {
		return m.authenticateForwardedService(ctx, assertion)
	}
	// A caller that authenticated with a tenant-issued delegation is rebuilt
	// from the delegation certificate itself, verified again on this node.
	if assertion.Delegation != "" {
		return m.authenticateForwardedDelegation(ctx, assertion)
	}

	// Build the caller identity from the VERIFIED assertion. Roles are left
	// empty here and re-resolved from the authorization store by
	// finalizeIdentity -- asserted roles do not exist and are never trusted.
	identity := &auth.Identity{
		Subject:  assertion.Subject,
		TenantID: assertion.TenantID,
		Metadata: map[string]string{
			authSourceMetadataKey: authSourceOnBehalf,
			"forwarder_nodeid":    assertion.ForwarderNodeID,
		},
	}

	// A caller that authenticated with a holder certificate stays a holder:
	// finalizeIdentity never resolves it to a user account. A profile this
	// node does not recognise is refused rather than dropped, because dropping
	// it would resolve the subject to the account of the same name.
	if assertion.HolderProfile != "" {
		if !holderprofile.Is(assertion.HolderProfile) {
			return ctx, nil, &auth.AuthError{Code: "unauthorized", Message: "on-behalf assertion rejected"}
		}
		identity.Metadata[auth.HolderProfileMetadataKey] = assertion.HolderProfile
	} else if userID, ok := auth.ParseUserSubject(assertion.Subject); ok {
		// The forwarding node resolved the caller to an account, so the
		// asserted Subject is its immutable user id: re-resolve that account
		// by id here, never by a name it may since have changed.
		identity.UserID = userID
	}

	// No auth method: the SUBJECT presented nothing here. This is a cluster peer
	// forwarding a call it already authenticated, so the method that let the
	// subject in was observed at that node, not this one. Claiming a method
	// would be inventing one; passing none says so, and the account's
	// permitted-method policy is enforced where the ceremony actually ran.
	return m.finalizeIdentity(ctx, identity, unknownMethod())
}

// forwardWireRefusal is the typed refusal of a forward whose signed
// assertion names a wire version this node does not speak (or none): the
// same *clusterkeys.WireVersionError key delivery returns, naming both
// releases and the versions each side offered, logged once.
func forwardWireRefusal(peerWire, peerRelease, forwarderNodeID string) *clusterkeys.WireVersionError {
	werr := &clusterkeys.WireVersionError{
		Channel: releaseChannelReplicaForwarding,
		Local:   release.Version(),
		Peer:    peerRelease,
		Offered: append([]string(nil), forward.WireVersions...),
	}
	if peerWire != "" {
		werr.PeerProtocols = []string{peerWire}
	}
	slog.Warn("auth/middleware: refused a forward with no common wire version",
		"error", werr.Error(),
		"forwarder_node_id", forwarderNodeID)
	return werr
}

// verifiedPeerCertificate returns the connection's peer certificate leaf,
// or an auth error when none is present.
//
// Every caller of this function runs strictly AFTER the authenticator
// chain already resolved an identity for this same TLS state via
// auth.ResolveVerifiedChain (cert_binding.go and peer_attestation.go both
// read an already-resolved auth.Identity from context before reaching
// here; authenticateOnBehalf, above, now calls ResolveVerifiedChain
// itself directly rather than this function). So when state.VerifiedChains
// is empty -- which it always is on a connection pkg/clienttrust.Pool.Wire
// touched, see ResolveVerifiedChain's own doc comment -- that emptiness
// was ALREADY resolved once, successfully, by whichever authenticator
// admitted this request; state.PeerCertificates[0] is the identical leaf
// ResolveVerifiedChain would return again, without re-deriving the chain
// a second time for what is a SECONDARY check (cert-binding, peer
// attestation), not a fresh trust decision.
func verifiedPeerCertificate(state *tls.ConnectionState) (*x509.Certificate, error) {
	if state == nil {
		return nil, auth.ErrNoPeerCertificate
	}
	if len(state.VerifiedChains) > 0 && len(state.VerifiedChains[0]) > 0 {
		return state.VerifiedChains[0][0], nil
	}
	if len(state.PeerCertificates) == 0 {
		return nil, auth.ErrNoPeerCertificate
	}
	return state.PeerCertificates[0], nil
}

// drainAndRestoreBody reads the request body under limit and restores it on r
// so the downstream handler can read the identical bytes. It returns the
// buffered body (nil for an empty body), or the *http.MaxBytesError of a body
// over limit, having read at most limit+1 bytes of it.
func drainAndRestoreBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, error) {
	if r.Body == nil || r.Body == http.NoBody {
		return nil, nil
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	_ = r.Body.Close()
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(body))
	return body, nil
}
