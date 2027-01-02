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

//go:build !integration

package node

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/delegation"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/middleware"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/cert"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
)

// The two tenants of the client-certificate tests, each with its own login CA.
const (
	certTenant      = "acme"
	certOtherTenant = "globex"
)

// peerStateRecorder keeps the TLS state of the last request that reached the
// authentication chain and declines, so the node's own mTLS authenticator
// decides the request.
type peerStateRecorder struct {
	mu    sync.Mutex
	state *tls.ConnectionState
}

var _ sdk.Authenticator = (*peerStateRecorder)(nil)

func (r *peerStateRecorder) Authenticate(ctx context.Context) (*sdk.Identity, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.state = auth.TLSStateFromContext(ctx)
	return nil, sdk.ErrUnauthenticated
}

func (r *peerStateRecorder) Name() string { return "peer-state-recorder" }

// take returns the recorded state and clears it.
func (r *peerStateRecorder) take() *tls.ConnectionState {
	r.mu.Lock()
	defer r.mu.Unlock()
	s := r.state
	r.state = nil
	return s
}

// clientCertSpec is a client certificate a test signs under a login CA.
type clientCertSpec struct {
	tenantID  string
	name      string
	notBefore time.Time         // zero: a minute ago
	eku       *x509.ExtKeyUsage // nil: client authentication
	grant     *delegation.Grant // non-nil: the certificate carries this delegation
}

// signClientCert signs spec under ca with a lifetime of one hour. The
// certificate names its tenant in the Subject OU and in the SPIFFE ID SAN.
func signClientCert(t *testing.T, ca *clusterLoginCA, spec clientCertSpec) tls.Certificate {
	t.Helper()
	key, _, err := certtest.NewKey()
	require.NoError(t, err)
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	require.NoError(t, err)

	kind, subject, eku := spiffe.KindUser, spec.name, x509.ExtKeyUsageClientAuth
	if spec.eku != nil {
		eku = *spec.eku
	}
	var extensions []pkix.Extension
	if spec.grant != nil {
		kind, subject = spiffe.KindService, auth.ServicePrincipalSubjectPrefix+spec.name
		ext, extErr := spec.grant.Extension()
		require.NoError(t, extErr)
		extensions = append(extensions, ext)
	}
	uris, err := auth.TenantPrincipalURIs(testTrustDomain, spec.tenantID, kind, spec.name)
	require.NoError(t, err)
	notBefore := spec.notBefore
	if notBefore.IsZero() {
		notBefore = time.Now().Add(-time.Minute)
	}
	der, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber:    serial,
		Subject:         pkix.Name{CommonName: subject, OrganizationalUnit: []string{spec.tenantID}},
		URIs:            uris,
		NotBefore:       notBefore,
		NotAfter:        notBefore.Add(time.Hour),
		KeyUsage:        x509.KeyUsageDigitalSignature,
		ExtKeyUsage:     []x509.ExtKeyUsage{eku},
		ExtraExtensions: extensions,
	}, ca.cert, &key.PublicKey, ca.signer)
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(der)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// clientCertNode is a node with a REST listener over mTLS and two tenants,
// each with its own login CA.
type clientCertNode struct {
	*Node
	ca        *qrdbdharness.CA
	admin     tls.Certificate // the system tenant's admin, signed by the operator CA
	logins    clusterLoginCAs
	principal string // the service principal the node accepts delegations for
	peer      *peerStateRecorder
}

func newClientCertNode(t *testing.T) *clientCertNode {
	t.Helper()
	// The role-grant registry is process-wide, so the name is unique to a run.
	principal := "client-cert-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	permission.RegisterRoleGrant(principal, permission.RolesList)
	f := &clientCertNode{
		logins: clusterLoginCAs{
			certTenant:      newClusterLoginCA(t, certTenant+"-login-ca"),
			certOtherTenant: newClusterLoginCA(t, certOtherTenant+"-login-ca"),
		},
		principal: principal,
		peer:      &peerStateRecorder{},
	}
	n, ca, adminKP := newAuthEnforcedRESTNode(t,
		WithCertKeyProviderFactory(f.logins),
		WithServicePrincipal(principal),
		WithAuthenticators(sdk.ChainBeforeMTLS, f.peer),
	)
	admin, err := adminKP.TLSCertificate()
	require.NoError(t, err)
	if admin.Leaf == nil {
		admin.Leaf, err = x509.ParseCertificate(admin.Certificate[0])
		require.NoError(t, err)
	}
	f.Node, f.ca, f.admin = n, ca, admin
	for _, id := range []string{certTenant, certOtherTenant} {
		_, err := n.Services().Tenant.CreateTenant(context.Background(), id, id, tenant.IsolationPrefix, tenanttest.FirstAdmin())
		require.NoErrorf(t, err, "CreateTenant(%s)", id)
	}
	return f
}

// bind creates an account in the tenant spec names and binds the certificate
// to it, as enrolment does.
func (f *clientCertNode) bind(t *testing.T, tenantID, username string, leaf *x509.Certificate) {
	t.Helper()
	ctx := tenant.WithTenantID(context.Background(), tenantID)
	u, err := f.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		Username: username, TenantID: tenantID, WithoutEmailLoginKey: true,
	})
	require.NoError(t, err)
	_, err = f.Services().User.AddCertBinding(ctx, u.ID, user.ComputeSPKIThumbprint(leaf), 0)
	require.NoError(t, err)
}

// revoke revokes leaf in tenantID through the node's certificate provider.
func (f *clientCertNode) revoke(t *testing.T, tenantID string, leaf *x509.Certificate) {
	t.Helper()
	_, err := f.Services().CertProv.RevokeCert(tenant.WithTenantID(context.Background(), tenantID), cert.FormatSerial(leaf.SerialNumber))
	require.NoError(t, err)
}

// listenerRefusal presents client to the node's REST listener and returns the
// error the mTLS authenticator refuses it with, nil when it is admitted. A
// certificate the TLS handshake itself refuses reaches no authenticator; its
// error is the one the listener's authentication chain gives a connection
// presenting it.
func (f *clientCertNode) listenerRefusal(t *testing.T, client tls.Certificate) error {
	t.Helper()
	f.peer.take()
	httpClient := &http.Client{Transport: &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig: &tls.Config{
			RootCAs: f.ca.Pool, MinVersion: tls.VersionTLS13,
			// Present the certificate whatever issuers the listener names, so
			// the listener is what refuses it.
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &client, nil },
		},
	}}
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "https://"+f.Server().RESTAddr()+"/status", http.NoBody)
	require.NoError(t, err)
	resp, httpErr := httpClient.Do(req)
	admitted := false
	state := f.peer.take()
	if httpErr == nil {
		_, _ = io.Copy(io.Discard, resp.Body)
		require.NoError(t, resp.Body.Close())
		// 403 is an authenticated caller without the permission.
		admitted = resp.StatusCode != http.StatusUnauthorized
		require.NotNil(t, state, "an answered request passed the authentication chain")
		require.NotEmpty(t, state.PeerCertificates, "the listener saw the certificate")
		require.Equal(t, client.Certificate[0], state.PeerCertificates[0].Raw)
	} else {
		require.Nil(t, state, "a request the handshake refused must not reach the authentication chain: %v", httpErr)
		state = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{client.Leaf}}
	}

	_, _, chainErr := f.AuthMiddleware().Authenticate(auth.WithTLSState(context.Background(), state))
	require.Equal(t, admitted, chainErr == nil, "listener answered %v (%v), its chain says %v", resp, httpErr, chainErr)
	if chainErr == nil {
		return nil
	}
	// The chain returns an *auth.AuthError as it is and wraps any other error.
	var wrapped *middleware.AuthChainError
	if errors.As(chainErr, &wrapped) {
		require.Error(t, wrapped.Err)
		return wrapped.Err
	}
	return chainErr
}

// requireSameAnswer asserts the listener and the call agree on client: both
// admit it, or both refuse it with the same error. tenantID is the tenant the
// certificate names.
func (f *clientCertNode) requireSameAnswer(t *testing.T, tenantID string, client tls.Certificate) error {
	t.Helper()
	fromListener := f.listenerRefusal(t, client)
	fromCall := f.VerifyClientCertificate(context.Background(), tenantID, []*x509.Certificate{client.Leaf})
	require.Equal(t, fromListener, fromCall)
	return fromCall
}

// TestVerifyClientCertificate_OtherTenantRefused proves a certificate the node
// admits for its own tenant is refused when the host expects another one, in
// both directions between tenants and the system tenant.
func TestVerifyClientCertificate_OtherTenantRefused(t *testing.T) {
	f := newClientCertNode(t)
	alice := signClientCert(t, f.logins[certTenant], clientCertSpec{tenantID: certTenant, name: "alice"})

	for _, tc := range []struct {
		name     string
		leaf     *x509.Certificate
		own      string
		expected string
	}{
		{"another tenant", alice.Leaf, certTenant, certOtherTenant},
		{"the system tenant", alice.Leaf, certTenant, tenantid.System},
		{"a tenant that does not exist", alice.Leaf, certTenant, "no-such-tenant"},
		{"a tenant, for a system certificate", f.admin.Leaf, tenantid.System, certTenant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chain := []*x509.Certificate{tc.leaf}
			require.NoError(t, f.VerifyClientCertificate(context.Background(), tc.own, chain), "its own tenant is accepted")

			err := f.VerifyClientCertificate(context.Background(), tc.expected, chain)
			var named *sdk.ClientCertificateTenantError
			require.ErrorAs(t, err, &named)
			var other *sdk.ClientCertificateOtherTenantError
			require.ErrorAs(t, err, &other)
			require.Equal(t, tc.own, other.TenantID)
			require.Equal(t, tc.expected, other.Expected)
			require.ErrorIs(t, err, sdk.ErrInvalidClientCertificate)

			// The tenant is the argument's, not the one bound to the context.
			err = f.VerifyClientCertificate(tenant.WithTenantID(context.Background(), tc.own), tc.expected, chain)
			require.ErrorAs(t, err, &other)
		})
	}
}

// TestVerifyClientCertificate_UnknownAuthorityRefused proves a certificate no
// client authority of the node signed is refused, also when the caller hands
// the unknown authority over in the chain.
func TestVerifyClientCertificate_UnknownAuthorityRefused(t *testing.T) {
	f := newClientCertNode(t)
	stranger := newClusterLoginCA(t, certTenant+"-login-ca")
	mallory := signClientCert(t, stranger, clientCertSpec{tenantID: certTenant, name: "mallory"})

	err := f.VerifyClientCertificate(context.Background(), certTenant, []*x509.Certificate{mallory.Leaf})
	require.ErrorIs(t, err, sdk.ErrInvalidClientCertificate)

	err = f.VerifyClientCertificate(context.Background(), certTenant, []*x509.Certificate{mallory.Leaf, stranger.cert})
	require.ErrorIs(t, err, sdk.ErrInvalidClientCertificate, "a presented authority is not a trusted one")
}

// TestVerifyClientCertificate_RevokedRefused proves a revoked certificate is
// refused and another one of its tenant is not. The certificate is revoked
// before the node first judges it: the node keeps a not-revoked answer for
// auth.revocation_cache_ttl, on this call as on its listeners.
func TestVerifyClientCertificate_RevokedRefused(t *testing.T) {
	f := newClientCertNode(t)
	alice := signClientCert(t, f.logins[certTenant], clientCertSpec{tenantID: certTenant, name: "alice"})
	bob := signClientCert(t, f.logins[certTenant], clientCertSpec{tenantID: certTenant, name: "bob"})
	check := func(c tls.Certificate) error {
		return f.VerifyClientCertificate(context.Background(), certTenant, []*x509.Certificate{c.Leaf})
	}
	f.revoke(t, certTenant, alice.Leaf)
	require.ErrorIs(t, check(alice), sdk.ErrCertificateRevoked)
	require.NoError(t, check(bob), "another certificate of the tenant stays accepted")
}

// TestVerifyClientCertificate_AgreesWithTheHandshake presents each certificate
// to a listener of the node and hands it to the call: both accept it, or both
// refuse it with the same error.
func TestVerifyClientCertificate_AgreesWithTheHandshake(t *testing.T) {
	f := newClientCertNode(t)
	own, other := f.logins[certTenant], f.logins[certOtherTenant]
	serverAuth := x509.ExtKeyUsageServerAuth

	alice := signClientCert(t, own, clientCertSpec{tenantID: certTenant, name: "alice"})
	f.bind(t, certTenant, "alice", alice.Leaf)
	revoked := signClientCert(t, own, clientCertSpec{tenantID: certTenant, name: "revoked"})
	f.bind(t, certTenant, "revoked", revoked.Leaf)
	f.revoke(t, certTenant, revoked.Leaf)

	accepted := func(t *testing.T, err error) { t.Helper(); require.NoError(t, err) }
	is := func(want error) func(*testing.T, error) {
		return func(t *testing.T, err error) { t.Helper(); require.ErrorIs(t, err, want) }
	}
	for _, tc := range []struct {
		name     string
		tenantID string // the tenant the certificate names
		client   tls.Certificate
		want     func(*testing.T, error)
	}{
		{"accepted", certTenant, alice, accepted},
		{"accepted from the operator's authority", tenantid.System, f.admin, accepted},
		{"other tenant", certTenant, signClientCert(t, other, clientCertSpec{tenantID: certTenant, name: "eve"}), func(t *testing.T, err error) {
			t.Helper()
			var mismatch *sdk.ClientCertificateIssuerMismatchError
			require.ErrorAs(t, err, &mismatch)
		}},
		{"tenant that does not exist", "initech", signClientCert(t, own, clientCertSpec{tenantID: "initech", name: "eve"}), func(t *testing.T, err error) {
			t.Helper()
			var named *sdk.ClientCertificateTenantError
			require.ErrorAs(t, err, &named)
		}},
		{"unknown authority", certTenant, signClientCert(t, newClusterLoginCA(t, "stranger-ca"), clientCertSpec{tenantID: certTenant, name: "alice"}), is(sdk.ErrInvalidClientCertificate)},
		{"revoked", certTenant, revoked, is(sdk.ErrCertificateRevoked)},
		{"expired", certTenant, signClientCert(t, own, clientCertSpec{tenantID: certTenant, name: "alice", notBefore: time.Now().Add(-2 * time.Hour)}), is(sdk.ErrInvalidClientCertificate)},
		{"wrong key usage", certTenant, signClientCert(t, own, clientCertSpec{tenantID: certTenant, name: "alice", eku: &serverAuth}), is(sdk.ErrInvalidClientCertificate)},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.want(t, f.requireSameAnswer(t, tc.tenantID, tc.client)) })
	}
}

// TestVerifyClientCertificate_DelegationAgreesWithTheHandshake proves a
// certificate carrying a tenant-issued delegation gets the listener's answer:
// accepted for the delegating tenant, refused for another principal, under
// another tenant's authority, and once revoked.
func TestVerifyClientCertificate_DelegationAgreesWithTheHandshake(t *testing.T) {
	f := newClientCertNode(t)
	own := f.logins[certTenant]
	delegate := func(ca *clusterLoginCA, principal string) tls.Certificate {
		return signClientCert(t, ca, clientCertSpec{tenantID: certTenant, name: principal, grant: &delegation.Grant{
			Tenant: certTenant, Principal: principal, Scope: []string{string(permission.RolesList)},
		}})
	}
	live := delegate(own, f.principal)
	require.NoError(t, f.requireSameAnswer(t, certTenant, live))

	var other *sdk.ClientCertificateOtherTenantError
	err := f.VerifyClientCertificate(context.Background(), certOtherTenant, []*x509.Certificate{live.Leaf})
	require.ErrorAs(t, err, &other, "a delegation is accepted for the tenant that issued it only")

	require.ErrorIs(t, f.requireSameAnswer(t, certTenant, delegate(own, f.principal+"-x")), auth.ErrForeignDelegationPrincipal)

	var refused *sdk.DelegationRefusedError
	require.ErrorAs(t, f.requireSameAnswer(t, certTenant, delegate(f.logins[certOtherTenant], f.principal)), &refused)

	f.revoke(t, certTenant, live.Leaf)
	require.ErrorIs(t, f.requireSameAnswer(t, certTenant, live), sdk.ErrCertificateRevoked)
}

// TestVerifyClientCertificate_UnusableInputRefused proves an input that names
// no certificate or no tenant is refused with its typed error, and that a
// certificate is judged on its signed bytes, not on the fields the caller
// hands over.
func TestVerifyClientCertificate_UnusableInputRefused(t *testing.T) {
	f := newClientCertNode(t)
	alice := signClientCert(t, f.logins[certTenant], clientCertSpec{tenantID: certTenant, name: "alice"}).Leaf
	valid := []*x509.Certificate{alice}

	for _, tc := range []struct {
		name     string
		tenantID string
		chain    []*x509.Certificate
		want     error
	}{
		{"nil chain", certTenant, nil, sdk.ErrNoPeerCertificate},
		{"empty chain", certTenant, []*x509.Certificate{}, sdk.ErrNoPeerCertificate},
		{"nil leaf", certTenant, []*x509.Certificate{nil}, sdk.ErrInvalidClientCertificate},
		{"nil intermediate", certTenant, []*x509.Certificate{alice, nil}, sdk.ErrInvalidClientCertificate},
		{"no signed bytes", certTenant, []*x509.Certificate{{Subject: alice.Subject, URIs: alice.URIs}}, sdk.ErrInvalidClientCertificate},
		{"empty tenant", "", valid, sdk.ErrNoExpectedClientCertificateTenant},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, f.VerifyClientCertificate(context.Background(), tc.tenantID, tc.chain), tc.want)
		})
	}

	// The same signed bytes with the tenant fields rewritten to globex.
	uris, err := auth.TenantPrincipalURIs(testTrustDomain, certOtherTenant, spiffe.KindUser, "alice")
	require.NoError(t, err)
	altered := *alice
	altered.Subject.OrganizationalUnit = []string{certOtherTenant}
	altered.URIs = uris
	var other *sdk.ClientCertificateOtherTenantError
	require.ErrorAs(t, f.VerifyClientCertificate(context.Background(), certOtherTenant, []*x509.Certificate{&altered}), &other)
	require.Equal(t, certTenant, other.TenantID)
}

// TestVerifyClientCertificate_NotWiredRefused proves a node with no check to
// run refuses rather than accepts: a closed node, a node whose authentication
// is disabled, and a zero Node.
func TestVerifyClientCertificate_NotWiredRefused(t *testing.T) {
	f := newClientCertNode(t)
	alice := []*x509.Certificate{signClientCert(t, f.logins[certTenant], clientCertSpec{tenantID: certTenant, name: "alice"}).Leaf}
	require.NoError(t, f.VerifyClientCertificate(context.Background(), certTenant, alice))
	require.NoError(t, f.Close())
	require.ErrorIs(t, f.VerifyClientCertificate(context.Background(), certTenant, alice), ErrClientCertificateCheckNotWired, "closed")

	disabled := newSharedTenantNode(context.Background(), t)
	require.ErrorIs(t, disabled.VerifyClientCertificate(context.Background(), certTenant, alice), ErrClientCertificateCheckNotWired, "authentication disabled")

	require.ErrorIs(t, (&Node{}).VerifyClientCertificate(context.Background(), certTenant, alice), ErrClientCertificateCheckNotWired, "zero node")
}

// hostRuleError is a host's own refusal of an mtls login.
type hostRuleError struct{}

func (hostRuleError) Error() string { return "host rule refused the login" }

// wrappingMTLSVerifier is a host's verifier around the built-in one: it keeps
// what the built-in verifier answered and then applies the host's own rule.
type wrappingMTLSVerifier struct {
	embedded.FactorVerifier

	mu       sync.Mutex
	answers  []error
	hostRule error
}

func (w *wrappingMTLSVerifier) Verify(ctx context.Context, factor *auth.AuthFactor, challenge transport.VerifyChallenge) (*transport.FactorUsage, error) {
	usage, err := w.FactorVerifier.Verify(ctx, factor, challenge)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.answers = append(w.answers, err)
	if err != nil {
		return nil, err
	}
	if w.hostRule != nil {
		return nil, w.hostRule
	}
	return usage, nil
}

func (w *wrappingMTLSVerifier) last(t *testing.T, calls int) error {
	t.Helper()
	w.mu.Lock()
	defer w.mu.Unlock()
	require.Len(t, w.answers, calls, "every mtls login runs the host's verifier once")
	return w.answers[calls-1]
}

// TestWithLoginFactorVerifier_WrapsTheBuiltInCertificateVerifier proves a host
// can wrap the built-in mtls verifier and register the wrapper: the login runs
// the wrapper, the wrapper sees the built-in verifier's refusals unchanged,
// and its own refusal ends a login the built-in verifier accepts. A node given
// no verifier of the host's own refuses with the same error.
func TestWithLoginFactorVerifier_WrapsTheBuiltInCertificateVerifier(t *testing.T) {
	ca := newClusterLoginCA(t, "factor-ca")
	enrolled := signClientCert(t, ca, clientCertSpec{tenantID: certTenant, name: "alice"}).Leaf
	stranger := signClientCert(t, ca, clientCertSpec{tenantID: certTenant, name: "alice"}).Leaf
	credential := sha256.Sum256(enrolled.Raw)
	tctx := tenant.WithTenantID(context.Background(), certTenant)
	presenting := func(c *x509.Certificate) context.Context {
		return auth.WithTLSState(tctx, &tls.ConnectionState{
			PeerCertificates: []*x509.Certificate{c}, VerifiedChains: [][]*x509.Certificate{{c, ca.cert}},
		})
	}

	// newLogin starts a node with opts, enrols the certificate and returns the
	// login a connection presenting a certificate runs.
	newLogin := func(t *testing.T, opts ...NodeOption) func(context.Context) error {
		t.Helper()
		n := newMemoryNodeWithUser(t, append([]NodeOption{WithSessionIssuer(newFakeSessionIssuer())}, opts...)...)
		u, err := n.Services().User.CreateUser(tctx, &user.CreateUserRequest{
			Username: "alice", TenantID: certTenant, WithoutEmailLoginKey: true,
		})
		require.NoError(t, err)
		embOpts, err := n.buildEmbeddedOpts(n.Services(), nil, false, false)
		require.NoError(t, err)
		tp, err := embedded.New(n.Services().KV, n.Services().Admin, embOpts...)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tp.Close() })
		require.NoError(t, tp.FactorClient().Enroll(tctx, u.ID, transport.Factor{
			Type: transport.FactorTypeMTLS, Label: "laptop", Credential: credential[:],
		}))
		return func(ctx context.Context) error {
			begin, err := tp.LoginClient().BeginLogin(ctx, transport.BeginLoginRequest{Type: transport.FactorTypeMTLS, TenantID: certTenant})
			require.NoError(t, err)
			_, err = tp.LoginClient().FinishLogin(ctx, transport.FinishLoginRequest{
				SessionID: begin.SessionID, Type: transport.FactorTypeMTLS, LookupKey: credential[:],
			})
			return err
		}
	}

	wrapper := &wrappingMTLSVerifier{FactorVerifier: embedded.NewMTLSFactorVerifier()}
	require.Equal(t, transport.FactorTypeMTLS, wrapper.Type())
	wrapped := newLogin(t, WithLoginFactorVerifier(wrapper))
	builtIn := newLogin(t)

	require.NoError(t, builtIn(presenting(enrolled)))
	require.NoError(t, wrapped(presenting(enrolled)))
	require.NoError(t, wrapper.last(t, 1))

	for i, tc := range []struct {
		name string
		ctx  context.Context
	}{
		{"no certificate", tctx},
		{"another certificate", presenting(stranger)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A login reports its verifier's refusal by text; the wrapper is
			// where a host sees the typed one.
			var want, got *transport.FactorVerificationError
			require.ErrorAs(t, builtIn(tc.ctx), &want)
			require.ErrorAs(t, wrapped(tc.ctx), &got)
			require.Equal(t, want.Reason, got.Reason, "both logins report the same refusal")

			var seen *embedded.MTLSProofError
			require.ErrorAs(t, wrapper.last(t, i+2), &seen, "the wrapper sees the typed refusal")
			require.Equal(t, want.Reason, seen.Error())
		})
	}

	wrapper.mu.Lock()
	wrapper.hostRule = hostRuleError{}
	wrapper.mu.Unlock()
	var refused *transport.FactorVerificationError
	require.ErrorAs(t, wrapped(presenting(enrolled)), &refused)
	require.Equal(t, hostRuleError{}.Error(), refused.Reason)
	require.NoError(t, wrapper.last(t, 4), "the built-in verifier accepted; the host's rule refused")
}
