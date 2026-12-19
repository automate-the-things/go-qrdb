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

package embedded

import (
	"context"
	"errors"

	"github.com/jeremyhahn/go-qrdb/internal/ceremonyopts"
	"github.com/jeremyhahn/go-qrdb/pkg/api/holderwire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/authfactors/mtls"
	"github.com/jeremyhahn/go-qrdb/pkg/ceremony"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// CeremonyClient implementation
// ---------------------------------------------------------------------------

// CeremonyInitialize starts the initialization ceremony by delegating to the
// injected CeremonyServicer. The embedded transport passes the injected
// CeremonyCA directly and forwards the per-request SO and user PINs from the
// request so that callers can supply credentials on the call itself rather
// than mutating shared service configuration. Per-request PINs take
// precedence over any construction-time configuration; when both are absent
// the ceremony fails closed at the service layer.
//
// t.ceremonyCA is nil whenever this embedding's TLS identity is BYO (no CA
// injected via WithCeremonyCA) -- that is no longer refused here.
// ceremony.CeremonyService.Initialize supports ca == nil directly (the
// embedder's own configured leaf is the server identity, and no CA is
// needed to pin it), refusing only the two admin-credential paths that
// actually need one to sign with (CSR-sign, generate) via the typed
// *ceremony.AdminCredentialRequiresCAError the service layer already
// returns (go-qrdb#560 review item 5).
func (t *Transport) CeremonyInitialize(ctx context.Context, req *transport.CeremonyInitializeRequest) (*transport.CeremonyInitializeResponse, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "CeremonyInitialize")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("CeremonyInitialize", req); err != nil {
		return nil, err
	}
	// CeremonyInitialize is a sealed-window verb (pkg/api/sealedwindow.VerbCeremonyInitialize): public
	// on every transport's boot-time sealed listener, because an embedded node
	// has no IAM store to authenticate against while sealed. It is gated by
	// the CA state (pre-operational) the ceremony service checks, not an RBAC permission.
	if t.ceremonySvc == nil {
		return nil, &NilServiceError{Service: "CeremonyServicer"}
	}
	if req == nil {
		return nil, &InvalidRequestError{Method: "CeremonyInitialize"}
	}
	// The embedded transport's one fixed source (go-qrdb#560 review C):
	// there is no network peer to derive a per-caller address from, but an
	// unauthenticated SO PIN check still must not share auth.CallerPrincipal's
	// "" bucket with every other transport's own anonymous callers on this
	// same node -- an embedder guessing the node SO PIN through this
	// in-process call must not be able to lock out a REST or gRPC caller
	// guessing from a different source, or vice versa.
	ctx = auth.WithRemoteAddr(ctx, "embedded")
	// req.Secret is consumed into a *secure.Buffer by CeremonyInitFrom, which
	// this transport owns and destroys once the ceremony call below has
	// finished with it.
	opts, err := holderwire.CeremonyInitFrom(ctx, req)
	if err != nil {
		return nil, delayed("CeremonyInitialize", err)
	}
	defer ceremonyopts.Release(opts)

	result, err := t.ceremonySvc.CeremonyInitialize(ctx, t.ceremonyCA, opts)
	if err != nil {
		// The admin-credential step must commit on the system shard's
		// leader (service.CeremonyServiceWithLeaderGate); when this
		// embedding is configured with a caller and forwarder
		// (WithReplicaForwarding), forward the identical request to the
		// leader over QUIC, the same way a database-scoped embedded call
		// forwards a per-database refusal, rather than returning the
		// node's own refusal to the embedder (node parity, owner ruling
		// 2026-10-06).
		var notLeader *service.AdminCredentialNotLeaderError
		if errors.As(err, &notLeader) {
			if remote, ok := t.forwardAdminTo(ctx, notLeader, notLeader.LeaderAddress); ok {
				return remote.CeremonyInitialize(ctx, req)
			}
		}
		return nil, delayed("CeremonyInitialize", err)
	}
	// resp carries its own independent copy of result.AdminKeyPEM
	// (holderwire.CeremonyInitTo's bytes.Clone), so wiping result's copy
	// here, now that resp is fully built, cannot affect resp's own bytes
	// (go-qrdb#560 review item 7: every transport, not only REST).
	resp := holderwire.CeremonyInitTo(result)
	result.WipeAdminKeyPEM()
	return resp, nil
}

// CeremonyStatus returns the current ceremony state by delegating to the
// injected CeremonyServicer.
func (t *Transport) CeremonyStatus(ctx context.Context) (*transport.CeremonyStatusResponse, error) {
	ctx, err := t.admit(ctx, "CeremonyStatus")
	if err != nil {
		return nil, err
	}
	if err := t.authorize(ctx, "CeremonyStatus"); err != nil {
		return nil, err
	}
	if t.ceremonySvc == nil {
		return nil, &NilServiceError{Service: "CeremonyServicer"}
	}
	info, err := t.ceremonySvc.CeremonyStatus(ctx)
	if err != nil {
		return nil, delayed("CeremonyStatus", err)
	}
	return &transport.CeremonyStatusResponse{
		State:   info.State,
		SPKIPin: info.SPKIPin,
	}, nil
}

// contextCertThumbprint derives the caller's certificate thumbprint from the
// TLS connection state carried on ctx. It fails closed with
// service.ClientCertRequiredError when no verified peer certificate is
// present.
func contextCertThumbprint(ctx context.Context) (string, error) {
	if ctx == nil {
		return "", &service.ClientCertRequiredError{}
	}
	state := auth.TLSStateFromContext(ctx)
	if state == nil || len(state.PeerCertificates) == 0 {
		return "", &service.ClientCertRequiredError{}
	}
	return mtls.Thumbprint(state.PeerCertificates[0].Raw), nil
}

// claimContext prepares a share claim made through this transport. A claim
// whose ctx carries a verified TLS peer certificate presents it, exactly as on
// a network transport. One with none is in process: there is no connection to
// carry a certificate, so ctx is marked with ceremony.WithInProcessClaim and
// the claim is bound to the holder's enrolled certificate, released only for
// a signature over the fresh claim nonce by that certificate's key.
func claimContext(ctx context.Context) (context.Context, string) {
	if thumb, err := contextCertThumbprint(ctx); err == nil {
		return ctx, thumb
	}
	if ctx == nil {
		ctx = context.Background()
	}
	return ceremony.WithInProcessClaim(ctx), ""
}

// quorumThumbprint derives the caller's certificate thumbprint for a quorum
// submission's provenance, or "" when none is presented (an in-process
// caller, authenticated through requireIdentity's permission.IdentityGated
// check rather than a certificate). Unlike claimContext it does not mark
// ctx with ceremony.WithInProcessClaim: that marker exists for the
// share-CLAIM handshake's certificate-binding fallback
// (pkg/ceremony.claimCertificate), which the quorum handshake never reads,
// so marking ctx for it here would be a no-op.
func quorumThumbprint(ctx context.Context) string {
	thumb, err := contextCertThumbprint(ctx)
	if err != nil {
		return ""
	}
	return thumb
}

// CeremonySignCSR submits a CSR for signing during or after the ceremony
// by delegating to the injected CeremonyServicer.
func (t *Transport) CeremonySignCSR(ctx context.Context, req *transport.SignCSRInitRequest) (*transport.SignCSRInitResponse, error) {
	defer req.WipePINs()
	ctx, err := t.admit(ctx, "CeremonySignCSR")
	if err != nil {
		return nil, err
	}
	if err := transport.RefuseConsumedPINs("CeremonySignCSR", req); err != nil {
		return nil, err
	}
	// CeremonySignCSR is a sealed-window verb (pkg/api/sealedwindow.VerbCeremonySignCSR): public
	// on every transport's boot-time sealed listener, because an embedded node
	// has no IAM store to authenticate against while sealed. It is gated by
	// the SO PIN the ceremony service verifies, not an RBAC permission.
	if t.ceremonySvc == nil {
		return nil, &NilServiceError{Service: "CeremonyServicer"}
	}
	if req == nil {
		return nil, &InvalidRequestError{Method: "CeremonySignCSR"}
	}
	// See CeremonyInitialize's identical injection: this is also an SO
	// PIN check (req.SOPin), so it needs the same fixed per-transport
	// source (go-qrdb#560 review C).
	ctx = auth.WithRemoteAddr(ctx, "embedded")
	soPIN, err := sealOptionalPIN(ctx, req.SOPin)
	if err != nil {
		return nil, delayed("CeremonySignCSR", err)
	}
	defer soPIN.Destroy()
	result, err := t.ceremonySvc.CeremonySignCSR(ctx, req.Username, soPIN, req.CSRPEM, req.Role)
	if err != nil {
		return nil, delayed("CeremonySignCSR", err)
	}
	return &transport.SignCSRInitResponse{
		CertPEM: string(result.CertPEM),
	}, nil
}

// ---------------------------------------------------------------------------
// Request dispatch handlers
// ---------------------------------------------------------------------------

func handleCeremonyInitialize(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*transport.CeremonyInitializeRequest)
	if !ok {
		return &InvalidRequestError{Method: "CeremonyInitialize"}
	}
	result, err := t.CeremonyInitialize(ctx, r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.CeremonyInitializeResponse); ok {
		*out = result
	}
	return nil
}

func handleCeremonyStatus(ctx context.Context, t *Transport, _, resp any) error {
	result, err := t.CeremonyStatus(ctx)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.CeremonyStatusResponse); ok {
		*out = result
	}
	return nil
}

func handleCeremonySignCSR(ctx context.Context, t *Transport, req, resp any) error {
	r, ok := req.(*transport.SignCSRInitRequest)
	if !ok {
		return &InvalidRequestError{Method: "CeremonySignCSR"}
	}
	result, err := t.CeremonySignCSR(ctx, r)
	if err != nil {
		return err
	}
	if out, ok := resp.(**transport.SignCSRInitResponse); ok {
		*out = result
	}
	return nil
}

// ---------------------------------------------------------------------------
// Functional options
// ---------------------------------------------------------------------------

// WithCeremonyService injects a CeremonyServicer into the transport.
func WithCeremonyService(svc service.CeremonyServicer) Option {
	return func(t *Transport) {
		t.ceremonySvc = svc
	}
}

// WithCeremonyCA injects a CeremonyCA into the transport for use during
// initialization.
func WithCeremonyCA(ca ceremony.CeremonyCA) Option {
	return func(t *Transport) {
		t.ceremonyCA = ca
	}
}
