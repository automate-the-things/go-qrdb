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

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/internal/ceremonyopts"
	"github.com/jeremyhahn/go-qrdb/pkg/api/holderwire"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// ---------------------------------------------------------------------------
// Ceremony request types (REST-local, unexported)
// ---------------------------------------------------------------------------

// signCSRRequest is the JSON payload for POST /v1/ceremony/sign-csr.
type signCSRRequest struct {
	Username string           `json:"username"`
	SOPin    transport.Secret `json:"so_pin"`
	CSRPEM   string           `json:"csr_pem"`
	Role     string           `json:"role"`
}

// ---------------------------------------------------------------------------
// Ceremony handlers
// ---------------------------------------------------------------------------

// ceremonyInitBound bounds a ceremony initialize's work, counted from the
// request's arrival. It is longer than serverWriteTimeout: sealing the system
// barrier runs a memory-hard KDF, which a loaded or slow host can take most
// of a minute over.
const ceremonyInitBound = 75 * time.Second

// ceremonyInitWriteBound is how long past its arrival a ceremony initialize
// may take to answer: its bound, and 10 s to reach the next point at which
// the work sees the bound has ended (the KDF does not) and write the answer.
const ceremonyInitWriteBound = ceremonyInitBound + 10*time.Second

// handleCeremonyInitialize handles POST /v1/ceremony/initialize -- performs
// the initialization ceremony using the server's pre-configured CeremonyCA:
// it provisions the SO and User PINs, issues the TLS certificate and, for a
// threshold of two or more, enrols the initial share holders and initializes
// Shamir custody over them.
// Required permission: ceremony:initialize (SO role only).
func (s *Server) handleCeremonyInitialize(w http.ResponseWriter, r *http.Request) {
	if s.ceremonySvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "ceremony"})
		return
	}

	// s.ceremonyCA is nil whenever this node's TLS bundle carries no CA
	// private key (BYO --tls-ca-file/--tls-cert-file/--tls-key-file --
	// ceremonyCAFromBundle's documented (nil, nil) case). That is no
	// longer refused here: ceremony.Initialize supports it directly (the
	// operator's own leaf certificate is the server identity, and the
	// bring-your-own-certificate admin-credential path needs no CA at
	// all), refusing only the two admin-credential paths that actually
	// need one to sign with (CSR-sign, generate) via the typed
	// *ceremony.AdminCredentialRequiresCAError mapErrorJSON already
	// propagates.
	//
	// admin_csr_pem/admin_cert_pem/admin_cert_pool_pem/admin_generate/secret
	// and the system SO's so_username/so_csr_pem/so_cert_pem/so_chain_pem
	// (go-qrdb#1128) round-trip through transport.CeremonyInitializeRequest/Response and
	// the holderwire.CeremonyInitFrom/To conversions below, shared by REST,
	// MCP and the embedded transport, and through the matching
	// CeremonyInitializeRequest/Response protobuf fields and
	// holderpb.CeremonyInitFromPB/ToPB, shared by gRPC, Unix (the same
	// qrdbServiceServer over a different socket) and native QUIC -- every
	// field on every transport (go-qrdb#548 B2). The nil-CA refusal this
	// handler never had was, until go-qrdb#560 review item 5, still present
	// on those other five transports, which is a DIFFERENT gap than missing
	// fields: refusing a BYO-TLS deployment's `qrdb init` outright rather
	// than forwarding a request those transports could already decode in
	// full. All six now forward ca == nil into the service layer exactly as
	// this handler does.
	//
	// The body is read into a []byte, rather than decoded straight off
	// r.Body, so a follower that CeremonyInitialize refuses with
	// *service.AdminCredentialNotLeaderError (the admin-credential step
	// must run on the system shard's leader) can replay the identical
	// request at the leader through the SAME tryForwardWrite/forwardToLeader
	// machinery every other system-shard write already uses, instead of
	// making the operator re-run `qrdb init` against another node by hand.
	body, ok := readBoundedBody(w, r, resolveMaxBodyBytes(s.maxBodyBytes))
	if !ok {
		return
	}
	var req transport.CeremonyInitializeRequest
	// Zero the decoded PIN buffers on every return (go-qrdb#1809). A
	// follower forwards the raw body, not req, so this cannot change what
	// the leader receives.
	defer func() { wipePIN(req.SOPin); wipePIN(req.UserPin) }()
	if err := json.Unmarshal(body, &req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	// req.Secret (wire-encoded as base64, matching
	// transport.BarrierInitializeRequest.Secret's existing convention) is
	// consumed into a *secure.Buffer by CeremonyInitFrom, which this handler
	// owns and destroys once the ceremony call below has finished with it.
	opts, err := holderwire.CeremonyInitFrom(r.Context(), &req)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	defer ceremonyopts.Release(opts)

	// The initialize outlasts the server's WriteTimeout on a slow host, and
	// HTTP/2 resets a stream that does, cancelling the work part-way: the
	// write deadline is moved past the initialize's own bound, so it is
	// answered either way.
	extendWriteDeadline(w, r, ceremonyInitWriteBound)
	ctx, cancel := requestBoundContext(r, ceremonyInitBound)
	defer cancel()
	result, err := s.ceremonySvc.CeremonyInitialize(ctx, s.ceremonyCA, opts)
	if err != nil {
		if s.tryForwardWrite(w, r, body, err) {
			return
		}
		err = ceremonyInitBoundError(r, ctx, err)
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	// The admin key, when the generate path produced one, is wiped from
	// this handler's own copy of result once writeJSON has already
	// serialized and written the response (go-qrdb#548) -- the response
	// itself carries an independent copy (holderwire.CeremonyInitTo's
	// bytes.Clone), so this wipe cannot reach it. Every other transport
	// now wipes the same way (go-qrdb#560 review item 7); WipeAdminKeyPEM
	// is a safe no-op when result carries none.
	defer result.WipeAdminKeyPEM()
	writeJSON(w, holderwire.CeremonyInitTo(result))
}

// ceremonyInitBoundError answers err, a ceremony initialize's failure under
// ctx (the request's ceremonyInitBound context), as the caller should see it,
// as barrierInitBoundError does for a tenant barrier init: the server's own
// bound running out while the caller's context is live is the typed Unavailable
// (quicraft.ErrTimeout, a 503), and every other failure keeps its error. The
// cause is kept in the message only: left in the chain, its DeadlineExceeded
// would classify first.
func ceremonyInitBoundError(r *http.Request, ctx context.Context, err error) error {
	if !errors.Is(err, context.DeadlineExceeded) || ctx.Err() == nil || r.Context().Err() != nil {
		return err
	}
	return fmt.Errorf("ceremony initialize: the server's %v bound ran out (%s): %w", ceremonyInitBound, err.Error(), quicraft.ErrTimeout)
}

// handleCeremonyStatus handles GET /v1/ceremony/status -- returns the
// current ceremony state and SPKI pin.
// Required permission: ceremony:status (SO, Admin, Operator, Auditor).
func (s *Server) handleCeremonyStatus(w http.ResponseWriter, r *http.Request) {
	if s.ceremonySvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "ceremony"})
		return
	}

	info, err := s.ceremonySvc.CeremonyStatus(r.Context())
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, ceremonyStatusToResponse(info))
}

// handleCeremonySignCSR handles POST /v1/ceremony/sign-csr -- signs a CSR
// during the ceremony for an officer or service, returning the issued
// certificate PEM.
// Required permission: ceremony:sign_csr (SO role only).
func (s *Server) handleCeremonySignCSR(w http.ResponseWriter, r *http.Request) {
	if s.ceremonySvc == nil {
		writeErrorJSON(w, http.StatusNotImplemented, &ServiceNotImplementedError{Service: "ceremony"})
		return
	}

	var req signCSRRequest
	// Zero the decoded SO PIN buffer on every return (go-qrdb#1809).
	defer func() { wipePIN(req.SOPin) }()
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeErrorJSON(w, http.StatusBadRequest, &ReadBodyError{Err: err})
		return
	}
	soPIN, err := sealPIN(r.Context(), req.SOPin)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}
	defer soPIN.Destroy()

	result, err := s.ceremonySvc.CeremonySignCSR(r.Context(), req.Username, soPIN, req.CSRPEM, req.Role)
	if err != nil {
		writeErrorJSON(w, mapHTTPError(err), err)
		return
	}

	writeJSON(w, ceremonySignCSRToResponse(result))
}

// ---------------------------------------------------------------------------
// Service-to-transport type mapping helpers
// ---------------------------------------------------------------------------

// ceremonyStatusToResponse converts a CeremonyStatusInfo to a JSON-friendly map.
func ceremonyStatusToResponse(info *service.CeremonyStatusInfo) map[string]interface{} {
	return map[string]interface{}{
		"state":    info.State,
		"spki_pin": info.SPKIPin,
	}
}

// ceremonySignCSRToResponse converts a CeremonySignCSRResult to a
// JSON-friendly map.
func ceremonySignCSRToResponse(r *service.CeremonySignCSRResult) map[string]interface{} {
	return map[string]interface{}{
		"cert_pem": string(r.CertPEM),
	}
}
