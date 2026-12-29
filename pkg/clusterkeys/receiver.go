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

// Package clusterkeys implements the cluster-peer key-transport layer for
// Phase 4c-1c: the leader delivers a dedicated tenant's Raft root-key context
// to the follower nodes hosting its replicas over an mTLS HTTPS endpoint.
//
// Authorization is by node identity (peer cert SPIFFE SAN) plus the replicated
// placement table — NOT user RBAC. The cryptographic guarantee comes from
// HPKE recipient-binding in the keydelivery layer, which ensures only the node
// holding the private key paired to the cert the leader fetched can open the
// envelope.
//
// Receiver handles POST /v1/cluster/keydelivery and GET /v1/cluster/nodekey.
// Sender delivers keys to follower replicas.
package clusterkeys

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// PlacementGetter retrieves a Placement for a (tenant, database) pair.
// placement.Store satisfies this interface directly.
type PlacementGetter interface {
	Get(ctx context.Context, tenantID, database string) (*placement.Placement, error)
}

// Receiver handles incoming cluster key-delivery requests for this node.
// It wraps a keydelivery.Receiver (which enforces HPKE recipient-binding,
// freshness, and replay defense) and adds the cluster transport layer: peer-cert
// authentication, placement-table authorisation, and barrier import.
// maxEnvelopeBytes bounds the delivery request body. A delivery envelope is a
// 32-byte root key (or a small sealed blob) plus HPKE encapsulation, base64 +
// JSON framing, and the metadata — well under 64 KiB. The cap prevents an
// unbounded-body OOM on this RBAC-exempt endpoint.
const maxEnvelopeBytes = 64 << 10

type Receiver struct {
	kd                *keydelivery.Receiver
	registry          *seal.BarrierRegistry
	placements        PlacementGetter
	pinnedTrustDomain string
	selfNodeID        string
	caPool            *x509.CertPool
	deliveryCertPEM   []byte
	logger            *slog.Logger

	// revocation refuses a peer whose certificate has been revoked. This
	// route is on the REST public allowlist, so it never runs the
	// authenticator chain and inherits nothing from it: without this the
	// chain check and the node-SAN check are both satisfied by a revoked
	// certificate and a revoked node keeps taking part in key delivery.
	revocation auth.RevocationChecker

	// admission asks the tenant's placement policy whether this node may hold
	// the tenant's key, beside the placement-table gate.
	admission replicaAdmission

	// credentialKeys answers and sends requests for a credential store's data
	// key (ServeCredentialKeys); nil on a node that does neither.
	credentialKeys *credentialKeys
}

// ackResponse is the JSON body for a successful delivery response.
type ackResponse struct {
	Imported bool `json:"imported"`
}

// malformedOpenErrs are the structurally-bad-request Open errors that warrant a
// 400 (the caller sent garbage). Every OTHER Open failure — wrong target,
// decryption failure, replay, expiry — collapses to a single opaque 403 so the
// status code does not become a reconnaissance oracle (e.g. distinguishing "I
// am/­am not the intended target" or "this nonce was already seen").
var malformedOpenErrs = []error{
	keydelivery.ErrMalformedEnvelope,
	keydelivery.ErrInvalidMeta,
	keydelivery.ErrInvalidMode,
}

// modeImporter is the function type dispatched per delivery Mode. There is
// no DataRoot parameter: the tenant's location comes entirely from the
// catalog's Assignment now (volume.Allocator.Resolve, through
// BarrierRegistry.ImportTenant), which every node -- leader or follower --
// resolves identically, so a follower never needs the leader's placement
// record to tell it where to put the tenant's barrier.
type modeImporter func(ctx context.Context, r *Receiver, meta keydelivery.Meta, plaintext []byte) error

// modeHandlers is the map-based dispatch for delivery modes. Map-based
// dispatch is preferred over switch per project conventions.
var modeHandlers = map[keydelivery.Mode]modeImporter{
	keydelivery.ModeSelfManaged: importSelfManaged,
}

// NewReceiver constructs a Receiver bound to this follower node. caPool is the
// cluster CA every sender's node certificate must chain to; a Receiver built
// with a nil caPool (a cluster without mutual TLS) refuses every delivery,
// because HPKE base mode authenticates no sender.
//
// revocation is REQUIRED as a parameter and may be nil as a value. Nil means
// revocation is not enforced here — the posture of a node with no certificate
// authority wired, and the same one auth.EnforceRevocation takes for a nil
// checker. It is a parameter rather than an option so that every construction
// site states which of the two it chose: this endpoint is one of the three
// places in go-qrdb where a peer certificate is authorized, and the other two
// are not reachable from here to compensate for an omission.
//
// Pass the checker the authentication path already holds
// (middleware.AuthMiddleware.RevocationChecker) rather than building a second
// one over the same provider, so both share one bounded-TTL cache and the
// window in which a freshly revoked certificate still passes is one number for
// the node.
//
// admission is a parameter for the same reason: it decides whether this node
// may serve the envelope's tenant (SPEC row serving-set-placement), and nil is
// "not enforced", the posture of a node that holds no tenant placement
// policies.
func NewReceiver(
	kd *keydelivery.Receiver,
	registry *seal.BarrierRegistry,
	placements PlacementGetter,
	pinnedTrustDomain string,
	selfNodeID string,
	caPool *x509.CertPool,
	revocation auth.RevocationChecker,
	admission replicaAdmission,
	deliveryCertPEM []byte,
	logger *slog.Logger,
) (*Receiver, error) {
	if kd == nil {
		return nil, ErrNilReceiver
	}
	if registry == nil {
		return nil, ErrNilRegistry
	}
	if placements == nil {
		return nil, ErrNilPlacements
	}
	if selfNodeID == "" {
		return nil, ErrEmptySelfNodeID
	}
	if len(deliveryCertPEM) == 0 {
		return nil, ErrEmptyDeliveryCert
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Receiver{
		kd:                kd,
		registry:          registry,
		placements:        placements,
		pinnedTrustDomain: pinnedTrustDomain,
		selfNodeID:        selfNodeID,
		caPool:            caPool,
		revocation:        revocation,
		admission:         admission,
		deliveryCertPEM:   deliveryCertPEM,
		logger:            logger,
	}, nil
}

// Handler returns an http.HandlerFunc for POST /v1/cluster/keydelivery.
// It enforces the following in order:
//
//	a. A client certificate is required (401 without one); it must chain to
//	   the cluster CA (401) and carry a node SPIFFE SAN (401 without one, 403
//	   for a malformed SAN or another trust domain); and the
//	   certificate refused if it has been REVOKED (401) or if its revocation
//	   status cannot be read (503) — see revocationRefusal.
//	b. JSON-decode the keydelivery.Envelope (400 on malformed body).
//	b2. Release check: the sender's announced release must be adjacent to
//	   this node's (release.Check, channel "key-delivery"); a gap answers 409
//	   naming this node's release, before the placement gate and Open, so a
//	   refused envelope consumes no replay nonce.
//	c. Placement-table gate: this node must appear as the replica assigned for
//	   the envelope's (tenant, database, shard, replica) (403 on mismatch).
//	c2. Placement policy: this node must be one the tenant's policy admits,
//	   and an owner-sealed blob is refused for a tenant whose policy requires
//	   attestation (403), before Open, so a refused envelope is not decrypted
//	   and consumes no replay nonce.
//	d. keydelivery.Receiver.Open: HPKE decryption + freshness + replay guard.
//	e. Mode dispatch (map-based) to importSelfManaged; a request for a
//	   credential data key goes to answerCredentialKey instead.
func (r *Receiver) Handler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		ctx := req.Context()

		// --- a: Peer-cert auth -------------------------------------------
		// Only a cluster node delivers keys. HPKE base mode binds the
		// envelope to this node's key but authenticates no sender, so the
		// sender is authenticated here: a client certificate that chains to
		// the cluster CA and names a node. The route is on the REST public
		// allowlist, so a refusal answers as the unauthenticated 401 the
		// authenticator chain would.
		if req.TLS == nil || len(req.TLS.PeerCertificates) == 0 {
			writeJSONError(w, http.StatusUnauthorized, "node client certificate required")
			r.logger.Warn("clusterkeys: key delivery refused: no client certificate")
			return
		}
		{
			leaf := req.TLS.PeerCertificates[0]
			if err := r.verifyCert(leaf); err != nil {
				writeJSONError(w, http.StatusUnauthorized, "client certificate verification failed")
				r.logger.Warn("clusterkeys: peer cert chain invalid",
					slog.String("error", err.Error()))
				return
			}
			if err := r.checkNodeSAN(leaf); errors.Is(err, spiffe.ErrNoNodeSPIFFEID) {
				// A certificate the cluster CA issued that names no node
				// (an operator's or a tenant's) is not a node's.
				writeJSONError(w, http.StatusUnauthorized, "node client certificate required")
				r.logger.Warn("clusterkeys: key delivery refused: client certificate names no node")
				return
			} else if err != nil {
				writeJSONError(w, http.StatusForbidden, "node identity mismatch")
				r.logger.Warn("clusterkeys: node SAN mismatch",
					slog.String("self", r.selfNodeID),
					slog.String("error", err.Error()))
				return
			}
			// A revoked peer must not take part in key delivery. Neither check
			// above sees revocation: a revoked certificate still chains to the
			// cluster CA and still carries its node SAN. This route is on the
			// REST public allowlist and never reaches the authenticator chain,
			// so the policy is applied here rather than inherited — from
			// auth.EnforceRevocation, its single definition, so this is not a
			// third copy of a three-way fail-open/fail-closed decision.
			if rerr := auth.EnforceRevocation(ctx, r.revocation, leaf); rerr != nil {
				code, msg := revocationRefusal(rerr)
				writeJSONError(w, code, msg)
				r.logger.Warn("clusterkeys: peer certificate refused by revocation policy",
					slog.Int("status", code),
					slog.String("error", rerr.Error()))
				return
			}
		}

		// --- a2: wire version -------------------------------------------
		// Key delivery negotiates its wire version by ALPN (SPEC rolling
		// upgrades clause (2)): the listener offers keydelivery.Protocols
		// and a sender offering none of them is refused by the handshake
		// with the no_application_protocol alert. A peer that reached this
		// handler without negotiating one (no ALPN, or h2/http/1.1) speaks
		// no key-delivery version this node knows: refuse it before
		// decoding anything.
		if !keydelivery.Negotiated(req.TLS.NegotiatedProtocol) {
			writeProtocolRefusal(w)
			r.logger.Warn("clusterkeys: key delivery refused: no key-delivery protocol negotiated",
				slog.String("negotiated", req.TLS.NegotiatedProtocol))
			return
		}
		// The sender also names its wire versions in a request header
		// (rolling-upgrades clause (2)); none spoken is refused here,
		// before the body is read.
		if offered, ok := keydelivery.SpeaksHeader(req.Header.Get(keydelivery.HeaderWireVersions)); !ok {
			writeProtocolRefusal(w)
			r.logger.Warn("clusterkeys: key delivery refused: no key-delivery wire version in the request header",
				slog.Any("offered", offered))
			return
		}

		// --- b: decode envelope ------------------------------------------
		// Bound the body: the endpoint is RBAC-exempt, so an unbounded body
		// from even an authenticated peer is an OOM
		// DoS vector. A delivery is a 32-byte key plus HPKE overhead or a small
		// sealed blob — maxEnvelopeBytes is generous.
		req.Body = http.MaxBytesReader(w, req.Body, maxEnvelopeBytes)
		var env keydelivery.Envelope
		if err := json.NewDecoder(req.Body).Decode(&env); err != nil {
			writeJSONError(w, http.StatusBadRequest, "malformed envelope")
			return
		}

		// --- b2: release check -------------------------------------------
		// Key delivery negotiates its wire version like enrolment: the
		// sender announces its release in the envelope (bound into the HPKE
		// info, so a rewrite fails Open) and a release that is not adjacent
		// is refused here, before the placement gate and Open, so nothing
		// is decrypted and the replay nonce stays unconsumed.
		if err := release.Check(keyDeliveryChannel, env.ReleaseVersion); err != nil {
			r.logger.Warn("clusterkeys: key delivery refused: release gap",
				slog.String("local_release", release.Version()),
				slog.String("peer_release", env.ReleaseVersion),
				slog.String("tenant", env.TenantID))
			writeGapRefusal(w, err)
			return
		}

		// --- c: placement gate -------------------------------------------
		p, err := r.placementOf(ctx, env.Meta)
		if err != nil {
			writeJSONError(w, http.StatusForbidden, "placement gate rejected")
			r.logger.Warn("clusterkeys: placement lookup failed",
				slog.String("tenant", env.TenantID),
				slog.String("database", env.Database),
				slog.String("error", err.Error()))
			return
		}
		replica, ok := p.ReplicaForNode(r.selfNodeID)
		if !ok || replica.ReplicaID != env.ReplicaID || p.ShardID != env.ShardID {
			writeJSONError(w, http.StatusForbidden, "placement gate rejected")
			r.logger.Warn("clusterkeys: placement gate denied: shard/replica mismatch",
				slog.String("tenant", env.TenantID),
				slog.String("database", env.Database),
				slog.Uint64("envelope_replica", env.ReplicaID),
				slog.Uint64("envelope_shard", env.ShardID))
			return
		}

		// --- c2: placement policy ----------------------------------------
		// The placement table may still name a node the tenant's policy no
		// longer admits, and a sender on an older view may still deliver.
		if err := admitDelivery(ctx, r.admission, replica, env.Meta); err != nil {
			writeJSONError(w, http.StatusForbidden, "placement gate rejected")
			r.logger.Warn("clusterkeys: key delivery refused by the tenant's placement policy",
				slog.String("tenant", env.TenantID),
				slog.String("database", env.Database),
				slog.String("error", err.Error()))
			return
		}

		// --- d: HPKE open ------------------------------------------------
		plaintext, openErr := r.kd.Open(&env)
		if openErr != nil {
			code := httpCodeForOpenErr(openErr)
			writeJSONError(w, code, "key delivery rejected")
			r.logger.Warn("clusterkeys: envelope open failed",
				slog.String("tenant", env.TenantID),
				slog.Int("status", code))
			return
		}
		defer enclave.Wipe(plaintext)

		// A request for a credential data key is answered with an envelope,
		// not imported.
		if env.Mode == keydelivery.ModeCredentialKeyRequest {
			r.answerCredentialKey(ctx, w, req.TLS.PeerCertificates[0], p, env.Meta, plaintext)
			return
		}

		// --- e: mode dispatch (map-based) --------------------------------
		handler, known := modeHandlers[env.Mode]
		if !known {
			writeJSONError(w, http.StatusBadRequest, "unknown delivery mode")
			return
		}
		if importErr := handler(ctx, r, env.Meta, plaintext); importErr != nil {
			if errors.Is(importErr, seal.ErrAlreadyInitialized) ||
				errors.Is(importErr, seal.ErrTenantAlreadyExists) {
				// Idempotent: key already installed by a prior delivery.
				writeJSON(w, http.StatusOK, ackResponse{Imported: true})
				return
			}
			writeJSONError(w, http.StatusInternalServerError, "key import failed")
			r.logger.Error("clusterkeys: barrier import failed",
				slog.String("tenant", env.TenantID),
				slog.String("mode", string(env.Mode)),
				slog.String("error", importErr.Error()))
			return
		}

		writeJSON(w, http.StatusOK, ackResponse{Imported: true})
	}
}

// NodeKeyHandler returns an http.HandlerFunc for GET /v1/cluster/nodekey.
// It returns this node's delivery certificate PEM so senders can extract
// the ECDSA P-256 public key for HPKE-sealing.
func (r *Receiver) NodeKeyHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/x-pem-file")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(r.deliveryCertPEM)
	}
}

// verifyCert checks that cert chains to the cluster CA pool for client
// authentication. With no CA pool configured it fails with ErrNoClusterCA.
func (r *Receiver) verifyCert(cert *x509.Certificate) error {
	if r.caPool == nil {
		return ErrNoClusterCA
	}
	opts := x509.VerifyOptions{
		Roots:     r.caPool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	_, err := cert.Verify(opts)
	return err
}

// checkNodeSAN verifies the peer cert carries a valid cluster-node SPIFFE SAN
// under r.pinnedTrustDomain. It does NOT check which node the sender is:
// the sender is the leader delivering a key TO this follower, so its node ID
// will always differ from r.selfNodeID. The HPKE recipient-binding and the
// placement gate already enforce that only the correct target node can consume
// the envelope; this check adds defence-in-depth by ensuring the sender is at
// minimum a cluster peer (holds a CA-signed cert with a node SAN). A certificate
// with no node SAN fails with spiffe.ErrNoNodeSPIFFEID: it is not a node's.
func (r *Receiver) checkNodeSAN(cert *x509.Certificate) error {
	_, err := spiffe.NodeFromCert(cert, r.pinnedTrustDomain)
	return err
}

// revocationRefusal maps an auth.EnforceRevocation refusal to the status and
// body this endpoint answers with.
//
// The two outcomes get DIFFERENT codes on purpose, and neither is the opaque
// 403 the Open failures collapse to. Revocation status is not a
// reconnaissance oracle: the answer is about the certificate the caller
// itself presented, so it tells a caller nothing it could not read off its
// own credential.
//
//   - revoked -> 401, the same code the mTLS authenticator's cert_revoked
//     produces. Retrying is pointless and the sender should say so in its log
//     rather than treat a withdrawn identity as a transient delivery failure.
//   - status unknown -> 503. FAIL CLOSED, but as a refusal rather than a
//     denial: the peer certificate may be perfectly good and this node could
//     not read replicated revocation state, so the honest answer is "retry",
//     not "your credential is bad".
//
// Any other shape lands on 503 as well. EnforceRevocation produces only these
// two today; a future third has to be a refusal-with-retry until someone
// decides otherwise here, which is the safe default for an unclassified
// authorization failure.
func revocationRefusal(err error) (int, string) {
	if errors.Is(err, auth.ErrCertificateRevoked) {
		return http.StatusUnauthorized, "client certificate has been revoked"
	}
	return http.StatusServiceUnavailable, "certificate revocation status unavailable"
}

// httpCodeForOpenErr maps a keydelivery Open error to an HTTP status code.
// Structurally-malformed requests get 400; all authz/crypto rejections collapse
// to a single opaque 403 to avoid a reconnaissance oracle.
func httpCodeForOpenErr(err error) int {
	for _, sentinel := range malformedOpenErrs {
		if errors.Is(err, sentinel) {
			return http.StatusBadRequest
		}
	}
	return http.StatusForbidden
}

// importSelfManaged handles ModeSelfManaged: treat the plaintext as the
// already-sealed blob and call BarrierRegistry.ImportTenant. The barrier
// remains sealed; the tenant unseals later.
func importSelfManaged(ctx context.Context, r *Receiver, meta keydelivery.Meta, plaintext []byte) error {
	_, err := r.registry.ImportTenant(ctx, meta.TenantID, plaintext)
	return err
}

// writeJSON writes a JSON-encoded value with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeJSONError writes a JSON error response body.
func writeJSONError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

// writeGapRefusal answers a key delivery refused on a release gap: 409 with
// the error and this node's release, so the sender reports a typed
// *release.GapError naming both releases.
func writeGapRefusal(w http.ResponseWriter, err error) {
	writeJSON(w, http.StatusConflict, map[string]string{
		"error":           err.Error(),
		"release_version": release.Version(),
	})
}

// writeProtocolRefusal answers a delivery that negotiated no key-delivery
// wire version: 426 naming the protocols this node speaks, which the sender
// maps to the same typed refusal as the handshake's no_application_protocol
// alert.
func writeProtocolRefusal(w http.ResponseWriter) {
	w.Header().Set("Upgrade", strings.Join(keydelivery.Protocols, ", "))
	writeJSON(w, http.StatusUpgradeRequired, map[string]any{
		"error":           "key delivery protocol not negotiated",
		"protocols":       keydelivery.Protocols,
		"release_version": release.Version(),
	})
}
