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

package clusterkeys

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
)

// AdminURLResolver resolves the admin HTTPS base URL for a given Raft address.
// rest.LeaderAdminResolver satisfies this interface (it has a superset of
// methods including Register, but Go duck-typing matches the single method).
type AdminURLResolver interface {
	// ResolveAdminURL returns the admin HTTPS base URL for raftAddr, or ""
	// if the address cannot be resolved.
	ResolveAdminURL(raftAddr string) string
}

// Sender delivers tenant barrier keys from a leader to its follower replicas.
// It resolves each follower's admin URL, fetches its delivery certificate,
// AUTHENTICATES that certificate against the cluster CA and the target node's
// SPIFFE identity, seals the payload with HPKE to the verified key, and POSTs
// the envelope to the receiver endpoint.
//
// The recipient authentication is mandatory and independent of whether the
// transport channel is mTLS: HPKE recipient-binding only protects the key if
// the public key sealed to is the genuine target node's key. Without this the
// no-mTLS fallback would permit an on-path attacker to substitute its own key
// and harvest the root key, so the verification fails closed.
type Sender struct {
	resolver          AdminURLResolver
	client            *http.Client
	caPool            *x509.CertPool
	pinnedTrustDomain string
	logger            *slog.Logger

	// revocation refuses to seal a tenant root key to a recipient whose
	// delivery certificate has been revoked. This is the disclosure half of
	// the same gap the Receiver closes: chain validity and node-SAN match are
	// both satisfied by a revoked certificate, so without this an operator
	// who revokes a compromised node still watches the leader HPKE-seal that
	// node's next tenant root key to it.
	revocation auth.RevocationChecker
}

// NewSender constructs a Sender. The provided http.Client should be configured
// with an mTLS transport presenting the leader node's certificate and trusting
// the cluster CA pool. caPool (the cluster CA roots) and pinnedTrustDomain are
// REQUIRED: the sender uses them to authenticate each recipient's delivery
// certificate before sealing the root key to it. A cluster always has a CA, so
// requiring them is not a dev-mode burden; it closes the MITM disclosure path.
//
// revocation is REQUIRED as a parameter and may be nil as a value, with the
// same meaning and for the same reason as on NewReceiver: nil is "not
// enforced", and it is a parameter so the choice is stated rather than
// defaulted. A leader that skips it will HPKE-seal a tenant root key to a node
// whose certificate the operator has already withdrawn.
func NewSender(resolver AdminURLResolver, client *http.Client, caPool *x509.CertPool, pinnedTrustDomain string, revocation auth.RevocationChecker, logger *slog.Logger) (*Sender, error) {
	if resolver == nil {
		return nil, ErrNilResolver
	}
	if client == nil {
		return nil, ErrNilClient
	}
	if caPool == nil {
		return nil, ErrNilCAPool
	}
	if pinnedTrustDomain == "" {
		return nil, ErrEmptyTrustDomain
	}
	if logger == nil {
		logger = slog.Default()
	}
	return &Sender{
		resolver:          resolver,
		client:            client,
		caPool:            caPool,
		pinnedTrustDomain: pinnedTrustDomain,
		revocation:        revocation,
		logger:            logger,
	}, nil
}

// fetchNodeKey GETs /v1/cluster/nodekey from adminURL, parses the PEM
// certificate, AUTHENTICATES it (chains to the cluster CA AND its node SPIFFE
// SAN equals expectedNodeID, AND it has not been revoked), and only then
// returns the node's ECDSA P-256 delivery public key. This is the trust anchor for HPKE recipient-binding:
// without it the leader would seal the root key to whatever key the network
// returned (an on-path attacker's key under no-mTLS). Fails closed: the sender
// has a concrete expected identity, the node it delivers to.
func (s *Sender) fetchNodeKey(ctx context.Context, adminURL, expectedNodeID string) (*ecdsa.PublicKey, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, adminURL+"/v1/cluster/nodekey", nil)
	if err != nil {
		return nil, errors.Join(ErrNodeKeyFetch, err)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		// The node-key fetch is the delivery's first connection, so a
		// recipient speaking no common key-delivery protocol refuses it.
		if refusal := s.protocolRefusal(expectedNodeID, err); refusal != nil {
			return nil, refusal
		}
		return nil, errors.Join(ErrNodeKeyFetch, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, ErrNodeKeyFetch
	}
	pemData, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, errors.Join(ErrNodeKeyFetch, err)
	}
	block, _ := pem.Decode(pemData)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, ErrDeliveryCert
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, ErrDeliveryCert
	}

	// Authenticate the recipient certificate against the cluster CA. A self-
	// signed or foreign cert (MITM) fails here regardless of channel mTLS.
	if _, err := cert.Verify(x509.VerifyOptions{
		Roots:     s.caPool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		return nil, errors.Join(ErrRecipientUntrusted, err)
	}

	// Bind the recipient to the placement-assigned NodeID via its SPIFFE SAN.
	// Fail closed when the SAN is absent or mismatched — the sender knows
	// exactly which node it intends to seal to.
	nodeID, err := spiffe.NodeFromCert(cert, s.pinnedTrustDomain)
	if err != nil {
		return nil, errors.Join(ErrRecipientUntrusted, err)
	}
	if nodeID.NodeID != expectedNodeID {
		return nil, ErrRecipientNodeMismatch
	}

	// The recipient is the RIGHT node; ask whether it is still a permitted
	// one. A revoked certificate satisfies both checks above, so this is the
	// only place the leader can decline to hand a tenant root key to a node
	// the operator has withdrawn. Policy comes from auth.EnforceRevocation
	// so the sender, the receiver and the authenticator cannot disagree about
	// what "revoked" and "cannot tell" mean.
	if rerr := auth.EnforceRevocation(ctx, s.revocation, cert); rerr != nil {
		if errors.Is(rerr, auth.ErrCertificateRevoked) {
			return nil, errors.Join(ErrRecipientRevoked, rerr)
		}
		return nil, errors.Join(ErrRecipientRevocationUnknown, rerr)
	}

	ecPub, ok := cert.PublicKey.(*ecdsa.PublicKey)
	if !ok || ecPub.Curve != elliptic.P256() {
		return nil, ErrNonP256NodeKey
	}
	return ecPub, nil
}

// SealFor authenticates the target replica's delivery certificate (chains to the
// cluster CA AND its SPIFFE SAN matches target.NodeID) and HPKE-seals plaintext
// to its verified public key, returning the envelope WITHOUT delivering it. It is
// for callers that persist the per-recipient envelope themselves — e.g. a
// cluster-migration coordinator embedding it in a replicated record — rather than
// POSTing it. The same recipient-authentication that protects Deliver applies, so
// the sealed credential is bound to the genuine target node. The caller owns
// plaintext and must wipe it after SealFor returns.
func (s *Sender) SealFor(ctx context.Context, target placement.Replica, meta keydelivery.Meta, plaintext []byte) (*keydelivery.Envelope, error) {
	adminURL := s.resolver.ResolveAdminURL(target.RaftAddr)
	if adminURL == "" {
		return nil, ErrResolveURL
	}
	pub, err := s.fetchNodeKey(ctx, adminURL, target.NodeID)
	if err != nil {
		return nil, err
	}
	env, err := keydelivery.Seal(pub, meta, plaintext)
	if err != nil {
		return nil, errors.Join(ErrDelivery, err)
	}
	return env, nil
}

// Deliver seals plaintext to the given replica's delivery key and POSTs the
// HPKE envelope to the replica's /v1/cluster/keydelivery endpoint.
// The caller owns plaintext and must wipe it after Deliver returns.
func (s *Sender) Deliver(ctx context.Context, target placement.Replica, meta keydelivery.Meta, plaintext []byte) error {
	adminURL := s.resolver.ResolveAdminURL(target.RaftAddr)
	if adminURL == "" {
		return ErrResolveURL
	}
	env, err := s.SealFor(ctx, target, meta, plaintext)
	if err != nil {
		return err
	}
	body, err := json.Marshal(env)
	if err != nil {
		return errors.Join(ErrDelivery, err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		adminURL+"/v1/cluster/keydelivery", bytes.NewReader(body))
	if err != nil {
		return errors.Join(ErrDelivery, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.client.Do(req)
	if err != nil {
		if refusal := s.protocolRefusal(target.NodeID, err); refusal != nil {
			return refusal
		}
		return errors.Join(ErrDelivery, err)
	}
	defer resp.Body.Close()
	// 409: the envelope's release is not adjacent (a release gap); 426: the
	// connection negotiated no key-delivery wire version (a wire-version
	// refusal, whatever the two releases are).
	if resp.StatusCode == http.StatusConflict {
		return deliveryConflict(resp.Body)
	}
	if resp.StatusCode == http.StatusUpgradeRequired {
		return s.wireVersionRefusal(target.NodeID, resp.Body)
	}
	if resp.StatusCode != http.StatusOK {
		return ErrDelivery
	}
	return nil
}

// maxRefusalBytes bounds the refusal body Deliver reads from a receiver.
const maxRefusalBytes = 4 << 10

// deliveryConflict turns a receiver's 409 into the sender's error: a
// *release.GapError (joined with ErrDelivery) naming both releases when the
// receiver refused on a release gap (it carries its release_version only
// then), else ErrDelivery.
func deliveryConflict(body io.Reader) error {
	var refusal struct {
		ReleaseVersion string `json:"release_version"`
	}
	if err := json.NewDecoder(io.LimitReader(body, maxRefusalBytes)).Decode(&refusal); err != nil ||
		refusal.ReleaseVersion == "" {
		return ErrDelivery
	}
	return errors.Join(ErrDelivery, &release.GapError{
		Channel: keyDeliveryChannel,
		Local:   release.Version(),
		Peer:    refusal.ReleaseVersion,
	})
}

<<<<<<< 0c9dabb768e4132abc8ddfbff561985c1a3039a4
<<<<<<< b63e62aa9c810c689e6af3d3dbbddba6fcfe05fc
<<<<<<< 3e80dc23484baa4aed46153843a029d878cf741c
=======
>>>>>>> 3ae242534c0aa1f37469f1346f974a9f6704e129
=======
>>>>>>> d98e15c0ee590a4ac72d9540ffdbc133300c4158
// WireVersionError refuses a node-to-node channel on which the two nodes
// share no wire version (SPEC row rolling-upgrades, clauses (2) and (3)). It
// is not a release gap: the two releases may be adjacent while the channel
// shares no wire version. It names the wire versions on both sides and the
// peer's release.
//
// Key delivery (channel "key-delivery") returns it to the sender when the
// recipient's handshake ends with the no_application_protocol alert or the
// recipient answers 426. Replica forwarding (channel "replica-forwarding")
// returns it on the receiving node when the signed on-behalf assertion names
// a forwarding wire version this node does not speak, or none
// (pkg/auth/middleware); there the peer is the forwarder.
type WireVersionError struct {
	// Channel is the refused node-to-node channel: "key-delivery" or
	// "replica-forwarding".
	Channel string
	// Local is this node's release.
	Local string
	// Peer is the peer's release; empty when it named none.
	Peer string
	// Offered lists the channel's wire versions this node speaks.
	Offered []string
	// PeerProtocols lists the channel's wire versions the peer speaks;
	// empty when it named none.
<<<<<<< 0c9dabb768e4132abc8ddfbff561985c1a3039a4
<<<<<<< b63e62aa9c810c689e6af3d3dbbddba6fcfe05fc
=======
// WireVersionError refuses a key delivery whose connection negotiated no
// key-delivery wire version the recipient speaks (SPEC row rolling-upgrades,
// clauses (2) and (3)): the recipient answered 426. It is not a release gap:
// the two releases may be adjacent while the channel shares no wire version.
// It names the wire versions on both sides and the recipient's release.
type WireVersionError struct {
	// Channel is the refused node-to-node channel, "key-delivery".
	Channel string
	// Local is this node's release.
	Local string
	// Peer is the recipient's release; empty when it named none.
	Peer string
	// Offered lists the key-delivery wire versions this node speaks.
	Offered []string
	// PeerProtocols lists the key-delivery wire versions the recipient
	// speaks; empty when it named none.
>>>>>>> 1f904356efc2b1ccde63e3c83199cacb2bc6f5f1
=======
>>>>>>> 3ae242534c0aa1f37469f1346f974a9f6704e129
=======
>>>>>>> d98e15c0ee590a4ac72d9540ffdbc133300c4158
	PeerProtocols []string
}

// Error names the channel, both sides' wire versions and both releases.
func (e *WireVersionError) Error() string {
	peer := e.Peer
	if peer == "" {
		peer = "unknown"
	}
	peerProtocols := strings.Join(e.PeerProtocols, ", ")
	if peerProtocols == "" {
		peerProtocols = "unknown"
	}
	return "clusterkeys: " + e.Channel + ": no common wire version: this node (release " + e.Local +
<<<<<<< 0c9dabb768e4132abc8ddfbff561985c1a3039a4
<<<<<<< b63e62aa9c810c689e6af3d3dbbddba6fcfe05fc
<<<<<<< 3e80dc23484baa4aed46153843a029d878cf741c
		") speaks [" + strings.Join(e.Offered, ", ") + "], the peer (release " + peer +
=======
		") speaks [" + strings.Join(e.Offered, ", ") + "], the recipient (release " + peer +
>>>>>>> 1f904356efc2b1ccde63e3c83199cacb2bc6f5f1
=======
		") speaks [" + strings.Join(e.Offered, ", ") + "], the peer (release " + peer +
>>>>>>> 3ae242534c0aa1f37469f1346f974a9f6704e129
=======
		") speaks [" + strings.Join(e.Offered, ", ") + "], the peer (release " + peer +
>>>>>>> d98e15c0ee590a4ac72d9540ffdbc133300c4158
		") speaks [" + peerProtocols + "]"
}

// protocolRefusal returns the typed key-delivery refusal when err is the
// recipient's handshake ending with the no_application_protocol alert: the
// recipient speaks none of the key-delivery wire versions this node offered
// (keydelivery.Protocols). That is the condition a 426 reports after a
// handshake that negotiated h2 or http/1.1, so it is the same refusal:
// ErrDelivery joined with a *WireVersionError for the key-delivery channel,
// not a release gap (the two releases may be adjacent). The alert carries
// neither the recipient's release nor its wire versions, so both are
// unknown. Any other err returns nil. The refusal is final: nothing retries
// it.
func (s *Sender) protocolRefusal(nodeID string, err error) error {
	if !noApplicationProtocol(err) {
		return nil
	}
	werr := &WireVersionError{
		Channel: keyDeliveryChannel,
		Local:   release.Version(),
		Offered: append([]string(nil), keydelivery.Protocols...),
	}
	s.logger.Warn("clusterkeys: key delivery refused by the recipient's handshake: no common key-delivery wire version",
		slog.String("target", nodeID),
		slog.String("error", werr.Error()),
		slog.String("handshake_error", err.Error()))
	return errors.Join(ErrDelivery, werr)
}

// wireVersionRefusal maps a 426 answer to a delivery (the connection
// negotiated no key-delivery wire version) to ErrDelivery joined with a
// *WireVersionError naming the wire versions and releases the recipient
// reported. A body it cannot read still yields the typed refusal.
func (s *Sender) wireVersionRefusal(nodeID string, body io.Reader) error {
	var refusal struct {
		Protocols      []string `json:"protocols"`
		ReleaseVersion string   `json:"release_version"`
	}
	_ = json.NewDecoder(io.LimitReader(body, maxRefusalBytes)).Decode(&refusal)
	werr := &WireVersionError{
		Channel:       keyDeliveryChannel,
		Local:         release.Version(),
		Peer:          refusal.ReleaseVersion,
		Offered:       append([]string(nil), keydelivery.Protocols...),
		PeerProtocols: refusal.Protocols,
	}
	s.logger.Warn("clusterkeys: key delivery refused by the recipient: no common key-delivery wire version",
		slog.String("target", nodeID),
		slog.String("error", werr.Error()))
	return errors.Join(ErrDelivery, werr)
<<<<<<< 0c9dabb768e4132abc8ddfbff561985c1a3039a4
<<<<<<< b63e62aa9c810c689e6af3d3dbbddba6fcfe05fc
}

// wireVersionRefusal maps a 426 answer to a delivery (the connection
// negotiated no key-delivery wire version) to ErrDelivery joined with a
// *WireVersionError naming the wire versions and releases the recipient
// reported. A body it cannot read still yields the typed refusal.
func (s *Sender) wireVersionRefusal(nodeID string, body io.Reader) error {
	var refusal struct {
		Protocols      []string `json:"protocols"`
		ReleaseVersion string   `json:"release_version"`
	}
	_ = json.NewDecoder(io.LimitReader(body, maxRefusalBytes)).Decode(&refusal)
	werr := &WireVersionError{
		Channel:       keyDeliveryChannel,
		Local:         release.Version(),
		Peer:          refusal.ReleaseVersion,
		Offered:       append([]string(nil), keydelivery.Protocols...),
		PeerProtocols: refusal.Protocols,
	}
	s.logger.Warn("clusterkeys: key delivery refused by the recipient: no common key-delivery wire version",
		slog.String("target", nodeID),
		slog.String("error", werr.Error()))
	return errors.Join(ErrDelivery, werr)
=======
>>>>>>> 3ae242534c0aa1f37469f1346f974a9f6704e129
=======
>>>>>>> d98e15c0ee590a4ac72d9540ffdbc133300c4158
}

// noApplicationProtocol reports whether err is a TLS handshake the
// recipient ended with the no_application_protocol alert (120, RFC 7301
// section 3.2). crypto/tls surfaces a received alert as an unexported type
// over TCP and as tls.AlertError over QUIC, so the alert's text is matched
// when the typed form is absent.
func noApplicationProtocol(err error) bool {
	var alert tls.AlertError
	if errors.As(err, &alert) {
		return alert == tls.AlertError(120)
	}
	return strings.Contains(err.Error(), "no application protocol")
}

// ownKeyOnEveryNode is the strategies whose barrier every serving node
// initializes with its own key, so none is ever shipped to a follower: a none
// barrier from the owner's claimed init statement, and a passphrase one from
// the owner's init, which the client sends to every serving node, and a
// Shamir one at its holders' first quorum on that node (seal.ArmShamir): its
// key unwraps only through the node's own wrapped-key and roster records,
// which a blob does not carry. A platform-custody barrier is not shipped
// either; DatabaseService never asks.
var ownKeyOnEveryNode = map[seal.StrategyID]bool{
	seal.StrategyNone:       true,
	seal.StrategyPassphrase: true,
	seal.StrategyShamir:     true,
}

// DistributeTenantKey ships the owner-sealed tenant barrier blob to every
// follower replica in p (skipping selfNodeID), verbatim: no plaintext root key
// ever transits. A barrier whose every node holds its own key is not shipped
// at all; see ownKeyOnEveryNode. All replicas are attempted, concurrently;
// errors are accumulated via errors.Join.
func (s *Sender) DistributeTenantKey(
	ctx context.Context,
	p *placement.Placement,
	leaderTenantBarrier *seal.StorageBarrier,
	selfNodeID string,
) error {
	// A barrier not yet initialized -- a tenant's, at create, before its
	// admin initializes it -- has no key to ship; followers reconcile once
	// it does.
	initialized, err := leaderTenantBarrier.Initialized(ctx)
	if err != nil {
		return err
	}
	if !initialized {
		return nil
	}
	// The persisted blob names the strategy: a leader still sealed after a
	// restart has no active one.
	if ownKeyOnEveryNode[leaderTenantBarrier.PersistedStrategy(ctx)] {
		return nil
	}
	errs := make([]error, len(p.Replicas))
	var wg sync.WaitGroup
	for i, replica := range p.Replicas {
		if replica.NodeID == selfNodeID {
			continue // skip the leader itself
		}
		wg.Go(func() {
			errs[i] = s.distributeTo(ctx, p, replica, leaderTenantBarrier)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// distributeTo delivers the tenant barrier blob to one follower replica and
// logs a failure against that replica's node.
func (s *Sender) distributeTo(ctx context.Context, p *placement.Placement, replica placement.Replica, b *seal.StorageBarrier) error {
	meta := keydelivery.Meta{
		TenantID:     p.TenantID,
		Database:     p.Database,
		ShardID:      p.ShardID,
		ReplicaID:    replica.ReplicaID,
		TargetNodeID: replica.NodeID,
		Mode:         keydelivery.ModeSelfManaged,
	}
	err := s.deliverSelfManaged(ctx, replica, meta, b)
	if err != nil {
		s.logger.Error("clusterkeys: delivery failed",
			slog.String("node", replica.NodeID),
			slog.String("mode", string(meta.Mode)),
			slog.String("error", err.Error()))
	}
	return err
}

// deliverSelfManaged exports the sealed root-key blob and delivers it verbatim.
// The blob is at-rest ciphertext sealed by the tenant's strategy; it is wiped
// from the transient buffer after delivery.
func (s *Sender) deliverSelfManaged(ctx context.Context, replica placement.Replica, meta keydelivery.Meta, b *seal.StorageBarrier) error {
	blob, err := b.ExportSealedBlob(ctx)
	if err != nil {
		return err
	}
	defer enclave.Wipe(blob)
	return s.Deliver(ctx, replica, meta, blob)
}
