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

package nodeintro

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

const (
	// membershipTimeout bounds one read of the committed membership, which a
	// node that is no member, or a cluster without a leader, cannot serve.
	membershipTimeout = 5 * time.Second

	// auditComponent labels the refusal's record in the audit gate's metrics.
	auditComponent = "cluster-introduction"
	// auditAction is the action of a refused introduction's record.
	auditAction = "cluster_introduction"
)

// ErrIncompleteConfig reports a Config that lacks what the service decides by.
var ErrIncompleteConfig = errors.New("nodeintro: the replica number, membership reader, join ledger and advertiser are required")

// errNoClusterCA refuses every caller of a node without a cluster authority.
var errNoClusterCA = errors.New("nodeintro: no cluster certificate authority")

// Advertiser publishes the advertisement of a node that cannot publish its own
// yet (*joinadvertise.Advertiser).
type Advertiser interface {
	AdvertiseJoiner(ctx context.Context, replicaID uint64, raftAddress string, features []string, releaseVersion string) error
}

// identityLedger is what the service asks the join ledger
// (*clusterenroll.MemberLedger): the identity recorded for the node at addr,
// or "" when there is none. A replica number recorded for another address is
// refused with *memberidentity.AddressMismatchError. system is the system
// shard's committed membership.
type identityLedger interface {
	AdmittedIdentity(ctx context.Context, shardID, replicaID uint64, addr, override string, system *memberidentity.Membership) (string, error)
}

// Config is what a node's side of the service is built from.
type Config struct {
	// ReplicaID is this node's replica number in the system shard.
	ReplicaID uint64
	// TrustDomain is the cluster trust domain a node certificate names. It is
	// required.
	TrustDomain string
	// CACertPool is the cluster authority a caller's certificate chains to;
	// nil refuses every caller.
	CACertPool *x509.CertPool
	// Revocation refuses a revoked certificate; nil enforces none.
	Revocation auth.RevocationChecker
	// Members reads the system shard's committed membership.
	Members clusterenroll.MemberSource
	// Ledger is the join ledger: the identities the cluster admitted.
	Ledger identityLedger
	// Advertiser publishes the advertisement of a node that agrees with it.
	Advertiser Advertiser
	// Audit records every refused introduction under AuditPolicy. A node
	// without an audit log cannot record one: it answers as AuditPolicy says
	// for a record that was not written.
	Audit       audit.AuditLogger
	AuditPolicy audit.FailurePolicy
	// Logger receives the service's logs; nil is slog.Default.
	Logger *slog.Logger
}

// Service answers the two requests on a node.
type Service struct {
	cfg Config
	// member remembers the last committed membership read: a member that has
	// lost its leader still knows that it is in a cluster.
	member atomic.Bool
}

// NewService returns the service of a node. It refuses a configuration that
// lacks what the service decides by, or whose trust domain is none.
func NewService(cfg Config) (*Service, error) {
	if cfg.ReplicaID == 0 || cfg.Members == nil || cfg.Ledger == nil || cfg.Advertiser == nil {
		return nil, ErrIncompleteConfig
	}
	// An empty trust domain matches every node certificate.
	if err := spiffe.ValidateTrustDomain(cfg.TrustDomain); err != nil {
		return nil, fmt.Errorf("nodeintro: cluster trust domain: %w", err)
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Service{cfg: cfg}, nil
}

// FormationHandler answers GET /v1/cluster/formation: whether this node is in
// a cluster. A node that cannot tell answers 503, never "no", since a "no" may
// lead the asker to found another cluster. It writes nothing.
func (s *Service) FormationHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if _, _, ok := s.admitCaller(w, r, http.MethodGet); !ok {
			return
		}
		in := false
		members, err := s.membership(r.Context())
		switch {
		case err == nil:
			in = isMember(members, s.cfg.ReplicaID)
			s.member.Store(in)
		case s.member.Load():
			in = true
		default:
			s.cfg.Logger.Warn("cluster formation question not answered: the membership cannot be read",
				slog.String("error", err.Error()))
			refuse(w, http.StatusServiceUnavailable, "this node cannot tell whether it is in a cluster")
			return
		}
		writeJSON(w, http.StatusOK, FormationAnswer{InCluster: in, ReleaseVersion: release.Version()})
	}
}

// IntroductionHandler answers POST /v1/cluster/introduction. It publishes the
// advertisement of the node only when the join ledger holds, for the address
// and the number the node gives, the identity of the certificate on the
// connection. Any other introduction writes nothing and is audited. A node that
// is a member already publishes its own advertisement, so nothing is written
// for it either.
func (s *Service) IntroductionHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		leaf, node, ok := s.admitCaller(w, r, http.MethodPost)
		if !ok {
			return
		}
		var in Introduction
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes)).Decode(&in); err != nil {
			refuse(w, http.StatusBadRequest, "malformed introduction")
			return
		}
		if in.ReplicaID == 0 || in.Address == "" {
			refuse(w, http.StatusBadRequest, "an introduction names a replica number and an address")
			return
		}
		s.introduce(w, r, memberidentity.FromPublicKeyInfo(leaf.RawSubjectPublicKeyInfo), node, in)
	}
}

// introduce decides on a well-formed introduction of the node that holds
// identity. The identity is decided first: only a node the cluster knows hears
// about its release, and a refused identity is audited whatever its release.
func (s *Service) introduce(w http.ResponseWriter, r *http.Request, identity string, node spiffe.NodeIdentity, in Introduction) {
	ctx := r.Context()
	members, err := s.membership(ctx)
	if err != nil {
		s.unavailable(w, node, "the membership cannot be read", err)
		return
	}
	if isMember(members, in.ReplicaID) {
		if members.Identities[in.ReplicaID] != identity {
			s.refuseIdentity(w, r, node, in, "the replica number belongs to a member with another identity")
			return
		}
		if s.releaseFits(w, node, in) {
			writeJSON(w, http.StatusOK, IntroductionAnswer{Member: true})
		}
		return
	}
	recorded, err := s.cfg.Ledger.AdmittedIdentity(ctx, shard.ShardKV, in.ReplicaID, in.Address, "", members)
	var mismatch *memberidentity.AddressMismatchError
	switch {
	case errors.As(err, &mismatch):
		s.refuseIdentity(w, r, node, in, "the replica number is recorded for another node")
		return
	case err != nil:
		s.unavailable(w, node, "the join ledger cannot be read", err)
		return
	case recorded == "":
		s.refuseIdentity(w, r, node, in, "the join ledger holds no identity for the address")
		return
	case recorded != identity:
		s.refuseIdentity(w, r, node, in, "the join ledger holds another identity for the address")
		return
	}
	numbered, err := s.numberRecordedFor(ctx, in, members)
	switch {
	case err != nil:
		s.unavailable(w, node, "the join ledger cannot be read", err)
		return
	case !numbered:
		s.refuseIdentity(w, r, node, in, "the join ledger does not hold the replica number for the address")
		return
	}
	if !s.releaseFits(w, node, in) {
		return
	}
	if err := s.cfg.Advertiser.AdvertiseJoiner(ctx, in.ReplicaID, in.Address, in.Features, in.ReleaseVersion); err != nil {
		s.unavailable(w, node, "the advertisement cannot be written", err)
		return
	}
	writeJSON(w, http.StatusOK, IntroductionAnswer{})
}

// numberRecordedFor reports whether the join ledger records the replica number
// for the address of the introduction. The identity the ledger returns for an
// address does not say which number it was admitted under, so the ledger is
// asked for this member's own address: it refuses a number recorded for
// another node and names the address that holds it.
func (s *Service) numberRecordedFor(ctx context.Context, in Introduction, members *memberidentity.Membership) (bool, error) {
	own, ok := memberAddress(members, s.cfg.ReplicaID)
	if !ok {
		return false, errNotAMember
	}
	_, err := s.cfg.Ledger.AdmittedIdentity(ctx, shard.ShardKV, in.ReplicaID, own, "", members)
	var held *memberidentity.AddressMismatchError
	if errors.As(err, &held) {
		return held.Committed == in.Address, nil
	}
	return false, err
}

// releaseFits reports whether the node's release may be in a cluster with this
// one, and answers 409 with the gap when it may not.
func (s *Service) releaseFits(w http.ResponseWriter, node spiffe.NodeIdentity, in Introduction) bool {
	err := release.Check(channel, in.ReleaseVersion)
	if err == nil {
		return true
	}
	s.cfg.Logger.Warn("introduction refused: release gap",
		slog.String("node", node.String()), slog.String("error", err.Error()))
	writeJSON(w, http.StatusConflict, refusal{Error: err.Error(), ReleaseVersion: release.Version()})
	return false
}

// refuseIdentity audits an introduction whose identity the ledger does not
// vouch for and answers 403. The caller is told no more than that: what the
// ledger holds is in the audit record and this node's log.
func (s *Service) refuseIdentity(w http.ResponseWriter, r *http.Request, node spiffe.NodeIdentity, in Introduction, reason string) {
	clientIP, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		clientIP = r.RemoteAddr
	}
	s.cfg.Logger.Warn("introduction refused",
		slog.String("node", node.String()),
		slog.Uint64("replica_id", in.ReplicaID),
		slog.String("address", in.Address),
		slog.String("reason", reason))
	if s.cfg.Audit == nil && s.cfg.AuditPolicy != audit.FailOpen {
		s.cfg.Logger.Error("the refusal is not recorded: this node has no audit log",
			slog.String("node", node.String()), slog.String("policy", s.cfg.AuditPolicy.String()))
		refuse(w, http.StatusServiceUnavailable, "the refusal could not be recorded")
		return
	}
	err = audit.EmitGated(r.Context(), s.cfg.Audit, auditComponent, s.cfg.AuditPolicy, audit.AuditEvent{
		Actor:    node.String(),
		Resource: "cluster:member:" + strconv.FormatUint(in.ReplicaID, 10),
		Action:   auditAction,
		Outcome:  audit.OutcomeDenied + ":" + reason,
		ClientIP: clientIP,
		Attributes: map[string]any{
			"address": in.Address,
		},
	})
	if err != nil {
		refuse(w, http.StatusServiceUnavailable, "the refusal could not be recorded")
		return
	}
	refuse(w, http.StatusForbidden, "the cluster has not admitted this node under this number, address and certificate")
}

// unavailable answers an introduction this node cannot decide on now.
func (s *Service) unavailable(w http.ResponseWriter, node spiffe.NodeIdentity, reason string, err error) {
	s.cfg.Logger.Warn("introduction not decided",
		slog.String("node", node.String()),
		slog.String("reason", reason),
		slog.String("error", err.Error()))
	refuse(w, http.StatusServiceUnavailable, reason)
}

// admitCaller refuses a request with another method, one whose certificate is
// not a cluster node's, and one that shares no wire version, all before its
// body is read. The routes are on the REST listener's pre-authentication
// allowlist, so no caller is authenticated before this.
func (s *Service) admitCaller(w http.ResponseWriter, r *http.Request, method string) (*x509.Certificate, spiffe.NodeIdentity, bool) {
	var node spiffe.NodeIdentity
	if r.Method != method {
		w.Header().Set("Allow", method)
		refuse(w, http.StatusMethodNotAllowed, "method not allowed")
		return nil, node, false
	}
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
		refuse(w, http.StatusUnauthorized, "node client certificate required")
		return nil, node, false
	}
	leaf := r.TLS.PeerCertificates[0]
	if err := s.verifyChain(r.TLS.PeerCertificates); err != nil {
		s.cfg.Logger.Warn("node request refused: client certificate not verified", slog.String("error", err.Error()))
		refuse(w, http.StatusUnauthorized, "client certificate verification failed")
		return nil, node, false
	}
	node, err := spiffe.NodeFromCert(leaf, s.cfg.TrustDomain)
	switch {
	case errors.Is(err, spiffe.ErrNoNodeSPIFFEID):
		refuse(w, http.StatusUnauthorized, "node client certificate required")
		return nil, node, false
	case err != nil:
		s.cfg.Logger.Warn("node request refused: node identity not accepted", slog.String("error", err.Error()))
		refuse(w, http.StatusForbidden, "node identity mismatch")
		return nil, node, false
	}
	if err := s.checkRevocation(r.Context(), leaf); err != nil {
		s.cfg.Logger.Warn("node request refused by the revocation policy",
			slog.String("node", node.String()), slog.String("error", err.Error()))
		if errors.Is(err, auth.ErrCertificateRevoked) {
			refuse(w, http.StatusUnauthorized, "client certificate has been revoked")
		} else {
			refuse(w, http.StatusServiceUnavailable, "certificate revocation status unavailable")
		}
		return nil, node, false
	}
	if !negotiated(r.TLS.NegotiatedProtocol) {
		w.Header().Set("Upgrade", strings.Join(Protocols, ", "))
		writeJSON(w, http.StatusUpgradeRequired, refusal{
			Error:          "no wire version in common",
			ReleaseVersion: release.Version(),
			Protocols:      Protocols,
		})
		return nil, node, false
	}
	return leaf, node, true
}

// checkRevocation returns nil only for a certificate the revocation state
// answered for and does not list. auth.EnforceRevocation admits a caller while
// that state is sealed, for listeners that serve nothing then; these requests
// are answered in the sealed window.
func (s *Service) checkRevocation(ctx context.Context, leaf *x509.Certificate) error {
	if s.cfg.Revocation == nil {
		return nil
	}
	revoked, err := s.cfg.Revocation.IsCertRevoked(ctx, leaf)
	switch {
	case err != nil:
		return &auth.RevocationCheckError{Err: err}
	case revoked:
		return auth.ErrCertificateRevoked
	}
	return nil
}

// verifyChain checks that the caller's certificate chains to the cluster
// authority for client authentication, through the intermediates it sent.
func (s *Service) verifyChain(chain []*x509.Certificate) error {
	if s.cfg.CACertPool == nil {
		return errNoClusterCA
	}
	opts := x509.VerifyOptions{
		Roots:         s.cfg.CACertPool,
		Intermediates: x509.NewCertPool(),
		KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	for _, c := range chain[1:] {
		opts.Intermediates.AddCert(c)
	}
	_, err := chain[0].Verify(opts)
	return err
}

// errNotAMember reports that the committed membership does not name this node,
// which then takes no introduction.
var errNotAMember = errors.New("nodeintro: this node is not a member")

// errNoMembership reports a reader that returned neither a membership nor an
// error.
var errNoMembership = errors.New("nodeintro: no committed membership")

// membership reads the system shard's committed membership.
func (s *Service) membership(ctx context.Context) (*memberidentity.Membership, error) {
	ctx, cancel := context.WithTimeout(ctx, membershipTimeout)
	defer cancel()
	members, err := s.cfg.Members.SystemMembers(ctx)
	if err != nil {
		return nil, err
	}
	if members == nil {
		return nil, errNoMembership
	}
	return members, nil
}

// isMember reports whether the membership names a replica as a voter, an
// observer or a witness.
func isMember(m *memberidentity.Membership, replicaID uint64) bool {
	_, ok := memberAddress(m, replicaID)
	return ok
}

// memberAddress returns the committed address of a voter, an observer or a
// witness.
func memberAddress(m *memberidentity.Membership, replicaID uint64) (string, bool) {
	for _, replicas := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		if addr, ok := replicas[replicaID]; ok {
			return addr, true
		}
	}
	return "", false
}

// refuse writes a refusal. It names no release: only a node the cluster knows
// hears which one this member runs, in the refusal of releaseFits.
func refuse(w http.ResponseWriter, code int, reason string) {
	writeJSON(w, code, refusal{Error: reason})
}

// writeJSON writes v with the given status.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
