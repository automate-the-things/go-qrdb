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

package clusterkeys

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/jeremyhahn/go-enclave"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
)

// credentialChallengeSize is the length of the random challenge a request for
// a credential data key carries and its answer returns.
const credentialChallengeSize = 32

// credentialKeyAskTimeout bounds the request to one member, so one that does
// not answer does not keep the next from being asked.
const credentialKeyAskTimeout = 5 * time.Second

var (
	errNoCredentialKeys     = errors.New("clusterkeys: this node exchanges no credential data keys")
	errNoOtherMember        = errors.New("clusterkeys: no other member holds the credential store")
	errCredentialKeyAnswer  = errors.New("clusterkeys: the answer does not match the request for a credential data key")
	errCredentialKeyRequest = errors.New("clusterkeys: malformed request for a credential data key")
)

// CredentialKeyMembers returns the members that hold tenantID's credential
// store, as the placement of the group the store lives in.
type CredentialKeyMembers func(ctx context.Context, tenantID string) (*placement.Placement, error)

// CredentialKeySource returns the data key of tenantID's credential store for
// delivery to the member at node. The caller wipes it.
type CredentialKeySource func(ctx context.Context, tenantID, node string) ([]byte, error)

// credentialKeys is what a node exchanges credential data keys with.
type credentialKeys struct {
	sender  *Sender
	members CredentialKeyMembers
	source  CredentialKeySource
}

// ServeCredentialKeys lets this node ask other members for a credential
// store's data key (AskCredentialKey), and answer them on the key-delivery
// route with the key source returns. Call it before Handler serves.
func (r *Receiver) ServeCredentialKeys(sender *Sender, members CredentialKeyMembers, source CredentialKeySource) {
	r.credentialKeys = &credentialKeys{sender: sender, members: members, source: source}
}

// placementOf returns the placement the gate checks a delivery against: for a
// credential data key the members holding the store, else the placement table's
// entry.
func (r *Receiver) placementOf(ctx context.Context, meta keydelivery.Meta) (*placement.Placement, error) {
	if meta.Mode != keydelivery.ModeCredentialKeyRequest {
		return r.placements.Get(ctx, meta.TenantID, meta.Database)
	}
	if r.credentialKeys == nil {
		return nil, errNoCredentialKeys
	}
	p, err := r.credentialKeys.members(ctx, meta.TenantID)
	if err != nil {
		return nil, err
	}
	if p.Database != meta.Database {
		return nil, ErrPlacementGate
	}
	return p, nil
}

// answerCredentialKey answers a request Handler has authenticated, gated and
// opened. The key goes to the node the client certificate names and to no
// other, so a member can ask only for itself. That node must hold a replica of
// the store and pass the admission every key delivery passes, both before the
// key is read. The answer is sealed to that node's own delivery key.
func (r *Receiver) answerCredentialKey(ctx context.Context, w http.ResponseWriter, leaf *x509.Certificate, p *placement.Placement, meta keydelivery.Meta, challenge []byte) {
	refuse := func(code int, msg, node string, err error) {
		writeJSONError(w, code, msg)
		r.logger.Warn("clusterkeys: credential data key not delivered",
			slog.String("tenant", meta.TenantID),
			slog.String("node", node),
			slog.String("error", err.Error()))
	}
	asker, err := spiffe.NodeFromCert(leaf, r.pinnedTrustDomain)
	if err != nil {
		refuse(http.StatusForbidden, "node identity mismatch", "", err)
		return
	}
	if len(challenge) != credentialChallengeSize {
		refuse(http.StatusBadRequest, "malformed request", asker.NodeID, errCredentialKeyRequest)
		return
	}
	target, ok := p.ReplicaForNode(asker.NodeID)
	if !ok || asker.NodeID == r.selfNodeID {
		refuse(http.StatusForbidden, "placement gate rejected", asker.NodeID, ErrPlacementGate)
		return
	}
	answer := credentialKeyMeta(p, target, keydelivery.ModeCredentialKey)
	if err := admitDelivery(ctx, r.admission, target, answer); err != nil {
		refuse(http.StatusForbidden, "placement gate rejected", asker.NodeID, err)
		return
	}
	key, err := r.credentialKeys.source(ctx, meta.TenantID, asker.NodeID)
	if err != nil {
		refuse(http.StatusServiceUnavailable, "credential data key unavailable", asker.NodeID, err)
		return
	}
	defer enclave.Wipe(key)
	plaintext := make([]byte, 0, len(challenge)+len(key))
	plaintext = append(append(plaintext, challenge...), key...)
	defer enclave.Wipe(plaintext)
	env, err := r.credentialKeys.sender.SealFor(ctx, target, answer, plaintext)
	if err != nil {
		refuse(http.StatusForbidden, "key delivery rejected", asker.NodeID, err)
		return
	}
	writeJSON(w, http.StatusOK, env)
}

// AskCredentialKey asks the other members that hold tenantID's credential
// store for its data key, one after another, and returns the first delivered.
// Each is sent a fresh random challenge sealed to its authenticated delivery
// key, and only an answer that returns the challenge is taken: a node that
// does not hold that member's key cannot plant one. The caller wipes the key.
func (r *Receiver) AskCredentialKey(ctx context.Context, tenantID string) ([]byte, error) {
	if r.credentialKeys == nil {
		return nil, errNoCredentialKeys
	}
	p, err := r.credentialKeys.members(ctx, tenantID)
	if err != nil {
		return nil, err
	}
	self, ok := p.ReplicaForNode(r.selfNodeID)
	if !ok {
		return nil, ErrPlacementGate
	}
	var errs []error
	for _, peer := range p.Replicas {
		if peer.NodeID == r.selfNodeID {
			continue
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		key, err := r.askMember(ctx, p, self, peer)
		if err == nil {
			return key, nil
		}
		errs = append(errs, fmt.Errorf("member %q: %w", peer.NodeID, err))
	}
	if len(errs) == 0 {
		return nil, errNoOtherMember
	}
	return nil, errors.Join(errs...)
}

// askMember asks peer for the data key of the store p places.
func (r *Receiver) askMember(ctx context.Context, p *placement.Placement, self, peer placement.Replica) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, credentialKeyAskTimeout)
	defer cancel()
	challenge := make([]byte, credentialChallengeSize)
	if _, err := rand.Read(challenge); err != nil {
		return nil, err
	}
	body, err := r.credentialKeys.sender.exchange(ctx, peer,
		credentialKeyMeta(p, peer, keydelivery.ModeCredentialKeyRequest), challenge)
	if err != nil {
		return nil, err
	}
	var env keydelivery.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, errors.Join(errCredentialKeyAnswer, err)
	}
	if env.Meta != credentialKeyMeta(p, self, keydelivery.ModeCredentialKey) {
		return nil, errCredentialKeyAnswer
	}
	if err := release.Check(keyDeliveryChannel, env.ReleaseVersion); err != nil {
		return nil, err
	}
	plaintext, err := r.kd.Open(&env)
	if err != nil {
		return nil, errors.Join(errCredentialKeyAnswer, err)
	}
	defer enclave.Wipe(plaintext)
	if len(plaintext) <= credentialChallengeSize ||
		subtle.ConstantTimeCompare(plaintext[:credentialChallengeSize], challenge) != 1 {
		return nil, errCredentialKeyAnswer
	}
	return append([]byte(nil), plaintext[credentialChallengeSize:]...), nil
}

// credentialKeyMeta is the delivery context of a credential data key, or of a
// request for one, sealed to target.
func credentialKeyMeta(p *placement.Placement, target placement.Replica, mode keydelivery.Mode) keydelivery.Meta {
	return keydelivery.Meta{
		TenantID:     p.TenantID,
		Database:     p.Database,
		ShardID:      p.ShardID,
		ReplicaID:    target.ReplicaID,
		TargetNodeID: target.NodeID,
		Mode:         mode,
	}
}
