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

package clusterenroll

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/url"
	"strconv"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/spiffe"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// The join ledger is the join-identity record of a node (joinIdentityPrefix)
// together with what the cluster vouches for about it: the replica number and
// the member identity that member add will commit for it. The record's key is
// the node's address, so a node has one record; the keys under
// joinLedgerPrefix give each replica number and each member identity one
// holder in the same way.
//
// An identity enters the ledger from the member that signed the node's
// request, which read it off the key it signed for, or from the administrator
// who named it to member add. Nothing the node says about itself does.

// joinLedgerPrefix is the replicated-store namespace of the claims a node's
// record makes on a replica number and on a member identity. A claim's value
// names the node that holds it, and it stands only as long as that node's
// record does, so nothing has to delete it when an admission is rolled back.
const joinLedgerPrefix = "__sys:cluster_join_members/"

// ledgerAttempts bounds how often a ledger write starts over because another
// member changed the same key first.
const ledgerAttempts = 5

var errLedgerContended = errors.New("the key kept changing")

// lostWriteTimeout bounds the read that settles a write whose reply was lost.
const lostWriteTimeout = 5 * time.Second

// lostWriteStands reports whether key holds written although its conditional
// write failed with err: a write can commit and only its reply be lost. Any
// other value proves nothing, for the write may still commit; err then leaves
// the outcome unknown, unless it matches kvstore.ErrNotApplied. The request
// may be over by now, so the read has a time of its own.
func lostWriteStands(ctx context.Context, store kvstore.AtomicKVStore, key string, written []byte, err error) bool {
	if errors.Is(err, kvstore.ErrNotApplied) {
		return false
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), lostWriteTimeout)
	defer cancel()
	stored, err := store.Get(ctx, key)
	return err == nil && bytes.Equal(stored, written)
}

// ledgerClaim is the value under a joinLedgerPrefix key.
type ledgerClaim struct {
	NodeURI string `json:"node_uri"`

	// Nonce makes every write of a claim a distinct value, so a member that
	// found the claim abandoned cannot take it from a holder that has just
	// renewed it.
	Nonce string `json:"nonce"`
}

func encodeLedgerClaim(nodeURI string) []byte {
	var nonce [16]byte
	_, _ = rand.Read(nonce[:]) // never fails: crypto/rand aborts the process instead
	data, _ := json.Marshal(ledgerClaim{NodeURI: nodeURI, Nonce: hex.EncodeToString(nonce[:])})
	return data
}

// claimKind is what a claim is on.
type claimKind struct {
	key string
	// named reports whether an admitted record still names the claimed thing.
	named func(admittedRecord) bool
	// outlivesRetirement reports whether a retired holder keeps the claim.
	outlivesRetirement bool
}

func replicaClaim(replicaID uint64) claimKind {
	return claimKind{
		key:   joinLedgerPrefix + "replica/" + strconv.FormatUint(replicaID, 10),
		named: func(r admittedRecord) bool { return r.ReplicaID == replicaID },
	}
}

func identityClaim(identity string) claimKind {
	return claimKind{
		key:                joinLedgerPrefix + "identity/" + identity,
		named:              func(r admittedRecord) bool { return r.Identity == identity },
		outlivesRetirement: true,
	}
}

// ledgerClaims are the claims a record of replicaID and identity makes. A
// zero replica number or an empty identity claims nothing.
func ledgerClaims(replicaID uint64, identity string) []claimKind {
	var claims []claimKind
	if replicaID != 0 {
		claims = append(claims, replicaClaim(replicaID))
	}
	if identity != "" {
		claims = append(claims, identityClaim(identity))
	}
	return claims
}

// claimHolder returns the node a claim value names and whether the claim
// still stands. replicaID is the number the holder's record gives, when it
// gives one.
func claimHolder(ctx context.Context, store kvstore.AtomicKVStore, kind claimKind, value []byte) (nodeURI string, replicaID uint64, stands bool, err error) {
	var claim ledgerClaim
	if err := json.Unmarshal(value, &claim); err != nil {
		return "", 0, false, &JoinTokenStoreError{Op: "decode", Detail: kind.key, Err: err}
	}
	key := joinIdentityPrefix + claim.NodeURI
	data, err := store.Get(ctx, key)
	if err != nil {
		return "", 0, false, &JoinTokenStoreError{Op: "get", Detail: key, Err: err}
	}
	switch classifyIdentityValue(data) {
	case identityAbsent:
		return claim.NodeURI, 0, false, nil
	case identityPendingLive:
		return claim.NodeURI, 0, true, nil
	case identityRetired:
		return claim.NodeURI, 0, kind.outlivesRetirement, nil
	}
	rec, ok := parseAdmitted(data)
	if !ok {
		// A record this build cannot read fails closed, as it does for a
		// join token.
		return claim.NodeURI, 0, true, nil
	}
	return claim.NodeURI, rec.ReplicaID, kind.named(rec), nil
}

// checkLedgerClaims refuses a node whose replica number or identity another
// node's record already holds. It writes nothing.
func checkLedgerClaims(ctx context.Context, store kvstore.AtomicKVStore, nodeURI string, shardID, replicaID uint64, claims []claimKind) error {
	for _, kind := range claims {
		value, err := store.Get(ctx, kind.key)
		if err != nil {
			return &JoinTokenStoreError{Op: "get", Detail: kind.key, Err: err}
		}
		if value == nil {
			continue
		}
		holder, holderReplica, stands, err := claimHolder(ctx, store, kind, value)
		if err != nil {
			return err
		}
		if stands && holder != nodeURI {
			return heldElsewhere(shardID, replicaID, holderReplica, holder, nodeURI)
		}
	}
	return nil
}

// heldElsewhere is the refusal of a number or an identity recorded for holder.
func heldElsewhere(shardID, replicaID, holderReplica uint64, holder, nodeURI string) error {
	if holderReplica != 0 {
		replicaID = holderReplica
	}
	return &memberidentity.AddressMismatchError{
		ShardID: shardID, ReplicaID: replicaID,
		Committed: nodeAddress(holder), Address: nodeAddress(nodeURI),
	}
}

// nodeAddress is the node ID of a node URI, which is the node's Raft address.
func nodeAddress(nodeURI string) string {
	if u, err := url.Parse(nodeURI); err == nil {
		if identity, ok, err := spiffe.ParseNodeID(u); err == nil && ok {
			return identity.NodeID
		}
	}
	return nodeURI
}

// claimLedgerMember gives nodeURI the replica number and the identity, or
// refuses with *memberidentity.AddressMismatchError when another node's record
// holds one of them. The caller holds the node's record, or writes it next:
// until a record names them, the claims do not stand against anyone.
func claimLedgerMember(ctx context.Context, store kvstore.AtomicKVStore, nodeURI string, replicaID uint64, identity string) error {
	for _, kind := range ledgerClaims(replicaID, identity) {
		if err := claimForNode(ctx, store, nodeURI, replicaID, kind); err != nil {
			return err
		}
	}
	return nil
}

func claimForNode(ctx context.Context, store kvstore.AtomicKVStore, nodeURI string, replicaID uint64, kind claimKind) error {
	for range ledgerAttempts {
		fresh := encodeLedgerClaim(nodeURI)
		stored, err := store.PutIfAbsent(ctx, kind.key, fresh)
		if err != nil {
			return &JoinTokenStoreError{Op: "putifabsent", Detail: kind.key, Err: err}
		}
		if stored {
			return nil
		}
		current, err := store.Get(ctx, kind.key)
		if err != nil {
			return &JoinTokenStoreError{Op: "get", Detail: kind.key, Err: err}
		}
		if current == nil {
			continue
		}
		holder, holderReplica, stands, err := claimHolder(ctx, store, kind, current)
		if err != nil {
			return err
		}
		if stands && holder != nodeURI {
			return heldElsewhere(shard.ShardKV, replicaID, holderReplica, holder, nodeURI)
		}
		swapped, err := store.CompareAndSwap(ctx, kind.key, current, fresh)
		if err != nil {
			return &JoinTokenStoreError{Op: "compareandswap", Detail: kind.key, Err: err}
		}
		if swapped {
			return nil
		}
	}
	return &JoinTokenStoreError{Op: "compareandswap", Detail: kind.key, Err: errLedgerContended}
}

// memberIdentityOfKey is the member identity of the node that holds the
// private half of publicKey: what go-quicraft reads off the certificate that
// is signed for it.
func memberIdentityOfKey(publicKey any) (string, error) {
	der, err := x509.MarshalPKIXPublicKey(publicKey)
	if err != nil {
		return "", err
	}
	return memberidentity.FromPublicKeyInfo(der), nil
}

// checkJoinerAgainstMembers refuses a joiner that contradicts the committed
// members: its replica number is committed with another identity, or the
// administrator added a member at its address with another identity.
func checkJoinerAgainstMembers(ctx context.Context, store kvstore.AtomicKVStore, nodeURI string, replicaID uint64, identity string, members *memberidentity.Membership) error {
	if members != nil {
		if committed := members.Identities[replicaID]; replicaID != 0 && committed != "" && committed != identity {
			return &memberidentity.ConflictError{
				ShardID: shard.ShardKV, ReplicaID: replicaID, Committed: committed, Override: identity,
			}
		}
	}
	key := joinIdentityPrefix + nodeURI
	data, err := store.Get(ctx, key)
	if err != nil {
		return &JoinTokenStoreError{Op: "get", Detail: key, Err: err}
	}
	rec, ok := parseAdmitted(data)
	if !ok || !rec.addedOnly() || rec.Identity == identity || spentRecord(rec, members) {
		return nil
	}
	return &memberidentity.ConflictError{
		ShardID: shard.ShardKV, ReplicaID: rec.ReplicaID, Committed: rec.Identity, Override: identity,
	}
}

// spentRecord reports whether the system shard has removed the member rec
// names. go-quicraft never admits a removed number or a removed identity
// again, so such a record vouches for nobody: the node at that address comes
// back with a new key.
func spentRecord(rec admittedRecord, members *memberidentity.Membership) bool {
	if members == nil {
		return false
	}
	if _, removed := members.Removed[rec.ReplicaID]; removed && rec.ReplicaID != 0 {
		return true
	}
	for _, identity := range members.RemovedIdentities {
		if identity != "" && identity == rec.Identity {
			return true
		}
	}
	return false
}

// memberKeepsMark reports whether an admission that replaces the record value
// replaced leaves the node a system node: the administrator marked it, the
// key is the one that was marked, and it is a committed member. Renewing a
// member's certificate thus takes no mark away. A node with another key is
// another node and has only the mark its own admission says.
func memberKeepsMark(replaced []byte, identity string, members *memberidentity.Membership) bool {
	rec, ok := parseAdmitted(replaced)
	if !ok || !rec.SystemNode || identity == "" || rec.Identity != identity {
		return false
	}
	for _, committed := range committedMemberIdentities(members) {
		if committed == identity {
			return true
		}
	}
	return false
}

// committedMemberIdentities returns the identities m committed for its current
// voters, observers and witnesses, by replica number.
func committedMemberIdentities(m *memberidentity.Membership) map[uint64]string {
	if m == nil {
		return nil
	}
	out := make(map[uint64]string, len(m.Identities))
	for _, roster := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		for replicaID := range roster {
			if identity := m.Identities[replicaID]; identity != "" {
				out[replicaID] = identity
			}
		}
	}
	return out
}

// systemMembership reads the system shard's committed membership from
// advertiser, or returns nil when it is no MemberSource.
func systemMembership(ctx context.Context, advertiser FeatureAdvertiser) (*memberidentity.Membership, error) {
	source, ok := advertiser.(MemberSource)
	if !ok {
		return nil, nil
	}
	return source.SystemMembers(ctx)
}

// MemberLedger reads and completes the join ledger for member add. It is the
// cluster.IdentityLedger of a node that keeps one.
type MemberLedger struct {
	store       kvstore.AtomicKVStore
	trustDomain string
}

// NewMemberLedger returns the join ledger kept in store for the nodes of
// trustDomain.
func NewMemberLedger(store kvstore.AtomicKVStore, trustDomain string) *MemberLedger {
	return &MemberLedger{store: store, trustDomain: trustDomain}
}

// record reads the ledger record of the node at addr. ok is false when the
// address is no node name, which no record can exist for.
func (l *MemberLedger) record(ctx context.Context, addr string) (nodeURI string, data []byte, ok bool, err error) {
	identity := spiffe.NodeIdentity{TrustDomain: l.trustDomain, NodeID: addr}
	if identity.Validate() != nil {
		return "", nil, false, nil
	}
	nodeURI = identity.String()
	key := joinIdentityPrefix + nodeURI
	data, err = l.store.Get(ctx, key)
	if err != nil {
		return "", nil, false, &JoinTokenStoreError{Op: "get", Detail: key, Err: err}
	}
	return nodeURI, data, true, nil
}

// AdmittedIdentity implements cluster.IdentityLedger: the identity recorded
// for the node at addr, or "" when the ledger vouches for none. members is the
// system shard's committed membership.
//
// override is the identity an administrator names for the node, or "". It is
// refused with *memberidentity.ConflictError when the ledger records
// another one, unless that admission has lapsed or its member was removed. A
// replica number or an identity that is recorded for another address is
// refused with *memberidentity.AddressMismatchError. Only the system shard's
// replica numbers are recorded; another shard numbers its replicas itself.
func (l *MemberLedger) AdmittedIdentity(ctx context.Context, shardID, replicaID uint64, addr, override string, members *memberidentity.Membership) (string, error) {
	nodeURI, data, ok, err := l.record(ctx, addr)
	if err != nil || !ok {
		return "", err
	}
	rec, _ := parseAdmitted(data)
	known := rec.Identity
	if spentRecord(rec, members) {
		known = ""
	}
	number := replicaID
	if shardID != shard.ShardKV {
		number = 0
	}
	identity := override
	if identity == "" {
		identity = known
	}
	if err := checkLedgerClaims(ctx, l.store, nodeURI, shardID, replicaID, ledgerClaims(number, identity)); err != nil {
		return "", err
	}
	if override != "" && known != "" && override != known {
		if rec.lapsed() {
			return "", nil
		}
		return "", &memberidentity.ConflictError{ShardID: shardID, ReplicaID: replicaID, Committed: known, Override: override}
	}
	return known, nil
}

// IsSystemNode reports whether the ledger records the node at addr, holding
// the key of identity, as the system tenant's under system-shard replica
// replicaID. A node with another key or another number is another node, and a
// node without an identity is none the ledger can vouch for.
func (l *MemberLedger) IsSystemNode(ctx context.Context, replicaID uint64, addr, identity string) (bool, error) {
	_, data, ok, err := l.record(ctx, addr)
	if err != nil || !ok {
		return false, err
	}
	rec, ok := parseAdmitted(data)
	if !ok || !rec.SystemNode || identity == "" || rec.Identity != identity {
		return false, nil
	}
	return rec.ReplicaID == 0 || rec.ReplicaID == replicaID, nil
}

// SetSystemNode records whether the node of system-shard replica replicaID is
// the system tenant's, and returns the node's URI. members is that shard's
// committed membership. The caller has checked that its principal may say so.
//
// recorded is false, and nothing is written, when the ledger holds no standing
// admission for the replica: none was recorded, it was retired, its join is
// still in flight, or its member was removed.
//
// A *JoinTokenStoreError of a write ("compareandswap") leaves it unknown
// whether the value was recorded, unless it matches kvstore.ErrNotApplied.
func (l *MemberLedger) SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool, members *memberidentity.Membership) (nodeURI string, recorded bool, err error) {
	claimKey := replicaClaim(replicaID).key
	for range ledgerAttempts {
		value, err := l.store.Get(ctx, claimKey)
		if err != nil {
			return "", false, &JoinTokenStoreError{Op: "get", Detail: claimKey, Err: err}
		}
		if value == nil {
			return "", false, nil
		}
		var claim ledgerClaim
		if err := json.Unmarshal(value, &claim); err != nil {
			return "", false, &JoinTokenStoreError{Op: "decode", Detail: claimKey, Err: err}
		}
		key := joinIdentityPrefix + claim.NodeURI
		data, err := l.store.Get(ctx, key)
		if err != nil {
			return "", false, &JoinTokenStoreError{Op: "get", Detail: key, Err: err}
		}
		rec, ok := parseAdmitted(data)
		if !ok || rec.ReplicaID != replicaID || spentRecord(rec, members) {
			return "", false, nil
		}
		if rec.SystemNode == systemNode {
			return claim.NodeURI, true, nil
		}
		rec.SystemNode = systemNode
		next := encodeAdmittedRecord(rec)
		written, err := l.replace(ctx, key, data, next)
		if err != nil && !lostWriteStands(ctx, l.store, key, next, err) {
			return "", false, err
		}
		if written || err != nil {
			return claim.NodeURI, true, nil
		}
	}
	return "", false, &JoinTokenStoreError{
		Op: "compareandswap", Detail: claimKey, Err: &kvstore.NotAppliedError{Err: errLedgerContended},
	}
}

// RecordAdded records the replica number and the identity of a node that
// member add has just admitted to the system shard. members is that shard's
// committed membership.
//
// The first record stands: a contradicting one is refused as AdmittedIdentity
// refuses it. A record without an identity (a node's own, written at its boot)
// is completed. A retired node, and one whose join is still in flight, keep
// the record they have.
func (l *MemberLedger) RecordAdded(ctx context.Context, replicaID uint64, addr, identity string, members *memberidentity.Membership) error {
	for range ledgerAttempts {
		nodeURI, data, ok, err := l.record(ctx, addr)
		if err != nil || !ok {
			return err
		}
		next := admittedRecord{AdmittedAt: time.Now().UTC(), Added: true}
		switch classifyIdentityValue(data) {
		case identityAbsent:
		case identityPendingLive, identityRetired:
			return nil
		default:
			rec, ok := parseAdmitted(data)
			switch {
			case !ok, rec.Identity == identity && rec.ReplicaID != 0:
				return nil
			case rec.Identity == "", rec.Identity == identity:
				next = rec
			case !rec.lapsed() && !spentRecord(rec, members):
				return &memberidentity.ConflictError{
					ShardID: shard.ShardKV, ReplicaID: replicaID, Committed: rec.Identity, Override: identity,
				}
			}
		}
		next.ReplicaID, next.Identity = replicaID, identity
		if err := claimLedgerMember(ctx, l.store, nodeURI, replicaID, identity); err != nil {
			return err
		}
		written, err := l.replace(ctx, joinIdentityPrefix+nodeURI, data, encodeAdmittedRecord(next))
		if err != nil {
			return err
		}
		if written {
			return nil
		}
	}
	return &JoinTokenStoreError{Op: "compareandswap", Detail: joinIdentityPrefix + addr, Err: errLedgerContended}
}

// replace writes next over current, which is nil for an absent key, and
// reports false when the key no longer holds current.
func (l *MemberLedger) replace(ctx context.Context, key string, current, next []byte) (bool, error) {
	if current == nil {
		stored, err := l.store.PutIfAbsent(ctx, key, next)
		if err != nil {
			return false, &JoinTokenStoreError{Op: "putifabsent", Detail: key, Err: err}
		}
		return stored, nil
	}
	swapped, err := l.store.CompareAndSwap(ctx, key, current, next)
	if err != nil {
		return false, &JoinTokenStoreError{Op: "compareandswap", Detail: key, Err: err}
	}
	return swapped, nil
}
