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

package service

import (
	"context"
	"errors"
	"log/slog"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// MemberIdentityHost is what identity resolution needs from a host: its
// committed memberships and whether it has a transport. Host and
// *quicraft.Host both satisfy it.
type MemberIdentityHost interface {
	cluster.MembershipReader
	NodeIdentity() string
}

// ResolveMemberIdentity returns the member identity to commit when adding
// replicaID at raftAddr to shardID on host: override when given (refused if
// it contradicts an identity the cluster already committed), else the
// identity go-quicraft committed for the replica or its host. A node no
// committed membership names, with no override, is refused on a host with a
// transport. Every refusal is a *MemberIdentityError. See
// cluster.IdentityResolver.
func ResolveMemberIdentity(ctx context.Context, host MemberIdentityHost, shardID, replicaID uint64, raftAddr, override string) (string, error) {
	return resolveMemberIdentity(ctx, host, nil, shardID, replicaID, raftAddr, override)
}

// resolveMemberIdentity is ResolveMemberIdentity that also asks ledger, when
// there is one, for a node no committed membership names.
func resolveMemberIdentity(ctx context.Context, host MemberIdentityHost, ledger *clusterenroll.MemberLedger, shardID, replicaID uint64, raftAddr, override string) (string, error) {
	r := cluster.NewIdentityResolver(host, shard.ShardKV, host.NodeIdentity() != "")
	if ledger != nil {
		r = r.WithLedger(ledger)
	}
	identity, err := r.Resolve(ctx, shardID, replicaID, raftAddr, override)
	if err != nil {
		return "", &MemberIdentityError{ShardID: shardID, ReplicaID: replicaID, Err: err}
	}
	return identity, nil
}

// BindMemberLedger binds the join ledger to admin: from then on AddMember and
// AddObserverMember take the identity of a node that a member admitted from
// it, and record the nodes they add to the system shard in it. It is safe to
// call while the service is in use. An admin that is no *AdminService has no
// members to add and is left as it is. It is a function and no method because
// the SDK exports AdminService's methods, and this is wiring.
func BindMemberLedger(admin AdminServicer, ledger *clusterenroll.MemberLedger) {
	if s, ok := admin.(*AdminService); ok && s != nil {
		s.memberLedger.Store(ledger)
	}
}

// CommittedMembers returns the reader of the committed memberships admin
// changes, or nil when admin is no *AdminService. The member that signs a
// joiner's request learns from it which identities to send with the
// certificate.
func CommittedMembers(admin AdminServicer) cluster.MembershipReader {
	if s, ok := admin.(*AdminService); ok && s != nil && s.host != nil {
		return s.host
	}
	return nil
}

// recordAdded records a node that was just added to the system shard in the
// join ledger, and returns addErr, the outcome of the add. A record that
// cannot be written does not fail an add that is committed: the committed
// membership answers for the node before the ledger does.
func (s *AdminService) recordAdded(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string, addErr error) error {
	ledger := s.memberLedger.Load()
	if addErr != nil || ledger == nil || shardID != shard.ShardKV || identity == "" {
		return addErr
	}
	members, err := s.host.SyncGetShardMembership(ctx, shardID)
	if err == nil {
		err = ledger.RecordAdded(ctx, replicaID, raftAddr, identity, cluster.MembersOf(members))
	}
	if err != nil {
		slog.WarnContext(ctx, "member add: the node was added, but the join ledger has no record of it",
			"shard", shardID, "replica", replicaID, "error", err)
	}
	return nil
}

// MemberIdentityError is returned when the identity a membership add needs
// cannot be settled: the operator-supplied identity is malformed
// (*cluster.MemberIdentityFormatError) or contradicts a committed one
// (*cluster.MemberIdentityConflictError), the address it names is committed
// with more than one identity (*cluster.MemberIdentityAmbiguousError), the
// replica ID is committed at another address
// (*cluster.MemberAddressMismatchError), the node is in no committed
// membership and none was supplied
// (*cluster.MemberIdentityUnknownError), or the committed membership could not
// be read (*cluster.MembershipReadError).
type MemberIdentityError struct {
	ShardID   uint64
	ReplicaID uint64
	Err       error
}

// Error returns a human-readable description.
func (e *MemberIdentityError) Error() string {
	return "service: member identity: " + e.Err.Error()
}

// Unwrap returns the underlying cause.
func (e *MemberIdentityError) Unwrap() error { return e.Err }

// MemberIdentityRefusal is the transport-neutral kind of a
// *MemberIdentityError, which every transport maps to its own status code.
type MemberIdentityRefusal uint8

const (
	// IdentityInvalid: the supplied identity is not spki:<64 hex digits>.
	IdentityInvalid MemberIdentityRefusal = iota
	// IdentityConflict: the supplied identity contradicts a committed one,
	// the committed membership binds the address to more than one identity,
	// it already places the replica ID at another address, or the join
	// ledger records the node, its number or its identity otherwise.
	IdentityConflict
	// IdentityUnknown: the node is in no committed membership and no
	// identity was supplied.
	IdentityUnknown
	// IdentityMembershipUnavailable: the committed membership could not be
	// read (no leader, shutting down); retrying may succeed.
	IdentityMembershipUnavailable
)

// Refusal classifies the error.
func (e *MemberIdentityError) Refusal() MemberIdentityRefusal {
	var format *cluster.MemberIdentityFormatError
	var conflict *cluster.MemberIdentityConflictError
	var ambiguous *cluster.MemberIdentityAmbiguousError
	var mismatch *cluster.MemberAddressMismatchError
	var read *cluster.MembershipReadError
	switch {
	case errors.As(e.Err, &format):
		return IdentityInvalid
	case errors.As(e.Err, &conflict), errors.As(e.Err, &ambiguous), errors.As(e.Err, &mismatch):
		return IdentityConflict
	case errors.As(e.Err, &read):
		return IdentityMembershipUnavailable
	default:
		return IdentityUnknown
	}
}

// MemberIdentities is the Config.MemberIdentities for starting host's
// replicaID of shardID with the given members (replica ID to Raft address). A
// host with a transport admits a member by its node identity alone
// (go-qrdb#556): the local replica's is the identity host presents, and every
// other member's is resolved as ResolveMemberIdentity resolves it, from the
// committed memberships.
//
// A founder (join false) needs every member's identity and fails with the
// *MemberIdentityError naming the first it cannot resolve. A joiner needs only
// anchors — replicas it accepts its bootstrap from — so a member that cannot
// be resolved is left out rather than failing the join; go-quicraft refuses a
// join left with no anchor at all. A transport-less host needs none, and the
// result is nil.
func MemberIdentities(ctx context.Context, host MemberIdentityHost, shardID, replicaID uint64, join bool, members map[uint64]string) (map[uint64]string, error) {
	self := host.NodeIdentity()
	if self == "" {
		return nil, nil
	}
	out := make(map[uint64]string, len(members))
	for id, addr := range members {
		if id == replicaID {
			out[id] = self
			continue
		}
		identity, err := ResolveMemberIdentity(ctx, host, shardID, id, addr, "")
		if err != nil {
			if join {
				continue
			}
			return nil, err
		}
		out[id] = identity
	}
	return out, nil
}

// ClusterMemberIdentities returns the committed member identity of each node
// that holds the system shard's data (its voters and observers; witnesses hold
// none), as ResolveMemberIdentity resolves it. A member the cluster has
// committed no identity for carries none and is left out, as is every member
// on a host without a transport, which commits no identities: a placement
// policy's named set counts only identities, never Raft addresses. A
// membership that cannot be read, or an identity the cluster contradicts, is
// the *MemberIdentityError.
func ClusterMemberIdentities(ctx context.Context, host MemberIdentityHost) ([]string, error) {
	if host.NodeIdentity() == "" {
		return nil, nil
	}
	m, err := host.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		return nil, &MemberIdentityError{ShardID: shard.ShardKV, Err: &cluster.MembershipReadError{ShardID: shard.ShardKV, Err: err}}
	}
	var out []string
	for _, set := range []map[uint64]string{m.Nodes, m.Observers} {
		for id, addr := range set {
			identity, rerr := ResolveMemberIdentity(ctx, host, shard.ShardKV, id, addr, "")
			if rerr != nil {
				var mie *MemberIdentityError
				if errors.As(rerr, &mie) && mie.Refusal() == IdentityUnknown {
					continue
				}
				return nil, rerr
			}
			out = append(out, identity)
		}
	}
	return out, nil
}
