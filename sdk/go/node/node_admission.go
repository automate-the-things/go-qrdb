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

package node

import (
	"context"
	"errors"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// errServicesNotStarted refuses an admission before the node's boot is done.
var errServicesNotStarted = errors.New("the node's services are not started")

// NodeAdmissionRecord is a node that the embedding layer admitted to the
// cluster and issued a certificate itself.
type NodeAdmissionRecord struct {
	// ReplicaID is the replica number the node was admitted with.
	ReplicaID uint64
	// RaftAddress is the Raft address the node was admitted with, which is
	// also its node ID in the certificate.
	RaftAddress string
	// MemberIdentity is the member identity of the key the certificate was
	// issued for: spki: and the 64 hex digits of the SHA-256 of the key's
	// SubjectPublicKeyInfo. MemberIdentityFromPEM returns it for a
	// certificate.
	MemberIdentity string
	// NotAfter is the end of the certificate. The record vouches for the node
	// until then, or for as long as the node is a member.
	NotAfter time.Time
	// SystemNode says that the node is one of the system tenant's own. The
	// layer sets it from the administrator's own list, never from what the
	// joining node says of itself. Without it the node is recorded as none.
	SystemNode bool
}

// RecordNodeAdmission records a node in the cluster's join ledger, on any
// member. It is for a layer that verifies a joining node and issues its
// certificate itself, in place of a join token or an approved join request:
// from then on member add takes the node's identity from the ledger, as it does
// for a node a member signed for. Every value of rec comes from what the layer
// verified and issued, never from the joining node's own word.
//
// The first record of a number, an address or an identity stands. A record
// that contradicts it or the committed membership is refused with
// *cluster.MemberIdentityConflictError or *cluster.MemberAddressMismatchError,
// and a number or an identity the cluster removed with quicraft.ErrNodeRemoved
// or quicraft.ErrRemovedMemberIdentity, each in a *service.MemberIdentityError.
// The same record again is accepted, and takes over a later certificate end.
//
// rec.SystemNode true needs what every way to say it needs: on a node with
// authentication, ctx carries a principal of the system tenant that holds
// admin:system_node (auth.WithIdentity), and every member runs a release that
// knows the mark. Until then the refusal wraps *feature.NotActiveError, and
// nothing is recorded. The act is audited. A record without it asks for
// neither.
//
// A second record of the node with another SystemNode is no repeat: it is
// refused with *cluster.MemberIdentityConflictError, and the first stands. The
// administrator changes what is recorded with AdminService.SetSystemNode
// (qrdb admin member system-node). Only a record that renews a member, with a
// later NotAfter and the member's own identity, may leave SystemNode out: the
// member keeps what is recorded. A node that so far was only added by hand
// takes SystemNode from its first record here.
//
// A sealed node refuses with a *ClusterJoinError that wraps seal.ErrSealed, a
// node whose services are not up with a *ClusterJoinError, and a quarantined
// node with its Refusal. A standalone node keeps no join ledger and refuses.
func (n *Node) RecordNodeAdmission(ctx context.Context, rec NodeAdmissionRecord) error {
	if n.IsSealed() {
		return &ClusterJoinError{Err: seal.ErrSealed}
	}
	svc := n.admittedServices()
	if svc == nil {
		if err := n.Refusal(); err != nil {
			return err
		}
		return &ClusterJoinError{Err: errServicesNotStarted}
	}
	return service.RecordNodeAdmission(ctx, svc.Admin, rec.ReplicaID, rec.RaftAddress, rec.MemberIdentity, rec.NotAfter, rec.SystemNode)
}
