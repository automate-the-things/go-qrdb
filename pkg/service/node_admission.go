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
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// errNoMemberLedger refuses an admission on a node without a join ledger.
var errNoMemberLedger = errors.New("this node keeps no join ledger; only a cluster member does")

// RecordNodeAdmission records in admin's join ledger (BindMemberLedger) a node
// whose certificate a layer above the database issued: its replica number, its
// Raft address, the member identity of its key and the end of its certificate.
// The record is held against the committed membership of the system shard, as
// clusterenroll.MemberLedger.RecordAdmission describes. Every refusal is a
// *MemberIdentityError. It is a function and no method because the SDK exports
// AdminService's methods, and no transport carries this call.
func RecordNodeAdmission(ctx context.Context, admin AdminServicer, replicaID uint64, raftAddr, identity string, notAfter time.Time) error {
	if err := recordNodeAdmission(ctx, admin, replicaID, raftAddr, identity, notAfter); err != nil {
		return &MemberIdentityError{ShardID: shard.ShardKV, ReplicaID: replicaID, Err: err}
	}
	return nil
}

func recordNodeAdmission(ctx context.Context, admin AdminServicer, replicaID uint64, raftAddr, identity string, notAfter time.Time) error {
	s, ok := admin.(*AdminService)
	if !ok || s == nil || s.host == nil {
		return errNoMemberLedger
	}
	ledger := s.memberLedger.Load()
	if ledger == nil {
		return errNoMemberLedger
	}
	members, err := s.host.SyncGetShardMembership(ctx, shard.ShardKV)
	if err != nil {
		return &cluster.MembershipReadError{ShardID: shard.ShardKV, Err: err}
	}
	return ledger.RecordAdmission(ctx, replicaID, raftAddr, identity, notAfter, members)
}
