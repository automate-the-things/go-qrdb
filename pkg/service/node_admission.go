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

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/memberidentity"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
)

// errNoMemberLedger refuses an admission on a node without a join ledger.
var errNoMemberLedger = errors.New("this node keeps no join ledger; only a cluster member does")

// RecordNodeAdmission records in admin's join ledger (BindMemberLedger) a node
// whose certificate a layer above the database issued: its replica number, its
// Raft address, the member identity of its key, the end of its certificate, and
// whether it is one of the system tenant's own nodes. The record is held
// against the committed membership of the system shard, as
// clusterenroll.MemberLedger.RecordAdmission describes, which also says what a
// second record with another systemNode does.
//
// systemNode true takes what the other ways to say it take
// (SystemNodeSetter): ctx carries a principal of the system tenant that holds
// admin:system_node, every member knows the mark, or the refusal wraps
// *feature.NotActiveError, and the act is audited. With systemNode false none
// of this is asked.
//
// Every refusal is a *MemberIdentityError. It is a function and no method because the SDK exports
// AdminService's methods, and no transport carries this call.
func RecordNodeAdmission(ctx context.Context, admin AdminServicer, replicaID uint64, raftAddr, identity string, notAfter time.Time, systemNode bool) error {
	if err := recordNodeAdmission(ctx, admin, replicaID, raftAddr, identity, notAfter, systemNode); err != nil {
		return &MemberIdentityError{ShardID: shard.ShardKV, ReplicaID: replicaID, Err: err}
	}
	return nil
}

func recordNodeAdmission(ctx context.Context, admin AdminServicer, replicaID uint64, raftAddr, identity string, notAfter time.Time, systemNode bool) error {
	s, ok := admin.(*AdminService)
	if !ok || s == nil || s.host == nil {
		return errNoMemberLedger
	}
	ledger := s.memberLedger.Load()
	if ledger == nil {
		return errNoMemberLedger
	}
	record := func(map[string]any) error {
		members, err := s.host.SyncGetShardMembership(ctx, shard.ShardKV)
		if err != nil {
			return &cluster.MembershipReadError{ShardID: shard.ShardKV, Err: err}
		}
		return withEngineRefusal(ledger.RecordAdmission(ctx, replicaID, raftAddr, identity, notAfter, systemNode, cluster.MembersOf(members)))
	}
	if !systemNode {
		return record(nil)
	}
	return s.sayingSystemNode(ctx, actionAdmitSystemNode, true, map[string]any{
		"replica_id": replicaID,
		"node":       raftAddr,
	}, record)
}

// engineRefusals are the Raft engine's errors for what the join ledger, which
// does not import the engine, refuses with an error of pkg/memberidentity.
var engineRefusals = []struct{ ledger, engine error }{
	{memberidentity.ErrReplicaRemoved, quicraft.ErrNodeRemoved},
	{memberidentity.ErrIdentityRemoved, quicraft.ErrRemovedMemberIdentity},
	{memberidentity.ErrZeroReplicaID, quicraft.ErrZeroReplicaID},
}

// engineRefusalError is a refusal of the join ledger that also matches the Raft
// engine's error for it.
type engineRefusalError struct{ refusal, engine error }

// Error returns the refusal's own text.
func (e *engineRefusalError) Error() string { return e.refusal.Error() }

// Unwrap returns the refusal and the engine's error.
func (e *engineRefusalError) Unwrap() []error { return []error{e.refusal, e.engine} }

// withEngineRefusal returns err so that it also matches the Raft engine's error
// for it, when the engine has one.
func withEngineRefusal(err error) error {
	for _, r := range engineRefusals {
		if errors.Is(err, r.ledger) {
			return &engineRefusalError{refusal: err, engine: r.engine}
		}
	}
	return err
}
