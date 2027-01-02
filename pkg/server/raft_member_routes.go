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

package server

import (
	"context"
	"log/slog"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
)

// unroutedMembers returns the members of m, the local replica left out, that
// the running shard info describes has no address for.
func unroutedMembers(info *quicraft.ShardInfo, m *quicraft.Membership) []uint64 {
	var missing []uint64
	for _, group := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		for id := range group {
			if _, routed := info.Nodes[id]; !routed && id != info.ReplicaID {
				missing = append(missing, id)
			}
		}
	}
	return missing
}

// routeMembers makes sure that rs, just started from plan, has an address for
// every member of its group, and returns the shard that runs afterwards.
//
// go-quicraft takes the addresses at a restart from the newest snapshot record,
// or without one from the group's founding entry. The members that joined
// later are folded into the replica's voting set from the log its state
// machine has already applied, but get no address: the replica counts their
// votes and can never ask for them. A group founded by one node has only the
// founder in that entry, so a group whose nodes all restart would elect no
// leader. A snapshot of the replica's own state records the whole membership,
// and a second start reads the addresses from it. Later restarts find that
// record and need neither.
//
// A snapshot that fails leaves the shard running as it is: a leader that has
// this replica's address still reaches it. The caller has recorded the start
// in f.starting and does not hold f.mu. The returned shard is nil only when an
// error leaves none running.
func (f *RaftBackendFactory) routeMembers(ctx context.Context, plan *shardStartPlan, rs *raftShard) (*raftShard, error) {
	info, err := f.host.ShardInfo(plan.shardID)
	if err != nil {
		return rs, &RaftBackendError{TenantID: plan.tenantID, Database: plan.db, Op: "route-members", Err: err}
	}
	m, err := f.host.ShardMembership(plan.shardID)
	if err != nil {
		return rs, &RaftBackendError{TenantID: plan.tenantID, Database: plan.db, Op: "route-members", Err: err}
	}
	missing := unroutedMembers(info, m)
	if len(missing) == 0 {
		return rs, nil
	}
	log := f.logger.With(slog.String("tenant", plan.tenantID), slog.String("database", plan.db),
		slog.Uint64("shard_id", plan.shardID), slog.Any("members", missing))
	if _, err := f.host.SyncRequestSnapshot(ctx, plan.shardID, quicraft.SnapshotOption{}); err != nil {
		log.Warn("raft shard has no address for some members and its snapshot failed", slog.Any("error", err))
		return rs, nil
	}
	log.Info("raft shard starts again to learn the addresses of members that joined after its founding")
	if err := f.stopShard(rs); err != nil {
		return rs, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.startShardAsMember(plan)
}
