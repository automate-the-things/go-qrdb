package service

import (
	"context"

	"github.com/jeremyhahn/go-qrdb/pkg/placement"
)

// ServingSetPolicyResult is what ApplyServingSetPolicy did: the members it
// moved, one at a time, and the groups it found already inside the set.
type ServingSetPolicyResult struct {
	// MovesCompleted counts the members moved, each an observer-first add
	// of an admitted node followed by the removal of a refused one.
	MovesCompleted int
	// GroupsInSet counts the tenant's groups that had no member to move.
	GroupsInSet int
}

// ApplyServingSetPolicy moves every Raft group of tenantID onto the nodes
// its current serving policy admits after a policy change (go-qrdb#2210).
// candidates are the cluster's Raft addresses in preference order. Each
// group's members the serving-set filter refuses are replaced one member at
// a time: the admitted destination joins as an observer before the refused
// source is removed, so the group keeps its voter count and never drops
// below quorum. The first failed move stops the run and returns its error
// with what completed; a group with too few admitted candidates is refused
// with *placement.InsufficientNodesError before any of its members moves.
func (s *RebalanceService) ApplyServingSetPolicy(ctx context.Context, tenantID string, candidates []string) (*ServingSetPolicyResult, error) {
	if s.replicaFilter == nil {
		return &ServingSetPolicyResult{}, nil
	}
	if s.placementStore == nil {
		return nil, &RebalancePlacementReadError{Err: &RebalanceNoPlacementTableError{}}
	}
	groups, err := s.placementStore.ListForTenant(ctx, tenantID)
	if err != nil {
		return nil, &RebalancePlacementReadError{Err: err}
	}
	out := &ServingSetPolicyResult{}
	for _, g := range groups {
		admitted := func(addr string) bool { return s.replicaFilter(tenantID, g.ShardID, addr) == nil }
		members := make([]string, 0, len(g.Replicas))
		for _, r := range g.Replicas {
			members = append(members, r.RaftAddr)
		}
		moves, err := placement.PlanServingSetMoves(members, candidates, admitted)
		if err != nil {
			return out, err
		}
		if len(moves) == 0 {
			out.GroupsInSet++
			continue
		}
		for _, m := range moves {
			// Each move works on the placement the previous one wrote.
			current, err := s.placementStore.Get(ctx, g.TenantID, g.Database)
			if err != nil {
				return out, &RebalancePlacementReadError{Err: err}
			}
			move := RebalanceMovePlan{ShardID: current.ShardID, FromNode: m.Remove, ToNode: m.Add}
			if err := s.moveTenantGroupShard(ctx, move, current); err != nil {
				return out, err
			}
			out.MovesCompleted++
		}
	}
	return out, nil
}
