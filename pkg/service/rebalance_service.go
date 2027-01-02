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
	"math"
	"sort"
	"time"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/shard"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// RebalanceServicer provides shard statistics and cluster rebalancing operations.
type RebalanceServicer interface {
	// GetShardStats returns statistics for a single shard including
	// key count, byte count, leader, and replica count.
	GetShardStats(ctx context.Context, shardID uint64) (*ShardStats, error)

	// CreateRebalancePlan analyzes shard distribution across nodes and
	// generates an optimal move plan to balance the cluster.
	CreateRebalancePlan(ctx context.Context, opts *RebalancePlanOptions) (*RebalancePlanResult, error)

	// ExecuteRebalance executes the given rebalance plan by moving
	// shards between nodes.
	ExecuteRebalance(ctx context.Context, plan *RebalancePlanResult) (*RebalanceExecutionResult, error)

	// GetImbalanceReport returns the current cluster balance report
	// including per-node load distribution and hotspot identification.
	GetImbalanceReport(ctx context.Context) (*ImbalanceReportResult, error)
}

// ShardStats contains statistics for a single shard.
type ShardStats struct {
	// ShardID is the shard's unique identifier.
	ShardID uint64

	// KeyCount is the number of keys stored in the shard.
	KeyCount uint64

	// ByteCount is the total byte size of all keys and values in the shard.
	ByteCount uint64

	// LeaderID is the current leader's replica ID. 0 if unknown.
	LeaderID uint64

	// ReplicaCount is the number of replicas for this shard.
	ReplicaCount int
}

// RebalancePlanOptions describes the parameters for generating a rebalance plan.
type RebalancePlanOptions struct {
	// MaxMoves is the maximum number of shard moves to include in the plan.
	// 0 means no limit.
	MaxMoves int

	// DryRun when true generates the plan without executing it.
	DryRun bool

	// TargetBalance is how far, as a percentage from 0 to 100, a node's load
	// may be from the mean before the plan moves shards: once every node is
	// within it, the plan has no further move. 0 means as balanced as
	// possible. Any other value is refused with *InvalidTargetBalanceError.
	TargetBalance float64
}

// RebalanceMovePlan describes a single planned shard move operation.
type RebalanceMovePlan struct {
	// ShardID is the shard to be moved.
	ShardID uint64

	// FromNode is the source node address.
	FromNode string

	// ToNode is the destination node address.
	ToNode string

	// EstimatedBytes is the estimated data size to be transferred.
	EstimatedBytes uint64
}

// RebalancePlanResult contains the list of planned shard moves and metadata.
type RebalancePlanResult struct {
	// Moves is the ordered list of shard move operations.
	Moves []RebalanceMovePlan

	// EstimatedDuration is the estimated time to complete all moves.
	EstimatedDuration time.Duration

	// CurrentImbalance is the current imbalance score before rebalancing.
	CurrentImbalance float64
}

// RebalanceExecutionResult contains the outcome of an executed rebalance.
type RebalanceExecutionResult struct {
	// MovesCompleted is the number of moves that completed successfully.
	MovesCompleted int

	// MovesFailed is the number of moves that failed.
	MovesFailed int

	// Failures carries one entry per failed move, in plan order, naming the
	// move and why it failed. len(Failures) == MovesFailed.
	Failures []RebalanceMoveFailure

	// Duration is the actual time taken to execute all moves.
	Duration time.Duration

	// FinalImbalance is the imbalance score after rebalancing.
	FinalImbalance float64
}

// RebalanceMoveFailure reports a single move that ExecuteRebalance could not
// complete.
type RebalanceMoveFailure struct {
	// ShardID is the shard the move targeted.
	ShardID uint64

	// FromNode is the move's source node address.
	FromNode string

	// ToNode is the move's destination node address.
	ToNode string

	// Step names the phase of the move that failed (see
	// RebalanceMoveError.Step). It is empty for a shared shard's move that
	// was refused before it started.
	Step string

	// Error is the failure's message.
	Error string
}

// newRebalanceMoveFailure describes the failed move and the error it failed
// with.
func newRebalanceMoveFailure(move RebalanceMovePlan, err error) RebalanceMoveFailure {
	f := RebalanceMoveFailure{
		ShardID:  move.ShardID,
		FromNode: move.FromNode,
		ToNode:   move.ToNode,
		Error:    err.Error(),
	}
	var mErr *RebalanceMoveError
	if errors.As(err, &mErr) {
		f.Step = mErr.Step
	}
	return f
}

// NodeLoadInfo describes the load distribution on a single node.
type NodeLoadInfo struct {
	// NodeID is the unique host identifier.
	NodeID string

	// Address is the node's Raft network address.
	Address string

	// ShardCount is the number of shards hosted by this node.
	ShardCount int

	// TotalKeys is the total key count across all shards on this node.
	TotalKeys uint64

	// TotalBytes is the total byte count across all shards on this node.
	TotalBytes uint64

	// LeaderCount is the number of shards for which this node is leader.
	LeaderCount int
}

// ImbalanceReportResult describes the cluster's current load distribution.
type ImbalanceReportResult struct {
	// Nodes contains per-node load distribution.
	Nodes []NodeLoadInfo

	// ImbalanceScore is the overall cluster imbalance metric.
	ImbalanceScore float64

	// Hotspots contains node IDs that are significantly overloaded.
	Hotspots []string
}

// bytesPerSecondEstimate is a conservative estimate for data transfer rate
// used to calculate estimated rebalance duration.
const bytesPerSecondEstimate = 100 * 1024 * 1024 // 100 MB/s

// hotspotThreshold defines how many standard deviations above the mean
// constitutes a hotspot.
const hotspotThreshold = 1.5

// RebalanceService implements RebalanceServicer backed by a QuicRaft host.
// The optional placementStore, keyDeliverer, barrierLookup, and selfNodeID
// fields enable Phase 4c-2 dedicated-tenant Raft group MOVE operations. The
// optional raftHost field enables the observer-first membership change and
// live-leader routing moveTenantGroupShard performs for that MOVE -- see
// SetRaftHost. When placementStore is nil, ExecuteRebalance falls back to
// the generic path (moveGenericShard), leaving existing
// non-IsolationRaft behavior intact.
type RebalanceService struct {
	host           AdminHost
	placementStore *placement.Store
	keyDeliverer   RebalanceKeyDeliverer
	barrierLookup  RebalanceBarrierLookup
	moveFence      MoveFence
	selfNodeID     string
	raftHost       RaftHost
	// joinAttestation, when set, refuses a MOVE's destination replica
	// (see addObserverReplica); nil admits as before.
	joinAttestation *cluster.JoinAttestationGate
	// catchUp bounds a shared shard's wait for the replica it added.
	catchUp catchUpWait
	logger  *slog.Logger
}

// catchUpWait bounds how long a shared shard's move waits for the replica it
// added to catch up with the leader. The caller's context bounds it too.
type catchUpWait struct {
	// stall is how long the replica may make no progress.
	stall time.Duration
	// total is how long the whole wait may take.
	total time.Duration
	// interval is the poll interval.
	interval time.Duration
}

// defaultCatchUpWait gives an operator time to start the joining replica, and
// a large shard time to stream its snapshot.
var defaultCatchUpWait = catchUpWait{
	stall:    30 * time.Second,
	total:    10 * time.Minute,
	interval: 100 * time.Millisecond,
}

// NewRebalanceService creates a new RebalanceServicer backed by the given host.
// Functional opts configure Phase 4c-2 dedicated-tenant move capabilities;
// an empty opts list produces the same generic-shard-only behaviour as before.
func NewRebalanceService(host AdminHost, opts ...RebalanceServiceOption) RebalanceServicer {
	s := &RebalanceService{host: host, catchUp: defaultCatchUpWait, logger: slog.Default()}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// SetRebalanceDeps injects the placement store, key deliverer, barrier lookup,
// and local node ID after construction. This mirrors the SetDistributor pattern
// used by DatabaseService: lifecycle.BuildServices constructs RebalanceService
// before the clusterkeys.Sender (which needs the LeaderAdminResolver built in
// start.go) is available, so post-construction injection is required.
//
// Passing nil for any argument disables the corresponding capability without
// affecting generic-shard rebalancing.
func (s *RebalanceService) SetRebalanceDeps(
	ps *placement.Store,
	d RebalanceKeyDeliverer,
	lookup RebalanceBarrierLookup,
	selfNodeID string,
) {
	s.placementStore = ps
	s.keyDeliverer = d
	s.barrierLookup = lookup
	s.selfNodeID = selfNodeID
}

// SetRaftHost injects the Raft membership-change handle used by
// moveTenantGroupShard to admit a MOVE's destination replica as a
// non-voting observer (RaftHost.AddObserver) and evict its source replica
// (RaftHost.RemoveFollowerNode), and by resolveMoveLeader to route a MOVE to
// the dedicated group's current Raft leader. Mirrors
// DatabaseService.SetRaftHost -- the daemon wires the SAME adapter instance
// into both services wherever IsolationRaft is configured (see start.go).
// When nil, moveTenantGroupShard updates placement only and relies on
// TenantShardReconciler to converge the Raft membership change
// asynchronously, exactly like DatabaseService.scaleUp/scaleDown when their
// RaftHost is unset.
func (s *RebalanceService) SetRaftHost(h RaftHost) { s.raftHost = h }

// GetShardStats returns statistics for a single shard. It queries the
// state machine for key count and byte count, and retrieves leader and
// membership information from the host.
func (s *RebalanceService) GetShardStats(ctx context.Context, shardID uint64) (*ShardStats, error) {
	if err := refuseStandalone(s.host, "GetShardStats"); err != nil {
		return nil, err
	}
	leaderID, _, err := s.host.LeaderID(shardID)
	if err != nil {
		return nil, &ShardStatsError{ShardID: shardID, Err: err}
	}

	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})
	replicaCount := 0
	for _, si := range info.ShardInfoList {
		if si.ShardID == shardID {
			replicaCount = len(si.Nodes)
			break
		}
	}

	if replicaCount == 0 {
		return nil, &ShardStatsError{ShardID: shardID, Err: &shardNotLoadedError{ShardID: shardID}}
	}

	result, err := s.host.StaleRead(ctx, shardID, &statemachine.PrefixQuery{
		Prefix: nil,
		Limit:  0,
	})
	if err != nil {
		return nil, &ShardStatsError{ShardID: shardID, Err: err}
	}

	var keyCount uint64
	var byteCount uint64
	if data, ok := result.(map[string][]byte); ok {
		keyCount = uint64(len(data))
		for k, v := range data {
			byteCount += uint64(len(k)) + uint64(len(v))
		}
	}

	return &ShardStats{
		ShardID:      shardID,
		KeyCount:     keyCount,
		ByteCount:    byteCount,
		LeaderID:     leaderID,
		ReplicaCount: replicaCount,
	}, nil
}

// CreateRebalancePlan analyzes shard distribution across nodes and generates
// an optimal move plan to balance the cluster. The algorithm identifies
// overloaded and underloaded nodes based on byte count, then proposes moves
// from overloaded to underloaded nodes until every node is within
// opts.TargetBalance percent of the mean. It plans no move ExecuteRebalance is
// bound to refuse: none of the system shard, none of a shard with one voter,
// and none to a node that holds a replica of the shard or was removed from it.
func (s *RebalanceService) CreateRebalancePlan(ctx context.Context, opts *RebalancePlanOptions) (*RebalancePlanResult, error) {
	if err := refuseStandalone(s.host, "CreateRebalancePlan"); err != nil {
		return nil, err
	}
	if opts == nil {
		opts = &RebalancePlanOptions{}
	}
	// Written so that NaN, which compares false with everything, is refused.
	if !(opts.TargetBalance >= 0 && opts.TargetBalance <= 100) {
		return nil, &InvalidTargetBalanceError{TargetBalance: opts.TargetBalance}
	}

	report, err := s.GetImbalanceReport(ctx)
	if err != nil {
		return nil, &RebalancePlanError{Err: err}
	}

	if len(report.Nodes) < 2 {
		return &RebalancePlanResult{
			CurrentImbalance: report.ImbalanceScore,
		}, nil
	}

	// Calculate the target bytes per node for a balanced distribution.
	var totalBytes uint64
	for _, n := range report.Nodes {
		totalBytes += n.TotalBytes
	}
	targetBytes := totalBytes / uint64(len(report.Nodes))

	// Build sorted lists of overloaded and underloaded nodes.
	type nodeBalance struct {
		node  NodeLoadInfo
		delta int64 // positive = overloaded, negative = underloaded
	}

	balances := make([]nodeBalance, 0, len(report.Nodes))
	for _, n := range report.Nodes {
		delta := int64(n.TotalBytes) - int64(targetBytes)
		balances = append(balances, nodeBalance{node: n, delta: delta})
	}

	// Sort overloaded nodes (most overloaded first).
	sort.Slice(balances, func(i, j int) bool {
		return balances[i].delta > balances[j].delta
	})

	// With a tolerance, the plan is done once every node is within it.
	tolerance := float64(totalBytes) / float64(len(report.Nodes)) * opts.TargetBalance / 100
	balanced := func() bool {
		if opts.TargetBalance == 0 {
			return false
		}
		for _, b := range balances {
			if math.Abs(float64(b.delta)) > tolerance {
				return false
			}
		}
		return true
	}

	// Generate moves by shifting load from overloaded to underloaded nodes.
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})

	moves := make([]RebalanceMovePlan, 0)
	moveCount := 0
	hosts := make(map[uint64]*shardHosts)

	for i := 0; i < len(balances); i++ {
		if balances[i].delta <= 0 || balanced() {
			break
		}
		// Find shards on this overloaded node.
		for _, si := range info.ShardInfoList {
			if opts.MaxMoves > 0 && moveCount >= opts.MaxMoves {
				break
			}
			if si.ShardID == shard.ShardKV {
				continue
			}

			// Check if this shard is on the overloaded node.
			isOnNode := false
			for _, addr := range si.Nodes {
				if addr == balances[i].node.Address {
					isOnNode = true
					break
				}
			}
			if !isOnNode {
				continue
			}

			held, ok := hosts[si.ShardID]
			if !ok {
				if held, err = s.readShardHosts(ctx, si); err != nil {
					return nil, &RebalancePlanError{Err: err}
				}
				hosts[si.ShardID] = held
			}
			if held.voters < 2 {
				continue
			}

			// Find the most underloaded node (last in sorted order).
			for j := len(balances) - 1; j > i; j-- {
				if balances[j].delta >= 0 {
					continue
				}
				if s.cannotHost(ctx, si.ShardID, held, balances[j].node.Address) {
					continue
				}

				// Estimate the bytes for this shard as a fraction of node total.
				shardCount := balances[i].node.ShardCount
				if shardCount == 0 {
					shardCount = 1
				}
				estimatedBytes := balances[i].node.TotalBytes / uint64(shardCount)

				moves = append(moves, RebalanceMovePlan{
					ShardID:        si.ShardID,
					FromNode:       balances[i].node.Address,
					ToNode:         balances[j].node.Address,
					EstimatedBytes: estimatedBytes,
				})
				moveCount++
				held.addrs[balances[j].node.Address] = struct{}{}

				// Adjust balances.
				balances[i].delta -= int64(estimatedBytes)
				balances[j].delta += int64(estimatedBytes)
				break
			}

			if balances[i].delta <= 0 || balanced() {
				break
			}
		}
	}

	// Calculate estimated duration based on total bytes to transfer.
	var totalTransferBytes uint64
	for _, m := range moves {
		totalTransferBytes += m.EstimatedBytes
	}
	estimatedDuration := time.Duration(0)
	if totalTransferBytes > 0 {
		estimatedDuration = time.Duration(totalTransferBytes/uint64(bytesPerSecondEstimate)) * time.Second
		if estimatedDuration == 0 {
			estimatedDuration = time.Second
		}
	}

	return &RebalancePlanResult{
		Moves:             moves,
		EstimatedDuration: estimatedDuration,
		CurrentImbalance:  report.ImbalanceScore,
	}, nil
}

// shardHosts is what a plan knows about who may take a replica of a shard.
type shardHosts struct {
	// addrs holds every node with a replica of the shard, in any role, and
	// every node the plan already moves one to.
	addrs map[string]struct{}
	// voters is the number of voters the shard has.
	voters int
	// removed holds the identities of the hosts removed from the shard, which
	// quicraft never admits to it again.
	removed map[string]struct{}
}

// readShardHosts reads the hosts of si's shard from its committed membership,
// which names the observers and witnesses this host's view of the voters does
// not.
func (s *RebalanceService) readShardHosts(ctx context.Context, si quicraft.ShardInfo) (*shardHosts, error) {
	m, err := s.host.SyncGetShardMembership(ctx, si.ShardID)
	if err != nil {
		return nil, &cluster.MembershipReadError{ShardID: si.ShardID, Err: err}
	}
	h := &shardHosts{
		addrs:   make(map[string]struct{}),
		voters:  len(m.Nodes),
		removed: make(map[string]struct{}, len(m.RemovedIdentities)),
	}
	for _, roster := range []map[uint64]string{si.Nodes, m.Nodes, m.Observers, m.Witnesses} {
		for _, addr := range roster {
			h.addrs[addr] = struct{}{}
		}
	}
	for _, identity := range m.RemovedIdentities {
		h.removed[identity] = struct{}{}
	}
	return h, nil
}

// cannotHost reports whether addr can take no new replica of the shard: it
// holds one, is planned one, or its host was removed from the shard. A host
// whose identity cannot be resolved is left for ExecuteRebalance to refuse,
// with the reason.
func (s *RebalanceService) cannotHost(ctx context.Context, shardID uint64, held *shardHosts, addr string) bool {
	if _, ok := held.addrs[addr]; ok {
		return true
	}
	if len(held.removed) == 0 {
		return false
	}
	identity, err := ResolveMemberIdentity(ctx, s.host, shardID, 0, addr, "")
	if err != nil {
		return false
	}
	_, ok := held.removed[identity]
	return ok
}

// ExecuteRebalance executes the given rebalance plan. For each move it first
// consults the placement table (when available) to determine whether the shard
// belongs to a dedicated-tenant Raft group:
//
//   - Dedicated-tenant shard: routes through moveTenantGroupShard, which
//     routes to the group's current Raft leader, admits the destination
//     observer-first, delivers the barrier key, updates the placement, and
//     evicts the source. The placement update drives orphan teardown on the
//     source node via TenantShardReconciler. See moveTenantGroupShard's doc
//     comment for the full step sequence.
//
//   - Generic (non-dedicated) shard: moveGenericShard adds the destination
//     as an observer, waits for it to catch up, promotes it, and only then
//     removes the source, so a completed move leaves the replica count as it
//     was. Generic shards share the cluster-wide barrier key and need no key
//     delivery. The system shard itself, a shard whose source is its only
//     voter, a destination already hosting the shard, and a destination with
//     no committed identity are refused with a typed error, which is logged
//     and counted as a failed move.
//
// When placementStore is nil all moves are treated as generic shards, so
// existing deployments without Phase 4c-2 wiring are unaffected.
//
// A *NotLeaderError from moveTenantGroupShard (the local node is not the
// dedicated group's current Raft leader) normally aborts the ENTIRE call immediately
// and is returned as-is (not wrapped, not counted as a failed move) rather
// than continuing to the plan's remaining moves: moveTenantGroupShard
// guarantees no mutation occurred before returning it, so the whole request
// is safe to retry in full, and returning it unwrapped lets the REST layer's
// tryForwardWrite (the same mechanism DatabaseService.ScaleForTenant relies
// on) proxy the ENTIRE rebalance-execute request to the leader via
// errors.As. Any moves already completed earlier in this same call are NOT
// rolled back -- they already committed -- so a forwarded retry that
// re-executes the full plan on the leader is idempotent for a plan whose
// moves are independent of one another (the common case; a plan mixing
// multiple dedicated groups with DIFFERENT leaders can still require more
// than one forwarding hop, which the loop-detection guard in
// forwardToLeader bounds).
//
// A generic move that must run on another node is returned the same way, but
// only while this call has changed no shard. After that it is counted as a
// failed move at step "leader-routing", so that what this call did do is
// reported; executing the plan again continues with it.
//
// A failed leadership transfer (step "leader-transfer") ends the forwarding
// for the rest of the call, for dedicated and generic moves alike: a later
// move that must run on another node is a failed move at step
// "leader-routing". The transfer is made only on the leader that is the
// source, so the node a forwarded call reaches would not report its failure.
// A move refused before anything changed, such as at "find-source", does not
// end it: that node refuses the move again.
//
// The failed transfer can still be active, and while it is the leader refuses
// every membership change of that shard. A later move of the same shard starts
// only once the transfer has ended (awaitTransferEnded), and is otherwise a
// failed move at step "leader-transfer" that changed nothing.
func (s *RebalanceService) ExecuteRebalance(ctx context.Context, plan *RebalancePlanResult) (*RebalanceExecutionResult, error) {
	if err := refuseStandalone(s.host, "ExecuteRebalance"); err != nil {
		return nil, err
	}
	if plan == nil {
		return nil, &RebalanceExecuteError{Err: &nilPlanError{}}
	}

	start := time.Now()
	completed := 0
	// changed is set once a move may have changed a shard. From then on a
	// shared shard's move that needs another leader is a reported failure:
	// forwarding the call would lose the result so far.
	changed := false
	// transferFailed is set once a move's leadership transfer failed. From then
	// on any move that needs another leader is a reported failure.
	transferFailed := false
	// handoffs holds the shards whose failed transfer can still be active.
	handoffs := make(map[uint64]struct{})
	var failures []RebalanceMoveFailure

	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})

	// Build a shardID→Placement index. A shard present in this index belongs to
	// a dedicated-tenant Raft group and requires the full tenant-aware MOVE.
	// An index that cannot be read refuses the plan: without it a dedicated
	// shard would fall through to the generic voter add.
	placementIndex, err := s.buildShardPlacementIndex(ctx)
	if err != nil {
		return nil, &RebalancePlacementReadError{Err: err}
	}

	for _, move := range plan.Moves {
		if _, ok := handoffs[move.ShardID]; ok {
			if err := s.awaitTransferEnded(ctx, move.ShardID); err != nil {
				mErr := &RebalanceMoveError{ShardID: move.ShardID, Step: stepLeaderTransfer, Err: err}
				if p, ok := placementIndex[move.ShardID]; ok {
					mErr.TenantID = p.TenantID
				}
				s.logger.Warn("rebalance: move not started, an earlier leadership transfer of the shard has not ended",
					slog.Uint64("shard_id", move.ShardID),
					slog.String("from_node", move.FromNode),
					slog.String("to_node", move.ToNode),
					slog.Any("error", err))
				failures = append(failures, newRebalanceMoveFailure(move, mErr))
				continue
			}
			delete(handoffs, move.ShardID)
		}

		// Dedicated-tenant path.
		if p, ok := placementIndex[move.ShardID]; ok {
			if err := s.moveTenantGroupShard(ctx, move, p); err != nil {
				var nle *NotLeaderError
				if errors.As(err, &nle) && !transferFailed {
					return nil, err
				}
				var step string
				var mErr *RebalanceMoveError
				if errors.As(err, &mErr) {
					step = mErr.Step
				}
				switch step {
				case "find-source", "dropping", stepLeaderRouting:
				case stepLeaderTransfer:
					transferFailed = true
					handoffs[move.ShardID] = struct{}{}
				default:
					changed = true
				}
				s.logger.Warn("rebalance: move failed",
					slog.Uint64("shard_id", move.ShardID),
					slog.String("tenant", p.TenantID),
					slog.String("database", p.Database),
					slog.String("from_node", move.FromNode),
					slog.String("to_node", move.ToNode),
					slog.Any("error", err))
				failures = append(failures, newRebalanceMoveFailure(move, err))
				continue
			}
			changed = true
			completed++
			continue
		}

		// Generic (non-dedicated) path.
		moved, err := s.moveGenericShard(ctx, info, move)
		changed = changed || moved
		if err != nil {
			var mErr *RebalanceMoveError
			started := errors.As(err, &mErr)
			if started && mErr.Step == stepLeaderRouting && !changed && !transferFailed {
				return nil, err
			}
			if started && mErr.Step == stepLeaderTransfer {
				transferFailed = true
				handoffs[move.ShardID] = struct{}{}
			}
			msg := "rebalance: move refused"
			if started {
				msg = "rebalance: move failed"
			}
			s.logger.Warn(msg,
				slog.Uint64("shard_id", move.ShardID),
				slog.String("from_node", move.FromNode),
				slog.String("to_node", move.ToNode),
				slog.Any("error", err))
			failures = append(failures, newRebalanceMoveFailure(move, err))
			continue
		}

		completed++
	}

	duration := time.Since(start)

	// Calculate final imbalance.
	finalImbalance := plan.CurrentImbalance
	if completed > 0 {
		report, err := s.GetImbalanceReport(ctx)
		if err == nil {
			finalImbalance = report.ImbalanceScore
		}
	}

	return &RebalanceExecutionResult{
		MovesCompleted: completed,
		MovesFailed:    len(failures),
		Failures:       failures,
		Duration:       duration,
		FinalImbalance: finalImbalance,
	}, nil
}

// stepLeaderRouting is the RebalanceMoveError.Step of a move that must run on
// another node, the shard's leader. It is reported before the move has changed
// the shard's membership.
const stepLeaderRouting = "leader-routing"

// stepLeaderTransfer is the RebalanceMoveError.Step of a move whose source
// leads the shard and could not hand leadership to another voter.
const stepLeaderTransfer = "leader-transfer"

// awaitTransferEnded waits until this node, which asked for a leadership
// transfer of shardID that failed, can tell that none is active any more. It
// waits no longer than a transfer is given to complete, and then returns what
// the last read answered (see leaderTransferLapsed).
func (s *RebalanceService) awaitTransferEnded(ctx context.Context, shardID uint64) error {
	lapsed := leaderTransferLapsed(s.host, shardID)
	deadline := time.Now().Add(defaultLeaderTransferWaitTimeout)
	for {
		err := lapsed(ctx, time.Until(deadline))
		if err == nil || time.Until(deadline) <= defaultLeaderTransferWaitInterval {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(defaultLeaderTransferWaitInterval):
		}
	}
}

// moveGenericShard moves the replica of a non-dedicated shard on
// move.FromNode to move.ToNode. changed reports whether it changed, or may
// have changed, the shard's membership.
//
// These are refused before anything changes, with the error as it is:
//   - the system shard (*RebalanceSystemShardMoveError);
//   - a destination the shard's committed membership already names as a voter,
//     observer or witness (*RebalanceTargetHostsReplicaError);
//   - a destination no committed membership names, with the
//     *MemberIdentityError ResolveMemberIdentity returns, since a rebalance
//     has no operator to supply an identity;
//   - a source that is the shard's only voter (*RebalanceSoleReplicaError).
//
// Every later failure is a *RebalanceMoveError naming its step:
//
//  1. "find-source": the source must be a voter of the shard.
//  2. "wait-leader", "leader-transfer", "leader-routing": only the leader can
//     change the membership, and a leader must not remove itself, so the move
//     runs on a leader that is not the source. See routeGenericMove.
//  3. "add-observer": the destination joins without a vote, so a replica that
//     never starts costs the shard no quorum.
//  4. "catch-up": it must replicate the leader's log.
//  5. "promote": it becomes a voter, and must still be caught up.
//  6. "remove-node": the source is removed.
//
// A failure leaves every voter the shard had in place. It does not undo the
// steps before it: removing the new replica would ban its host from the shard
// for good. Each change is fenced with the membership it was decided on.
//
// A move that already happened succeeds without a change, so a plan can be
// executed again. The proof is that the destination is a voter and the
// source's identity is among those removed from the shard.
func (s *RebalanceService) moveGenericShard(ctx context.Context, info *quicraft.NodeHostInfo, move RebalanceMovePlan) (changed bool, err error) {
	if move.ShardID == shard.ShardKV {
		return false, &RebalanceSystemShardMoveError{ShardID: move.ShardID, ToNode: move.ToNode}
	}
	local, ok := findShardInfo(info, move.ShardID)
	if !ok {
		return false, quicraft.ErrShardNotFound
	}

	// The committed membership, not this host's view of its voters, is what
	// says whether the destination already holds a replica — as a voter, an
	// observer or a witness — and which replica IDs are spent: a removed ID
	// is never reused.
	m, err := s.host.SyncGetShardMembership(ctx, move.ShardID)
	if err != nil {
		return false, &cluster.MembershipReadError{ShardID: move.ShardID, Err: err}
	}
	if s.genericMoveDone(ctx, m, move) {
		return false, nil
	}
	var maxID uint64
	for _, roster := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		for rid, addr := range roster {
			if addr == move.ToNode {
				return false, &RebalanceTargetHostsReplicaError{ShardID: move.ShardID, ToNode: move.ToNode}
			}
			maxID = max(maxID, rid)
		}
	}
	for rid := range m.Removed {
		maxID = max(maxID, rid)
	}
	newID := maxID + 1

	// With a join-attestation gate set, the destination joins only with an
	// attestation, and a MOVE carries none: refuse before the proposal, as a
	// tenant-group MOVE's destination is refused.
	if s.joinAttestation != nil {
		if err := s.joinAttestation.Admit(ctx, move.ShardID, newID, move.ToNode, "", nil); err != nil {
			return false, err
		}
	}
	identity, err := ResolveMemberIdentity(ctx, s.host, move.ShardID, newID, move.ToNode, "")
	if err != nil {
		return false, err
	}

	fail := func(step string, err error) error {
		return &RebalanceMoveError{ShardID: move.ShardID, Step: step, Err: err}
	}
	sourceID, ok := memberAt(m.Nodes, move.FromNode)
	if !ok {
		return false, fail("find-source", &sourceReplicaNotFoundError{ShardID: move.ShardID, FromNode: move.FromNode})
	}
	if len(m.Nodes) == 1 {
		return false, &RebalanceSoleReplicaError{ShardID: move.ShardID, FromNode: move.FromNode}
	}
	if step, err := s.routeGenericMove(ctx, m, move.ShardID, local.ReplicaID, sourceID); err != nil {
		return false, fail(step, err)
	}

	s.logger.Info("rebalance: adding replica; start it on the destination node if it is not running",
		slog.Uint64("shard_id", move.ShardID),
		slog.Uint64("replica_id", newID),
		slog.String("to_node", move.ToNode))
	if err := requestResult(s.host.RequestAddObserverWithIdentity(ctx, move.ShardID, newID, move.ToNode, identity, m.ConfigChangeID)); err != nil {
		return true, fail("add-observer", err)
	}
	if err := s.awaitCaughtUp(ctx, move, local.ReplicaID, newID); err != nil {
		return true, fail("catch-up", err)
	}

	fence, err := s.confirmMove(ctx, move, sourceID, newID, quicraft.ReplicaRoleObserver)
	if err != nil {
		return true, fail("promote", err)
	}
	if err := requestResult(s.host.RequestAddNodeWithIdentity(ctx, move.ShardID, newID, move.ToNode, identity, fence)); err != nil {
		return true, fail("promote", err)
	}
	if err := s.awaitCaughtUp(ctx, move, local.ReplicaID, newID); err != nil {
		return true, fail("catch-up", err)
	}

	fence, err = s.confirmMove(ctx, move, sourceID, newID, quicraft.ReplicaRoleVoter)
	if err != nil {
		return true, fail("remove-node", err)
	}
	if err := requestResult(s.host.RequestRemoveNode(ctx, move.ShardID, sourceID, fence)); err != nil {
		return true, fail("remove-node", err)
	}
	return true, nil
}

// genericMoveDone reports whether m shows that move already completed: the
// destination is a voter, the source is no member, and the identity of the
// source's host is among those removed from the shard. Without that last proof
// the destination is simply a node that already hosts the shard.
func (s *RebalanceService) genericMoveDone(ctx context.Context, m *quicraft.Membership, move RebalanceMovePlan) bool {
	if len(m.RemovedIdentities) == 0 {
		return false
	}
	if _, ok := memberAt(m.Nodes, move.ToNode); !ok {
		return false
	}
	for _, roster := range []map[uint64]string{m.Nodes, m.Observers, m.Witnesses} {
		if _, ok := memberAt(roster, move.FromNode); ok {
			return false
		}
	}
	source, err := ResolveMemberIdentity(ctx, s.host, move.ShardID, 0, move.FromNode, "")
	if err != nil || source == "" {
		return false
	}
	for _, identity := range m.RemovedIdentities {
		if identity == source {
			return true
		}
	}
	return false
}

// routeGenericMove returns nil when this node leads the shard and is not the
// move's source. Otherwise it returns the step that failed: with
// stepLeaderRouting the error is the *NotLeaderError naming the node the move
// must run on. A leader that is the source first hands leadership to another
// voter, because a leader that removes itself can strand the voters left
// behind (see transferLeadershipAwayFromRemoved). It checkpoints the leases
// ahead of the request, and again if the request has to be repeated.
func (s *RebalanceService) routeGenericMove(ctx context.Context, m *quicraft.Membership, shardID, localID, sourceID uint64) (step string, err error) {
	resolver := hostLeaderResolver{host: s.host}
	if err := waitForShardLeaderKnown(ctx, resolver, shardID, defaultScaleLeaderWaitTimeout, defaultScaleLeaderWaitInterval); err != nil {
		return "wait-leader", err
	}
	leaderID, ok, err := s.host.LeaderID(shardID)
	if err != nil {
		return "wait-leader", err
	}
	if ok && leaderID == localID && localID != sourceID {
		return "", nil
	}
	if ok && leaderID == localID {
		target := s.leaderTransferTarget(m, shardID, sourceID)
		checkpointLeasesBeforeTransfer(ctx, s.host, s.logger, shardID)
		if err := s.host.RequestLeaderTransfer(ctx, shardID, target); err != nil {
			return stepLeaderTransfer, err
		}
		err := awaitLeaderTransfer(ctx,
			func() (uint64, bool, error) {
				id, ok, err := s.host.LeaderID(shardID)
				leaderID = id
				return id, ok, err
			},
			func(id uint64) bool { return id != sourceID },
			leaseCheckpointBeforeRepeat(s.host, s.logger, shardID),
			func() error { return s.host.RequestLeaderTransfer(ctx, shardID, target) },
			&LeaderTransferTimeoutError{ShardID: shardID, FromReplicaID: sourceID, ToReplicaID: target, Timeout: defaultLeaderTransferWaitTimeout})
		if err != nil {
			return stepLeaderTransfer, err
		}
	}
	return stepLeaderRouting, &NotLeaderError{ShardID: shardID, LeaderID: leaderID, LeaderAddress: m.Nodes[leaderID]}
}

// leaderTransferTarget picks the voter other than sourceID to hand the shard's
// leadership to: the furthest replicated of those that answer the leader, or
// the lowest replica ID when the leader reports no progress. The caller has
// checked that the shard has another voter.
func (s *RebalanceService) leaderTransferTarget(m *quicraft.Membership, shardID, sourceID uint64) uint64 {
	var target, match uint64
	if si, ok := findShardInfo(s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true}), shardID); ok {
		for _, r := range si.Replicas {
			if _, voter := m.Nodes[r.ReplicaID]; !voter || r.ReplicaID == sourceID || !r.Active {
				continue
			}
			if target == 0 || r.Match > match {
				target, match = r.ReplicaID, r.Match
			}
		}
	}
	if target != 0 {
		return target
	}
	for rid := range m.Nodes {
		if rid != sourceID && (target == 0 || rid < target) {
			target = rid
		}
	}
	return target
}

// awaitCaughtUp waits until the leader, this node, reports that replicaID
// answers it and holds every log entry the leader had applied one poll
// earlier. It returns *RebalanceCatchUpError once the replica has made no
// progress for s.catchUp.stall or the wait has taken s.catchUp.total,
// *NotLeaderError when this node stops leading, and ctx's error when ctx ends.
func (s *RebalanceService) awaitCaughtUp(ctx context.Context, move RebalanceMovePlan, localID, replicaID uint64) error {
	start := time.Now()
	progressed := start
	var applied, match uint64
	for {
		if leaderID, ok, err := s.host.LeaderID(move.ShardID); err == nil && ok && leaderID != localID {
			return &NotLeaderError{ShardID: move.ShardID, LeaderID: leaderID}
		}
		si, _ := findShardInfo(s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true}), move.ShardID)
		for _, r := range si.Replicas {
			if r.ReplicaID != replicaID {
				continue
			}
			if applied > 0 && r.Active && r.State == "replicate" && r.Match >= applied {
				return nil
			}
			// A snapshot in flight moves no index until it is installed.
			if r.Match > match || (r.Active && r.State == "snapshot") {
				match, progressed = r.Match, time.Now()
			}
		}
		applied = si.LastApplied

		now := time.Now()
		if now.Sub(progressed) >= s.catchUp.stall || now.Sub(start) >= s.catchUp.total {
			return &RebalanceCatchUpError{
				ShardID:   move.ShardID,
				ReplicaID: replicaID,
				ToNode:    move.ToNode,
				Waited:    now.Sub(start).Round(time.Millisecond),
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.catchUp.interval):
		}
	}
}

// confirmMove reads the shard's membership again and returns the index that
// fences the move's next change to it. It fails unless the source is still a
// voter and the new replica still has role.
func (s *RebalanceService) confirmMove(ctx context.Context, move RebalanceMovePlan, sourceID, newID uint64, role quicraft.ReplicaRole) (uint64, error) {
	m, err := s.host.SyncGetShardMembership(ctx, move.ShardID)
	if err != nil {
		return 0, &cluster.MembershipReadError{ShardID: move.ShardID, Err: err}
	}
	if m.Nodes[sourceID] != move.FromNode {
		return 0, &moveMembershipChangedError{ShardID: move.ShardID, ReplicaID: sourceID, Node: move.FromNode, Role: quicraft.ReplicaRoleVoter}
	}
	roster := m.Observers
	if role == quicraft.ReplicaRoleVoter {
		roster = m.Nodes
	}
	if roster[newID] != move.ToNode {
		return 0, &moveMembershipChangedError{ShardID: move.ShardID, ReplicaID: newID, Node: move.ToNode, Role: role}
	}
	return m.ConfigChangeID, nil
}

// requestResult waits for a membership request that was accepted, and returns
// the error of one that was not.
func requestResult(rs *quicraft.RequestState, err error) error {
	if err != nil {
		return err
	}
	_, err = rs.Result()
	return err
}

// findShardInfo returns info's entry for shardID.
func findShardInfo(info *quicraft.NodeHostInfo, shardID uint64) (quicraft.ShardInfo, bool) {
	for _, si := range info.ShardInfoList {
		if si.ShardID == shardID {
			return si, true
		}
	}
	return quicraft.ShardInfo{}, false
}

// memberAt returns the ID of roster's replica at addr.
func memberAt(roster map[uint64]string, addr string) (uint64, bool) {
	for rid, a := range roster {
		if a == addr {
			return rid, true
		}
	}
	return 0, false
}

// buildShardPlacementIndex lists all placements from the store and returns a
// map of ShardID → *Placement. It returns a nil map and no error when
// placementStore is nil (no dedicated tenant shards exist), and List's error
// when the records cannot be read: an index missing for that reason is not an
// empty one.
func (s *RebalanceService) buildShardPlacementIndex(ctx context.Context) (map[uint64]*placement.Placement, error) {
	if s.placementStore == nil {
		return nil, nil
	}
	placements, err := s.placementStore.List(ctx)
	if err != nil {
		return nil, err
	}
	idx := make(map[uint64]*placement.Placement, len(placements))
	for _, p := range placements {
		idx[p.ShardID] = p
	}
	return idx, nil
}

// moveTenantGroupShard executes a single MOVE for a dedicated-tenant Raft
// group by composing the SAME observer-first primitives
// DatabaseService.ScaleForTenant uses (addObserverReplica /
// removeReplicaFromGroup / resolveGroupLeader, all defined in
// database_service.go) rather than duplicating scale-up/scale-down's
// ordering, quorum-safety, and leader-routing logic: a MOVE is exactly a
// scale-up of the destination followed by a scale-down of the source.
//
//  0. Resolve the dedicated group's CURRENT Raft leader (resolveMoveLeader)
//     and, when the local node is not it, fail with *NotLeaderError so the
//     REST layer's tryForwardWrite can proxy the whole rebalance-execute
//     request there -- go-quicraft hard-rejects AddObserver/
//     RemoveFollowerNode on any non-leader member.
//  1. Wait for the shard to report a known Raft leader (mirrors
//     DatabaseService.scaleUp/scaleDown's identical wait; AddObserver/
//     RemoveFollowerNode are hard-rejected until it is known).
//  2. Locate the source replica in the placement entry.
//  3. Assign the destination a new replica ID (max existing + 1) and build
//     it as a NON-VOTING OBSERVER (placement.ReplicaStateObserver): admitting
//     it directly as a voter can transiently break the group's existing
//     quorum before it has caught up -- see addObserverReplica's doc comment.
//  4. addObserverReplica: persist placement (dst added) -> best-effort key
//     delivery -> RaftHost.AddObserver. Placement MUST be persisted before
//     key delivery -- see addObserverReplica.
//  5. removeReplicaFromGroup: RaftHost.RemoveFollowerNode -> persist
//     placement (src removed). The source is evicted from Raft before its
//     placement entry goes, because the placement is what stops it -- see
//     removeReplicaFromGroup.
//
// The destination is promoted from observer to a full voting member
// asynchronously, off this request path, by TenantShardReconciler's
// Observer -> ObserverReady -> Active state machine -- exactly as for a
// scale-up replica.
//
// Failure semantics:
//   - Step 0 (leader-routing): no mutation has occurred; safe to forward
//     and retry in full.
//   - Step 0 (leader-transfer): the source is on this node, and no leader
//     other than the source was confirmed. No mutation has occurred, and the
//     move is counted as failed.
//   - Steps 1–3 fail: no placement change has been made; the move is
//     counted as failed and the cluster is left in its pre-move state.
//   - Step 4 (add-placement/add-observer) fails: see addObserverReplica.
//     An add-observer failure leaves the just-persisted placement in place
//     (dst added) for a retry to pick up; the source is never touched.
//   - Step 5 (remove-placement/remove-node) fails: the placement already
//     reflects the intended post-move state (dst in, src out).
//     TenantShardReconciler will eventually stop the src shard when it
//     reconciles the updated placement. The move is counted as failed so
//     the caller can alert or retry.
func (s *RebalanceService) moveTenantGroupShard(ctx context.Context, move RebalanceMovePlan, p *placement.Placement) error {
	// Step -1: a database mid-drop is never rebalanced. p is the caller's
	// snapshot of the placement entry the whole MOVE plan was computed
	// against; if it already shows Dropping=true, admitting or removing a
	// replica here would mutate quota and Raft membership while the
	// database is being torn down (go-qrdb#482 round 3, finding 5).
	if p.Dropping {
		return &RebalanceMoveError{
			ShardID:  move.ShardID,
			TenantID: p.TenantID,
			Step:     "dropping",
			Err:      &database.DroppingError{Name: p.Database, TenantID: p.TenantID},
		}
	}

	// Step -0.5: a tenant mid volume pool move keeps its replica set: the
	// move copies the replicas its journal records, so an added
	// destination would stay on the source pool past cut over and a
	// removed source would leave a copy step that never completes.
	if err := s.checkMoveFence(ctx, p.TenantID); err != nil {
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: "volume-move", Err: err}
	}

	// Step -0.25: with a join-attestation gate set, the destination is
	// refused (addObserverReplica's refusal), so refuse before Step 0 can
	// transfer leadership away from a local source for a MOVE that would
	// never run.
	if s.joinAttestation != nil {
		err := s.joinAttestation.Admit(ctx, p.ShardID, placementMaxReplicaID(p)+1, move.ToNode, "", nil)
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: "add-observer", Err: err}
	}

	// Step 0: route to the dedicated group's current Raft leader. When the
	// source is ALSO the local node, resolveMoveLeader additionally
	// transfers leadership away before reporting itself as not-the-leader
	// -- see its doc comment.
	isLeader, leaderAddr, err := s.resolveMoveLeader(ctx, move, p)
	if err != nil {
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: stepLeaderTransfer, Err: err}
	}
	if !isLeader {
		return &RebalanceMoveError{
			ShardID:  move.ShardID,
			TenantID: p.TenantID,
			Step:     "leader-routing",
			Err:      &NotLeaderError{ShardID: p.ShardID, LeaderAddress: leaderAddr},
		}
	}

	// Step 1: fail closed before any mutation rather than racing an
	// election that has not yet settled.
	if s.raftHost != nil {
		if err := waitForShardLeaderKnown(ctx, s.raftHost, p.ShardID, defaultScaleLeaderWaitTimeout, defaultScaleLeaderWaitInterval); err != nil {
			return &RebalanceMoveError{
				ShardID:  move.ShardID,
				TenantID: p.TenantID,
				Step:     "wait-leader",
				Err:      err,
			}
		}
	}

	// Step 2: locate the source replica.
	srcReplica, ok := findReplicaByAddr(p, move.FromNode)
	if !ok {
		return &RebalanceMoveError{
			ShardID:  move.ShardID,
			TenantID: p.TenantID,
			Step:     "find-source",
			Err:      &sourceReplicaNotFoundError{ShardID: move.ShardID, FromNode: move.FromNode},
		}
	}

	// Step 3: assign the destination replica ID and build it as an
	// observer. NodeID == RaftAddr by cluster convention. DataRoot is left
	// empty (never copied from an existing replica) so the destination
	// resolves its OWN local volume-pool root via LocalRootResolver when the
	// reconciler materializes it -- exactly like PlaceAdditional's scale-up
	// replicas (placement/scheduler.go). A Placement's replicas do NOT share
	// a single DataRoot: persistPlacement records a real absolute path only
	// for the replica local to the node that created the database, and ""
	// for every other replica (BUG 1 fix; see
	// placementRaftInfoSource.databaseAndPlacementInfo's doc comment).
	// Reusing another replica's DataRoot here (the bug this comment
	// replaces) planted the destination's on-disk shard under that OTHER
	// replica's node-local path instead of the destination's own volume
	// pool.
	newReplicaID := placementMaxReplicaID(p) + 1
	dstReplica := placement.Replica{
		ReplicaID: newReplicaID,
		NodeID:    move.ToNode,
		RaftAddr:  move.ToNode,
		DataRoot:  "",
		State:     placement.ReplicaStateObserver,
	}

	// Step 4: admit the destination, observer-first.
	updated, kerr, placementFailed, err := addObserverReplica(
		ctx, s.raftHost, s.placementStore, s.keyDeliverer, s.barrierLookup, p, dstReplica, s.selfNodeID, s.joinAttestation)
	if kerr != nil {
		s.logger.Warn("clusterkeys: key distribution failed for rebalance MOVE destination, follower will reconcile",
			slog.String("tenant", p.TenantID),
			slog.String("database", p.Database),
			slog.Uint64("shard_id", move.ShardID),
			slog.String("dst_node", move.ToNode),
			slog.Any("error", kerr))
	}
	if err != nil {
		step := "add-observer"
		if placementFailed {
			step = "add-placement"
		}
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: step, Err: err}
	}

	// Step 5: evict the source. A move admitted since Step -0.5 recorded
	// the source among its nodes; removing it would strand that step, so
	// the fence is read again and the destination stays as an extra
	// replica (the move resyncs its node set and copies it too).
	if err := s.checkMoveFence(ctx, p.TenantID); err != nil {
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: "volume-move", Err: err}
	}
	if _, placementFailed, err := removeReplicaFromGroup(ctx, s.raftHost, s.placementStore, updated, srcReplica.ReplicaID); err != nil {
		step := "remove-node"
		if placementFailed {
			step = "remove-placement"
		}
		return &RebalanceMoveError{ShardID: move.ShardID, TenantID: p.TenantID, Step: step, Err: err}
	}

	return nil
}

// checkMoveFence answers the composed MoveFence's refusal for tenantID, nil
// when no fence is composed or the tenant is not moving.
func (s *RebalanceService) checkMoveFence(ctx context.Context, tenantID string) error {
	if s.moveFence == nil {
		return nil
	}
	return s.moveFence(ctx, tenantID)
}

// resolveMoveLeader determines whether the local node can safely execute
// this MOVE locally, so moveTenantGroupShard can either proceed or report
// the address of a node the caller should forward the whole
// rebalance-execute request to instead.
//
// The ordinary case delegates to resolveGroupLeader (database_service.go),
// the same routing logic DatabaseService.resolveScaleLeader uses, so a
// scale and a MOVE membership change are routed identically; see
// resolveScaleLeader's doc comment for the full return-value rationale,
// which applies unchanged here.
//
// A MOVE has two additional cases resolveScaleLeader never needs to handle,
// both rooted in the same fact: RaftHost only ever exposes the LOCAL node's
// Raft state, so a node holding no replica of the group at all cannot name
// its current leader (LeaderReplicaID errors for a group the host does not
// run) and must fall back to SOME other member's address.
//
// 1. Self is the source AND the leader. Removing the current leader via
// RemoveFollowerNode without first transferring leadership away is unsafe
// (see transferLeadershipAwayFromRemoved's doc comment), and once this node
// transfers leadership away from itself it can no longer complete the
// removal itself -- go-quicraft rejects a RemoveFollowerNode call from a
// node that is no longer the leader. So when the source IS this node AND
// this node IS the leader, resolveMoveLeader proactively transfers
// leadership to another voting replica right here -- BEFORE any placement
// mutation, so it is always safe to retry the whole request -- and reports
// itself as NOT the leader, with the address of the NEW leader. The REST
// layer's tryForwardWrite then retries the ENTIRE MOVE there, where the
// source is a different (non-executing) replica and this case can never
// recur for the same request.
//
// A source on this node therefore never runs its own MOVE. While no leader is
// known this node may still win the election, so resolveMoveLeader first waits
// for a leader, and reads it again after the transfer. Only a confirmed leader
// other than the source is reported. No known leader, a transfer that fails or
// times out, and a source that still leads are returned as the error: this node
// may lead, and is the replica to be removed; and the repeated transfer can
// outlast the wait, during which the leader refuses the AddObserver whose
// replica is by then in the placement. A group whose source is its only voter
// is refused with *RebalanceSoleReplicaError for the same reason.
//
// 2. Self holds no replica of the group at all (the request was submitted
// to, or forwarded to, a node outside the dedicated group). Naively
// guessing any member here -- as resolveGroupLeader's own fallback does,
// having no notion of the MOVE at all -- can guess the source itself; if
// that guess then also turns out to be the current leader, case 1 fires on
// the VERY NEXT hop and needs yet another hop to reach the transfer's new
// leader, two hops where the naive guess budgeted for none. This was
// observed directly in practice. resolveMoveLeader closes this by never
// guessing the source: when this node is not a member, it picks any OTHER
// replica instead (anyMemberAddrExcept), guaranteed not to be the MOVE's
// source. Forwarding there ends in at most two further hops: if that
// replica turns out to BE the leader, case 1 cannot apply to it either (it
// is not the source), so it executes the MOVE directly; if it is not the
// leader, it IS a real member, so resolveGroupLeader there resolves the
// ACTUAL current leader from its own local Raft state (never another
// guess) -- and only if THAT leader happens to be the source does case 1
// apply, for exactly one more hop to the transfer's new leader. Three hops,
// maximum, deterministically -- never unbounded -- which is exactly what
// the REST layer's forwardToLeader (maxForwardHops, pkg/api/rest/server.go)
// is sized for; a chain any longer is a genuine loop and is still rejected.
// The one case with no alternative member to pick is RF=1, where the sole
// replica IS the source by definition: there is no OTHER replica to guess
// regardless, so resolveMoveLeader falls back to resolveGroupLeader's
// ordinary guess (that replica itself), unchanged from before.
func (s *RebalanceService) resolveMoveLeader(ctx context.Context, move RebalanceMovePlan, p *placement.Placement) (isLocalLeader bool, leaderAddr string, err error) {
	if s.raftHost != nil && s.selfNodeID != "" && !isPlacementMember(p, s.selfNodeID) {
		if alt, ok := anyMemberAddrExcept(p, move.FromNode); ok {
			return false, alt, nil
		}
	}

	isLocalLeader, leaderAddr, _ = resolveGroupLeader(ctx, s.raftHost, s.selfNodeID, p)
	if !isLocalLeader || s.raftHost == nil {
		return isLocalLeader, leaderAddr, nil
	}

	srcReplica, ok := findReplicaByAddr(p, move.FromNode)
	if !ok || (srcReplica.NodeID != s.selfNodeID && srcReplica.RaftAddr != s.selfNodeID) {
		// The source is not this node -- the ordinary case.
		return true, "", nil
	}

	if err := waitForShardLeaderKnown(ctx, s.raftHost, p.ShardID, defaultScaleLeaderWaitTimeout, defaultScaleLeaderWaitInterval); err != nil {
		return false, "", err
	}
	if err := transferLeadershipAwayFromRemoved(ctx, s.raftHost, s.host, s.logger, p, p.ShardID, srcReplica.ReplicaID); err != nil {
		return false, "", err
	}

	leaderID, known, err := s.raftHost.LeaderReplicaID(ctx, p.ShardID)
	if err != nil {
		return false, "", err
	}
	if !known {
		return false, "", &ShardLeaderTimeoutError{ShardID: p.ShardID, Timeout: defaultScaleLeaderWaitTimeout}
	}
	if leaderID == srcReplica.ReplicaID {
		return false, "", sourceStillLeadsError(p, move.FromNode, leaderID)
	}
	for _, r := range p.Replicas {
		if r.ReplicaID == leaderID {
			return false, r.RaftAddr, nil
		}
	}
	// The leader joined after p was read, so its address is not known here.
	return false, "", nil
}

// sourceStillLeadsError is the refusal of a move whose source, replica
// sourceID of p on fromNode, leads the group after the leadership transfer: no
// other voter exists to take the leadership, or the source has it again.
func sourceStillLeadsError(p *placement.Placement, fromNode string, sourceID uint64) error {
	for _, r := range p.Replicas {
		if r.ReplicaID != sourceID && r.State == placement.ReplicaStateActive {
			return &LeaderTransferTimeoutError{ShardID: p.ShardID, FromReplicaID: sourceID, Timeout: defaultLeaderTransferWaitTimeout}
		}
	}
	return &RebalanceSoleReplicaError{ShardID: p.ShardID, FromNode: fromNode}
}

// findReplicaByAddr returns the Replica whose NodeID or RaftAddr matches addr
// and true, or a zero Replica and false when no match is found.
func findReplicaByAddr(p *placement.Placement, addr string) (placement.Replica, bool) {
	for _, r := range p.Replicas {
		if r.NodeID == addr || r.RaftAddr == addr {
			return r, true
		}
	}
	return placement.Replica{}, false
}

// isPlacementMember reports whether nodeID matches the NodeID of any
// replica in p. It mirrors resolveGroupLeader's own membership check
// (database_service.go) so resolveMoveLeader can decide, before consulting
// RaftHost, whether local Raft state can say anything about this group at
// all.
func isPlacementMember(p *placement.Placement, nodeID string) bool {
	for i := range p.Replicas {
		if p.Replicas[i].NodeID == nodeID {
			return true
		}
	}
	return false
}

// anyMemberAddrExcept returns the RaftAddr of a replica in p other than the
// one at excludeAddr, for resolveMoveLeader's non-member leader-resolution
// fallback (see its doc comment, case 2). ok is false only when every
// replica shares excludeAddr's address -- the degenerate RF=1 case, where
// no alternative exists.
func anyMemberAddrExcept(p *placement.Placement, excludeAddr string) (addr string, ok bool) {
	for _, r := range p.Replicas {
		if r.RaftAddr != excludeAddr {
			return r.RaftAddr, true
		}
	}
	return "", false
}

// placementMaxReplicaID returns the largest ReplicaID across all replicas in
// p. Returns 0 for an empty placement (the first replica will get ID 1). It
// delegates to placement.MaxReplicaID, which also backs
// DatabaseService.ScaleForTenant's replica-ID assignment.
func placementMaxReplicaID(p *placement.Placement) uint64 {
	return placement.MaxReplicaID(p)
}

// clonePlacementWithReplica returns a copy of p with r appended to Replicas.
// RF is updated to reflect the new replica count.
func clonePlacementWithReplica(p *placement.Placement, r placement.Replica) *placement.Placement {
	replicas := make([]placement.Replica, len(p.Replicas)+1)
	copy(replicas, p.Replicas)
	replicas[len(p.Replicas)] = r
	clone := *p
	clone.Replicas = replicas
	clone.RF = len(replicas)
	return &clone
}

// GetImbalanceReport returns the current cluster balance report including
// per-node load distribution, overall imbalance score, and hotspot
// identification. The imbalance score is calculated as the coefficient
// of variation (standard deviation / mean) of byte counts across nodes.
func (s *RebalanceService) GetImbalanceReport(ctx context.Context) (*ImbalanceReportResult, error) {
	if err := refuseStandalone(s.host, "GetImbalanceReport"); err != nil {
		return nil, err
	}
	info := s.host.NodeHostInfo(quicraft.NodeHostInfoOption{SkipLogInfo: true})

	// Build per-node load information.
	nodeMap := make(map[string]*NodeLoadInfo)

	for _, si := range info.ShardInfoList {
		for _, addr := range si.Nodes {
			node, ok := nodeMap[addr]
			if !ok {
				node = &NodeLoadInfo{
					NodeID:  addr,
					Address: addr,
				}
				nodeMap[addr] = node
			}
			node.ShardCount++
			if si.IsLeader {
				node.LeaderCount++
			}
		}
	}

	// Collect shard stats for byte/key counts.
	for _, si := range info.ShardInfoList {
		result, err := s.host.StaleRead(ctx, si.ShardID, &statemachine.PrefixQuery{
			Prefix: nil,
			Limit:  0,
		})
		if err != nil {
			continue
		}

		data, ok := result.(map[string][]byte)
		if !ok {
			continue
		}

		var keyCount uint64
		var byteCount uint64
		for k, v := range data {
			keyCount++
			byteCount += uint64(len(k)) + uint64(len(v))
		}

		// Distribute this shard's stats to all nodes hosting it.
		for _, addr := range si.Nodes {
			if node, ok := nodeMap[addr]; ok {
				node.TotalKeys += keyCount
				node.TotalBytes += byteCount
			}
		}
	}

	nodes := make([]NodeLoadInfo, 0, len(nodeMap))
	for _, n := range nodeMap {
		nodes = append(nodes, *n)
	}

	// Sort nodes by address for deterministic output.
	sort.Slice(nodes, func(i, j int) bool {
		return nodes[i].Address < nodes[j].Address
	})

	// Calculate imbalance score using coefficient of variation of byte counts.
	imbalanceScore := calculateImbalanceScore(nodes)

	// Identify hotspots: nodes with byte count > mean + hotspotThreshold * stddev.
	hotspots := identifyHotspots(nodes)

	return &ImbalanceReportResult{
		Nodes:          nodes,
		ImbalanceScore: imbalanceScore,
		Hotspots:       hotspots,
	}, nil
}

// calculateImbalanceScore computes the coefficient of variation of byte
// counts across nodes. A score of 0.0 means perfectly balanced; higher
// values indicate greater imbalance.
func calculateImbalanceScore(nodes []NodeLoadInfo) float64 {
	if len(nodes) <= 1 {
		return 0.0
	}

	var sum float64
	for _, n := range nodes {
		sum += float64(n.TotalBytes)
	}
	mean := sum / float64(len(nodes))

	if mean == 0 {
		return 0.0
	}

	var variance float64
	for _, n := range nodes {
		diff := float64(n.TotalBytes) - mean
		variance += diff * diff
	}
	variance /= float64(len(nodes))

	stddev := math.Sqrt(variance)
	return stddev / mean
}

// identifyHotspots returns node IDs where byte count exceeds
// mean + hotspotThreshold * stddev.
func identifyHotspots(nodes []NodeLoadInfo) []string {
	if len(nodes) <= 1 {
		return nil
	}

	var sum float64
	for _, n := range nodes {
		sum += float64(n.TotalBytes)
	}
	mean := sum / float64(len(nodes))

	var variance float64
	for _, n := range nodes {
		diff := float64(n.TotalBytes) - mean
		variance += diff * diff
	}
	variance /= float64(len(nodes))

	stddev := math.Sqrt(variance)
	threshold := mean + hotspotThreshold*stddev

	hotspots := make([]string, 0)
	for _, n := range nodes {
		if float64(n.TotalBytes) > threshold {
			hotspots = append(hotspots, n.NodeID)
		}
	}

	return hotspots
}

// shardNotLoadedError is returned when a shard is not loaded on the host.
type shardNotLoadedError struct {
	ShardID uint64
}

// Error returns a human-readable description.
func (e *shardNotLoadedError) Error() string {
	return "shard not loaded: " + formatUint64(e.ShardID)
}

// nilPlanError is returned when ExecuteRebalance is called with a nil plan.
type nilPlanError struct{}

// Error returns a human-readable description.
func (e *nilPlanError) Error() string {
	return "rebalance plan must not be nil"
}

// formatUint64 converts a uint64 to its string representation without
// importing strconv to keep the import list minimal.
func formatUint64(v uint64) string {
	if v == 0 {
		return "0"
	}
	buf := make([]byte, 0, 20)
	for v > 0 {
		buf = append(buf, byte('0'+v%10))
		v /= 10
	}
	// Reverse the digits.
	for i, j := 0, len(buf)-1; i < j; i, j = i+1, j-1 {
		buf[i], buf[j] = buf[j], buf[i]
	}
	return string(buf)
}
